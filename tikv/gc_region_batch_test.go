// Copyright 2026 TiKV Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tikv

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/internal/locate"
	"github.com/tikv/client-go/v2/internal/mockstore/mocktikv"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv/rangetask"
	"github.com/tikv/client-go/v2/txnkv/txnlock"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/router"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
)

type gcTrackingPD struct {
	pd.Client
	scans atomic.Int32
	gets  atomic.Int32
	// Configured before starting the GC workers.
	noLeaderKey []byte
	onScan      func(context.Context, []byte) error
}

func (p *gcTrackingPD) WithCallerComponent(caller.Component) pd.Client {
	return p
}

func (p *gcTrackingPD) ScanRegions(ctx context.Context, start, end []byte, limit int, opts ...opt.GetRegionOption) ([]*router.Region, error) {
	p.scans.Add(1)
	if p.onScan != nil {
		if err := p.onScan(ctx, start); err != nil {
			return nil, err
		}
	}
	//nolint:staticcheck // Match the existing GC RegionCache scan RPC.
	regions, err := p.Client.ScanRegions(ctx, start, end, limit, opts...)
	for _, region := range regions {
		if p.noLeaderKey != nil && string(region.Meta.StartKey) == string(p.noLeaderKey) {
			region.Leader = nil
		}
	}
	return regions, err
}

func (p *gcTrackingPD) GetRegion(ctx context.Context, key []byte, opts ...opt.GetRegionOption) (*router.Region, error) {
	p.gets.Add(1)
	return p.Client.GetRegion(ctx, key, opts...)
}

type gcTrackingClient struct {
	Client
	onScan func(context.Context, *tikvrpc.Request) (*tikvrpc.Response, error)
	onRPC  func(*tikvrpc.Request) *tikvrpc.Response
	seen   sync.Map
}

func (c *gcTrackingClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	if req.Type == tikvrpc.CmdScanLock {
		c.seen.Store(locate.NewRegionVerID(req.RegionId, req.RegionEpoch.ConfVer, req.RegionEpoch.Version), struct{}{})
		if c.onScan != nil {
			if resp, err := c.onScan(ctx, req); resp != nil || err != nil {
				return resp, err
			}
		}
	}
	if c.onRPC != nil {
		if resp := c.onRPC(req); resp != nil {
			return resp, nil
		}
	}
	return c.Client.SendRequest(ctx, addr, req, timeout)
}

func newGCBatchTestStore(t *testing.T, splitKeys ...[]byte) (*KVStore, *mocktikv.Cluster, *gcTrackingPD, *gcTrackingClient) {
	t.Helper()
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	testutils.BootstrapWithMultiRegions(cluster, splitKeys...)
	trackingPD := &gcTrackingPD{Client: pdClient}
	trackingClient := &gcTrackingClient{}
	store, err := NewTestTiKVStore(client, trackingPD, func(client Client) Client {
		trackingClient.Client = client
		return trackingClient
	}, nil, 0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	return store, cluster, trackingPD, trackingClient
}

func gcBatchSplitKeys(n int) [][]byte {
	keys := make([][]byte, n)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("%06d", i))
	}
	return keys
}

func requireGCScanRegionsUncached(t *testing.T, store *KVStore, client *gcTrackingClient) {
	t.Helper()
	client.seen.Range(func(key, _ any) bool {
		require.Nil(t, store.GetRegionCache().GetCachedRegionWithRLock(key.(locate.RegionVerID)),
			"scan-only routes, including retries and PD reloads, must stay out of the global cache")
		return true
	})
}

func TestGCResolveLocksCacheModes(t *testing.T) {
	for _, bypass := range []bool{false, true} {
		t.Run(fmt.Sprintf("bypass=%t", bypass), func(t *testing.T) {
			// Eight PD batches exceed the five-batch pool, exercising reuse too.
			store, _, pdClient, client := newGCBatchTestStore(t, gcBatchSplitKeys(999)...)
			stat, err := ResolveLocksForGC(context.Background(), NewRegionLockResolver("test", store), 100,
				GCResolveLocksOptions{Concurrency: 2, BypassRegionCache: bypass})
			require.NoError(t, err)
			require.Equal(t, 1000, stat.CompletedRegions)
			require.Equal(t, int32(8), pdClient.scans.Load())
			require.Zero(t, pdClient.gets.Load(), "batch metadata must route ScanLock without per-Region PD reads")
			seen := 0
			client.seen.Range(func(key, _ any) bool {
				seen++
				cached := store.GetRegionCache().GetCachedRegionWithRLock(key.(locate.RegionVerID))
				if bypass {
					require.Nil(t, cached, "scan-only Regions must not enter the global cache")
				} else {
					require.NotNil(t, cached, "the default path must retain its existing cache behavior")
				}
				return true
			})
			require.Equal(t, 1000, seen)
		})
	}
}

func TestGCResolveLocksBackpressureAndCancellation(t *testing.T) {
	store, _, pdClient, client := newGCBatchTestStore(t, gcBatchSplitKeys(999)...)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	blocked := make(chan struct{}, 2)
	client.onScan = func(ctx context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
		select {
		case blocked <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	done := make(chan error, 1)
	go func() {
		_, err := ResolveLocksForGC(ctx, NewRegionLockResolver("test", store), 100,
			GCResolveLocksOptions{Concurrency: 2, BypassRegionCache: true})
		done <- err
	}()
	for i := 0; i < 2; i++ {
		select {
		case <-blocked:
		case <-time.After(5 * time.Second):
			t.Fatal("scan workers did not start")
		}
	}
	require.Eventually(t, func() bool { return pdClient.scans.Load() == 5 }, 5*time.Second, time.Millisecond)
	// With both workers blocked, two batches run, two wait, and one is held
	// by the producer. The sixth PD scan cannot start until a batch is freed.
	require.Never(t, func() bool { return pdClient.scans.Load() > 5 }, 20*time.Millisecond, time.Millisecond)
	cancel()
	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("cancellation did not release the producer and workers")
	}
}

func TestGCResolveLocksMissingLeaderGap(t *testing.T) {
	store, _, pdClient, client := newGCBatchTestStore(t, []byte("m"), []byte("t"))
	// PD's batch result omits a leader for the middle Region, although a fresh
	// point lookup can find it. The scan must not skip this key range.
	pdClient.noLeaderKey = mocktikv.NewMvccKey([]byte("m"))
	stat, err := ResolveLocksForGC(context.Background(), NewRegionLockResolver("test", store), 100,
		GCResolveLocksOptions{Concurrency: 1, BypassRegionCache: true})
	require.NoError(t, err)
	require.Equal(t, 3, stat.CompletedRegions)
	require.Equal(t, int32(1), pdClient.gets.Load())
	seen := 0
	client.seen.Range(func(_, _ any) bool { seen++; return true })
	require.Equal(t, 3, seen)
	requireGCScanRegionsUncached(t, store, client)
}

func TestGCResolveLocksRegionChanges(t *testing.T) {
	for _, change := range []string{"split", "merge"} {
		t.Run(change, func(t *testing.T) {
			store, cluster, pdClient, client := newGCBatchTestStore(t, []byte("m"), []byte("t"))
			var once sync.Once
			client.onScan = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
				once.Do(func() {
					if change == "split" {
						regionID, peerID := cluster.AllocID(), cluster.AllocID()
						cluster.Split(req.RegionId, regionID, []byte("g"), []uint64{peerID}, peerID)
					} else {
						other, _, _, _ := cluster.GetRegionByKey(mocktikv.NewMvccKey([]byte("m")))
						cluster.Merge(req.RegionId, other.Id)
					}
				})
				return nil, nil
			}
			stat, err := ResolveLocksForGC(context.Background(), NewRegionLockResolver("test", store), 100,
				GCResolveLocksOptions{Concurrency: 1, BypassRegionCache: true})
			require.NoError(t, err)
			want := 4
			if change == "merge" {
				want = 2
			}
			require.Equal(t, want, stat.CompletedRegions)
			require.Zero(t, pdClient.gets.Load(), "retry using the routes supplied by TiKV instead of looking them up again in PD")
			requireGCScanRegionsUncached(t, store, client)
		})
	}
}

func TestGCResolveLocksRouteReloadStaysPrivate(t *testing.T) {
	for _, regionErr := range []*errorpb.Error{
		{EpochNotMatch: &errorpb.EpochNotMatch{}},
		{RegionNotFound: &errorpb.RegionNotFound{}},
	} {
		t.Run(regionErr.String(), func(t *testing.T) {
			store, _, pdClient, client := newGCBatchTestStore(t, []byte("m"), []byte("t"))
			var once sync.Once
			client.onScan = func(context.Context, *tikvrpc.Request) (*tikvrpc.Response, error) {
				var resp *tikvrpc.Response
				once.Do(func() {
					resp = &tikvrpc.Response{Resp: &kvrpcpb.ScanLockResponse{RegionError: regionErr}}
				})
				return resp, nil
			}
			stat, err := ResolveLocksForGC(context.Background(), NewRegionLockResolver("test", store), 100,
				GCResolveLocksOptions{Concurrency: 1, BypassRegionCache: true})
			require.NoError(t, err)
			require.Equal(t, 3, stat.CompletedRegions)
			require.Equal(t, int32(1), pdClient.gets.Load(), "reload a route with no usable hint into the private cache")
			requireGCScanRegionsUncached(t, store, client)
		})
	}
}

func TestGCResolveLocksRepeatedSplits(t *testing.T) {
	store, cluster, pdClient, client := newGCBatchTestStore(t)
	splitKeys := [][]byte{[]byte("m"), []byte("g"), []byte("d")}
	splits := 0
	client.onScan = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
		if len(req.ScanLock().StartKey) == 0 && splits < len(splitKeys) {
			regionID, peerID := cluster.AllocID(), cluster.AllocID()
			cluster.Split(req.RegionId, regionID, splitKeys[splits], []uint64{peerID}, peerID)
			splits++
		}
		return nil, nil
	}
	stat, err := ResolveLocksForGC(context.Background(), NewRegionLockResolver("test", store), 100,
		GCResolveLocksOptions{Concurrency: 1, BypassRegionCache: true})
	require.NoError(t, err)
	require.Equal(t, len(splitKeys), splits)
	require.Equal(t, 4, stat.CompletedRegions)
	require.Zero(t, pdClient.gets.Load())
	requireGCScanRegionsUncached(t, store, client)
}

func TestGCBatchScanMergeKeepsTaskBoundary(t *testing.T) {
	store, cluster, pdClient, client := newGCBatchTestStore(t, []byte("m"), []byte("t"))
	batch := store.GetRegionCache().NewRegionBatch()
	bo := NewGcResolveLockMaxBackoffer(context.Background())
	endKey, err := batch.Load(bo, nil, 1)
	require.NoError(t, err)
	require.Equal(t, []byte("m"), endKey)
	var once sync.Once
	var ends [][]byte
	client.onScan = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
		ends = append(ends, req.ScanLock().EndKey)
		once.Do(func() {
			other, _, _, _ := cluster.GetRegionByKey(mocktikv.NewMvccKey([]byte("m")))
			cluster.Merge(req.RegionId, other.Id)
		})
		return nil, nil
	}
	resolver := &gcBatchLockResolver{RegionLockResolver: NewRegionLockResolver("test", store), batch: batch}
	locks, loc, err := resolver.ScanLocksInOneRegion(bo, nil, endKey, 100, GCScanLockLimit)
	require.NoError(t, err)
	require.Empty(t, locks)
	require.Equal(t, []byte("t"), loc.EndKey, "the merged Region extends beyond this task")
	require.Equal(t, [][]byte{[]byte("m"), []byte("m")}, ends, "the retry must still stop at the original task boundary")
	require.Zero(t, pdClient.gets.Load())
	requireGCScanRegionsUncached(t, store, client)
}

func TestGCResolveLocksRouteRetryCancellation(t *testing.T) {
	store, _, _, client := newGCBatchTestStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	attempts := 0
	client.onScan = func(context.Context, *tikvrpc.Request) (*tikvrpc.Response, error) {
		attempts++
		if attempts == 3 {
			cancel()
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.ScanLockResponse{RegionError: &errorpb.Error{
			EpochNotMatch: &errorpb.EpochNotMatch{},
		}}}, nil
	}
	_, err := ResolveLocksForGC(ctx, NewRegionLockResolver("test", store), 100,
		GCResolveLocksOptions{Concurrency: 1, BypassRegionCache: true})
	require.Error(t, err)
	require.Equal(t, 3, attempts)
	requireGCScanRegionsUncached(t, store, client)
}

func TestGCResolveLocksCrossRegionLocks(t *testing.T) {
	for _, asyncCommit := range []bool{false, true} {
		t.Run(fmt.Sprintf("async=%t", asyncCommit), func(t *testing.T) {
			store, _, pdClient, client := newGCBatchTestStore(t, []byte("m"), []byte("t"))
			var once sync.Once
			var scanRegion, primaryRegion uint64
			var secondaryChecks atomic.Int32
			client.onScan = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
				var resp *tikvrpc.Response
				once.Do(func() {
					scanRegion = req.RegionId
					resp = &tikvrpc.Response{Resp: &kvrpcpb.ScanLockResponse{Locks: []*kvrpcpb.LockInfo{{
						Key: []byte("a"), PrimaryLock: []byte("z"), LockVersion: 42, LockTtl: 1,
						UseAsyncCommit: asyncCommit, MinCommitTs: 43,
					}}}}
				})
				return resp, nil
			}
			client.onRPC = func(req *tikvrpc.Request) *tikvrpc.Response {
				if req.Type == tikvrpc.CmdCheckTxnStatus || req.Type == tikvrpc.CmdCheckSecondaryLocks || req.Type == tikvrpc.CmdResolveLock {
					assert.NotNil(t, store.GetRegionCache().GetCachedRegionWithRLock(
						locate.NewRegionVerID(req.RegionId, req.RegionEpoch.ConfVer, req.RegionEpoch.Version)),
						"lock recovery must route through the global cache")
				}
				switch req.Type {
				case tikvrpc.CmdCheckTxnStatus:
					primaryRegion = req.RegionId
					resp := &kvrpcpb.CheckTxnStatusResponse{CommitVersion: 43}
					if asyncCommit {
						resp.CommitVersion, resp.LockTtl = 0, 1
						resp.LockInfo = &kvrpcpb.LockInfo{Key: []byte("z"), PrimaryLock: []byte("z"),
							LockVersion: 42, UseAsyncCommit: true, MinCommitTs: 43, Secondaries: [][]byte{[]byte("n"), []byte("u")}}
					}
					return &tikvrpc.Response{Resp: resp}
				case tikvrpc.CmdCheckSecondaryLocks:
					secondaryChecks.Add(1)
					locks := make([]*kvrpcpb.LockInfo, 0, len(req.CheckSecondaryLocks().Keys))
					for _, key := range req.CheckSecondaryLocks().Keys {
						locks = append(locks, &kvrpcpb.LockInfo{Key: key, LockVersion: 42, UseAsyncCommit: true, MinCommitTs: 43})
					}
					return &tikvrpc.Response{Resp: &kvrpcpb.CheckSecondaryLocksResponse{Locks: locks}}
				case tikvrpc.CmdResolveLock:
					assert.Equal(t, scanRegion, req.RegionId)
					return &tikvrpc.Response{Resp: &kvrpcpb.ResolveLockResponse{}}
				}
				return nil
			}
			stat, err := ResolveLocksForGC(context.Background(), NewRegionLockResolver("test", store), 100,
				GCResolveLocksOptions{Concurrency: 1, BypassRegionCache: true})
			require.NoError(t, err)
			require.Equal(t, 3, stat.CompletedRegions)
			require.NotEqual(t, scanRegion, primaryRegion)
			require.Positive(t, pdClient.gets.Load(), "primary/secondary routing must use the global cache")
			if asyncCommit {
				require.Equal(t, int32(2), secondaryChecks.Load())
			}
		})
	}
}

func TestGCResolveLocksRejectsInvalidConcurrency(t *testing.T) {
	for _, c := range []int{0, -1} {
		stat, err := ResolveLocksForGC(context.Background(), nil, 0, GCResolveLocksOptions{Concurrency: c})
		require.Error(t, err)
		require.Equal(t, rangetask.TaskStat{}, stat)
	}
}

type gcInspectingResolver struct {
	RegionLockResolver
	onResolve func([]*txnlock.Lock)
}

func (r *gcInspectingResolver) ResolveLocksInOneRegion(_ *Backoffer, locks []*txnlock.Lock,
	loc *locate.KeyLocation,
) (*locate.KeyLocation, error) {
	r.onResolve(locks)
	return loc, nil
}

func TestGCResolveLocksPagingAndSharedLocks(t *testing.T) {
	for _, bypass := range []bool{false, true} {
		t.Run(fmt.Sprintf("bypass=%t", bypass), func(t *testing.T) {
			store, _, _, client := newGCBatchTestStore(t, []byte("m"), []byte("t"))
			var starts, ends [][]byte
			var limits []uint32
			var versions []uint64
			client.onScan = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
				scan := req.ScanLock()
				starts = append(starts, scan.StartKey)
				ends = append(ends, scan.EndKey)
				limits = append(limits, scan.Limit)
				assert.Equal(t, uint64(100), scan.MaxVersion)
				resp := &kvrpcpb.ScanLockResponse{}
				switch string(scan.StartKey) {
				case "":
					resp.Locks = []*kvrpcpb.LockInfo{{Key: []byte("a"), LockType: kvrpcpb.Op_SharedLock,
						SharedLockInfos: []*kvrpcpb.LockInfo{
							{Key: []byte("a"), LockVersion: 1}, {Key: []byte("a"), LockVersion: 2},
						}}}
				case "a":
					resp.Locks = []*kvrpcpb.LockInfo{{Key: []byte("b"), LockVersion: 3}}
				}
				return &tikvrpc.Response{Resp: resp}, nil
			}
			resolver := &gcInspectingResolver{RegionLockResolver: NewRegionLockResolver("test", store),
				onResolve: func(locks []*txnlock.Lock) {
					for _, lock := range locks {
						versions = append(versions, lock.TxnID)
					}
				}}
			stat, err := ResolveLocksForGC(context.Background(), resolver, 100,
				GCResolveLocksOptions{Concurrency: 1, ScanLockLimit: 2, BypassRegionCache: bypass})
			require.NoError(t, err)
			require.Equal(t, 3, stat.CompletedRegions)
			require.Equal(t, []uint64{1, 2, 3}, versions, "expand the holders instead of resolving the shared-lock wrapper")
			require.Equal(t, [][]byte{nil, []byte("a"), []byte("m"), []byte("t")}, starts)
			require.Equal(t, [][]byte{[]byte("m"), []byte("m"), []byte("t"), nil}, ends)
			require.Equal(t, []uint32{2, 2, 2, 2}, limits)
		})
	}
}

func TestGCResolveLocksWorkerFailure(t *testing.T) {
	store, _, _, client := newGCBatchTestStore(t, gcBatchSplitKeys(999)...)
	client.onScan = func(context.Context, *tikvrpc.Request) (*tikvrpc.Response, error) {
		return &tikvrpc.Response{Resp: &kvrpcpb.ScanLockResponse{Error: &kvrpcpb.KeyError{Abort: "test scan failure"}}}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := ResolveLocksForGC(ctx, NewRegionLockResolver("test", store), 100,
		GCResolveLocksOptions{Concurrency: 2, BypassRegionCache: true})
	require.ErrorContains(t, err, "test scan failure")
	require.NoError(t, ctx.Err(), "a worker failure must unblock the producer without waiting for the deadline")
}

func TestGCResolveLocksProducerFailure(t *testing.T) {
	store, _, pdClient, client := newGCBatchTestStore(t, gcBatchSplitKeys(999)...)
	blocked := make(chan struct{})
	var once sync.Once
	client.onScan = func(ctx context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
		once.Do(func() { close(blocked) })
		<-ctx.Done()
		return nil, ctx.Err()
	}
	pdClient.onScan = func(ctx context.Context, start []byte) error {
		if pdClient.scans.Load() == 3 {
			select {
			case <-blocked:
			case <-ctx.Done():
				return ctx.Err()
			}
			// A decode error is terminal rather than retried for 20 seconds. Use
			// the codec to produce the same error type as a malformed PD response.
			_, err := store.GetRegionCache().Codec().DecodeRegionKey([]byte{1})
			return err
		}
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := ResolveLocksForGC(ctx, NewRegionLockResolver("test", store), 100,
		GCResolveLocksOptions{Concurrency: 2, BypassRegionCache: true})
	require.ErrorContains(t, err, "failed to decode region range key")
	require.NoError(t, ctx.Err(), "a producer failure must cancel in-flight ScanLock requests")
}
