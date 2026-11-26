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
	"bytes"
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pkg/errors"
	"github.com/tikv/client-go/v2/internal/locate"
	"github.com/tikv/client-go/v2/internal/logutil"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/metrics"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv/rangetask"
	"github.com/tikv/client-go/v2/txnkv/txnlock"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

const gcRegionsPerTask = 128

// GCResolveLocksOptions configures only the scan-and-resolve phase of GC.
type GCResolveLocksOptions struct {
	// Concurrency is the caller's GC concurrency, and must be positive.
	Concurrency int
	// ScanLockLimit defaults to GCScanLockLimit when zero.
	ScanLockLimit uint32
	// BypassRegionCache keeps scan-only Region metadata in temporary batches.
	// The default false preserves the existing RangeTaskRunner behavior.
	// Scan retries stay batch-local; real locks use the normal global cache
	// and lock resolver.
	BypassRegionCache bool
}

// ResolveLocksForGC scans the whole key space and resolves locks older than the
// safe point. It does not publish or advance any GC safe point. TiDB can opt in
// to BypassRegionCache independently of its safe-point and Delete Ranges stages.
func ResolveLocksForGC(ctx context.Context, resolver RegionLockResolver, safePoint uint64,
	opts GCResolveLocksOptions,
) (rangetask.TaskStat, error) {
	if opts.Concurrency <= 0 {
		return rangetask.TaskStat{}, errors.New("GC resolve locks concurrency must be positive")
	}
	if opts.ScanLockLimit == 0 {
		opts.ScanLockLimit = GCScanLockLimit
	}
	if opts.BypassRegionCache {
		return resolveLocksInRegionBatches(ctx, resolver, safePoint, opts)
	}
	handler := func(ctx context.Context, r kv.KeyRange) (rangetask.TaskStat, error) {
		return ResolveLocksForRange(ctx, resolver, safePoint, r.StartKey, r.EndKey, NewGcResolveLockMaxBackoffer, opts.ScanLockLimit)
	}
	runner := rangetask.NewRangeTaskRunnerWithID("resolve-locks-runner",
		fmt.Sprintf("resolve-locks-runner-%d", safePoint), resolver.GetStore(), opts.Concurrency, handler)
	err := runner.RunOnRange(ctx, nil, nil)
	return rangetask.TaskStat{CompletedRegions: runner.CompletedRegions(), FailedRegions: runner.FailedRegions()}, err
}

type gcRegionBatch struct {
	regions  *locate.RegionBatch
	keyRange kv.KeyRange
}

func resolveLocksInRegionBatches(ctx context.Context, resolver RegionLockResolver, safePoint uint64,
	opts GCResolveLocksOptions,
) (rangetask.TaskStat, error) {
	const name = "resolve-locks-runner"
	start := time.Now()
	logutil.Logger(ctx).Info("range task started", zap.String("name", name),
		zap.Int("concurrency", opts.Concurrency), zap.Bool("bypassRegionCache", true))
	completedGauge := metrics.TiKVRangeTaskStats.WithLabelValues(name, "completed-regions")
	failedGauge := metrics.TiKVRangeTaskStats.WithLabelValues(name, "failed-regions")
	completedGauge.Set(0)
	defer completedGauge.Set(0)
	var completed, failed atomic.Int64
	group, workCtx := errgroup.WithContext(ctx)
	tasks := make(chan *gcRegionBatch, opts.Concurrency)
	// A fixed free list, rather than sync.Pool, bounds batch ownership even when
	// workers are slow. Reserve a batch before asking PD for the next Regions.
	free := make(chan *gcRegionBatch, 2*opts.Concurrency+1)
	for i := 0; i < cap(free); i++ {
		free <- &gcRegionBatch{regions: resolver.GetStore().GetRegionCache().NewRegionBatch()}
	}
	recycle := func(batch *gcRegionBatch) {
		batch.regions.Reset()
		batch.keyRange = kv.KeyRange{}
		free <- batch
	}
	for i := 0; i < opts.Concurrency; i++ {
		group.Go(func() error {
			for {
				select {
				case <-workCtx.Done():
					return workCtx.Err()
				case batch, ok := <-tasks:
					if !ok {
						return nil
					}
					batchResolver := &gcBatchLockResolver{RegionLockResolver: resolver, batch: batch.regions}
					stat, err := ResolveLocksForRange(workCtx, batchResolver, safePoint,
						batch.keyRange.StartKey, batch.keyRange.EndKey, NewGcResolveLockMaxBackoffer, opts.ScanLockLimit)
					completed.Add(int64(stat.CompletedRegions))
					failed.Add(int64(stat.FailedRegions))
					completedGauge.Add(float64(stat.CompletedRegions))
					failedGauge.Add(float64(stat.FailedRegions))
					recycle(batch)
					if err != nil {
						return err
					}
				}
			}
		})
	}
	group.Go(func() error {
		defer close(tasks)
		return produceGCRegionBatches(workCtx, tasks, free, recycle, completed.Load)
	})
	err := group.Wait()
	for batch := range tasks {
		recycle(batch)
	}
	stat := rangetask.TaskStat{CompletedRegions: int(completed.Load()), FailedRegions: int(failed.Load())}
	logutil.Logger(ctx).Info("range task finished", zap.String("name", name),
		zap.Int("completed regions", stat.CompletedRegions), zap.Int("failed regions", stat.FailedRegions),
		zap.Duration("cost time", time.Since(start)), zap.Error(err))
	return stat, err
}

func produceGCRegionBatches(ctx context.Context, tasks chan<- *gcRegionBatch, free <-chan *gcRegionBatch,
	recycle func(*gcRegionBatch), completed func() int64,
) error {
	ticker := time.NewTicker(10 * time.Minute)
	defer ticker.Stop()
	var key []byte
	for {
		var batch *gcRegionBatch
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			logutil.Logger(ctx).Info("range task in progress", zap.String("name", "resolve-locks-runner"),
				zap.Int64("completed regions", completed()))
			continue
		case batch = <-free:
		}
		endKey, err := batch.regions.Load(rangetask.NewLocateRegionBackoffer(ctx), key, gcRegionsPerTask)
		if err != nil {
			recycle(batch)
			return err
		}
		batch.keyRange = kv.KeyRange{StartKey: key, EndKey: endKey}
		pushStart := time.Now()
		select {
		case <-ctx.Done():
			recycle(batch)
			return ctx.Err()
		case tasks <- batch:
		}
		metrics.TiKVRangeTaskPushDuration.WithLabelValues("resolve-locks-runner").Observe(time.Since(pushStart).Seconds())
		if len(endKey) == 0 {
			return nil
		}
		key = endKey
	}
}

// gcBatchLockResolver changes only ScanLock routing. Transaction recovery keeps
// using the caller's resolver and its global RegionCache.
type gcBatchLockResolver struct {
	RegionLockResolver
	batch *locate.RegionBatch
}

func (r *gcBatchLockResolver) ScanLocksInOneRegion(bo *Backoffer, key, endKey []byte,
	maxVersion uint64, limit uint32,
) ([]*txnlock.Lock, *locate.KeyLocation, error) {
	store := r.GetStore()
	for {
		loc, err := r.batch.LocateKey(bo, key)
		if err != nil {
			return nil, loc, err
		}
		reqEndKey := loc.EndKey
		if len(endKey) > 0 && (len(reqEndKey) == 0 || bytes.Compare(endKey, reqEndKey) < 0) {
			reqEndKey = endKey
		}
		req := tikvrpc.NewRequest(tikvrpc.CmdScanLock, &kvrpcpb.ScanLockRequest{
			MaxVersion: maxVersion, Limit: limit, StartKey: key, EndKey: reqEndKey,
		})
		resp, err := r.batch.SendReq(bo, req, loc.Region, ReadTimeoutMedium, store.GetTiKVClient(), store.GetOracle())
		if err != nil {
			return nil, loc, err
		}
		regionErr, err := resp.GetRegionError()
		if err != nil {
			return nil, loc, err
		}
		if regionErr != nil {
			if err := bo.Backoff(BoRegionMiss(), errors.New(regionErr.String())); err != nil {
				return nil, loc, err
			}
			// The sender updates or invalidates the private route. Re-locate
			// and rebuild the request here so split/merge retries use the new
			// boundaries without populating the global RegionCache.
			continue
		}
		locks, err := decodeScanLocksResponse(resp)
		return locks, loc, err
	}
}

func (r *gcBatchLockResolver) ResolveLocksInOneRegion(bo *Backoffer, locks []*txnlock.Lock,
	loc *locate.KeyLocation,
) (*locate.KeyLocation, error) {
	if len(locks) > 0 {
		r.batch.Promote(loc.Region)
	}
	return r.RegionLockResolver.ResolveLocksInOneRegion(bo, locks, loc)
}
