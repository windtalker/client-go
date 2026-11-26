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

package locate

import (
	"sync/atomic"
	"time"

	"github.com/pkg/errors"
	"github.com/tikv/client-go/v2/config/retry"
	"github.com/tikv/client-go/v2/internal/client"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikvrpc"
)

// RegionBatch owns the temporary routing information for one GC scan task.
// It shares stores and background workers with its parent, but has a separate
// Region index. It must not outlive the parent RegionCache. A batch has a single
// owner: first its loader, then the scan worker, and finally its recycler.
type RegionBatch struct {
	parent *RegionCache
	cache  *RegionCache
}

// NewRegionBatch creates an empty batch without starting background goroutines.
func (c *RegionCache) NewRegionBatch() *RegionBatch {
	return &RegionBatch{
		parent: c,
		cache: &RegionCache{
			pdClient:                      c.pdClient,
			codec:                         c.codec,
			keyspace:                      c.keyspace,
			enableForwarding:              c.enableForwarding,
			requestHealthFeedbackCallback: c.requestHealthFeedbackCallback,
			mu:                            *newRegionIndexMu(nil),
			stores:                        c.stores,
			bg:                            c.bg,
			clusterID:                     c.clusterID,
		},
	}
}

// Load fetches at most limit Regions from PD without inserting them into the
// parent cache. The returned end key is the boundary of this batch's task.
// Missing leaders can leave gaps; LocateKey returns nil for these gaps so the
// caller can use the normal RegionCache lookup and retry path.
func (b *RegionBatch) Load(bo *retry.Backoffer, startKey []byte, limit int) ([]byte, error) {
	b.Reset()
	if limit <= 0 {
		return nil, errors.New("Region batch limit must be positive")
	}
	regions, err := b.cache.scanRegions(bo, startKey, nil, limit, true)
	if err != nil {
		return nil, err
	}
	b.cache.mu.Lock()
	for _, region := range regions {
		b.cache.insertRegionToCache(region, false, false)
	}
	b.cache.mu.Unlock()
	return regions[len(regions)-1].EndKey(), nil
}

// LocateKey looks up a key only in this batch. It never fetches from PD.
func (b *RegionBatch) LocateKey(key []byte) *KeyLocation {
	region := b.cache.tryFindRegionByKey(key, false)
	if region == nil {
		return nil
	}
	return &KeyLocation{
		Region:   region.VerID(),
		StartKey: region.StartKey(),
		EndKey:   region.EndKey(),
		Buckets:  region.getStore().buckets,
	}
}

// SendReq reuses the standard RPC sender and its retry logic with this batch's
// private Region index. Store discovery, liveness, forwarding and connections
// remain shared with foreground traffic.
func (b *RegionBatch) SendReq(bo *retry.Backoffer, req *tikvrpc.Request, region RegionVerID,
	timeout time.Duration, rpcClient client.Client, validator oracle.ReadTSValidator,
) (*tikvrpc.Response, error) {
	sender := NewRegionRequestSender(b.cache, rpcClient, validator)
	resp, _, err := sender.SendReq(bo, req, region, timeout)
	return resp, err
}

// Invalidate removes a stale route from further batch lookups. Subsequent scans
// of that range fall back to the parent's normal lookup path.
func (b *RegionBatch) Invalidate(region RegionVerID) {
	b.cache.InvalidateCachedRegion(region)
}

// Promote makes the route for a nonempty ScanLock result available to the
// existing lock resolver, including its cross-Region transaction checks.
func (b *RegionBatch) Promote(regionID RegionVerID) {
	region := b.cache.GetCachedRegionWithRLock(regionID)
	if region == nil || !region.isValid() {
		return
	}
	b.parent.mu.Lock()
	defer b.parent.mu.Unlock()
	if b.parent.mu.regions[regionID].isValid() {
		return
	}
	// Cache insertion can inherit mutable routing fields from an existing entry.
	// Do not share those fields with a batch that will continue paging ScanLock.
	// The decoded Region protobuf remains shared and immutable; the Store objects
	// are still managed by the parent's shared store cache.
	store := region.getStore()
	clonedStore := store.clone()
	clonedStore.pendingPeers = store.pendingPeers
	clonedStore.downPeers = store.downPeers
	promoted := &Region{
		meta:      region.meta,
		ttl:       atomic.LoadInt64(&region.ttl),
		syncFlags: atomic.LoadInt32(&region.syncFlags),
	}
	promoted.setStore(clonedStore)
	b.parent.insertRegionToCache(promoted, false, false)
}

// Reset drops all Region references, including routes learned during retries,
// while retaining the maps and B-tree node storage for the next batch. Region
// protobufs themselves are not mutated or pooled: an RPC may still retain them.
func (b *RegionBatch) Reset() {
	b.cache.mu.Lock()
	clear(b.cache.mu.regions)
	clear(b.cache.mu.latestVersions)
	b.cache.mu.sorted.b.Clear(true)
	b.cache.mu.Unlock()
}
