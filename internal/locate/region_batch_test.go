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

func (s *testRegionCacheSuite) TestRegionBatchLifetime() {
	batch := s.cache.NewRegionBatch()
	s.Same(s.cache.stores, batch.cache.stores)
	s.Same(s.cache.bg, batch.cache.bg)
	s.Same(s.cache.codec, batch.cache.codec)
	end, err := batch.Load(s.bo, nil, 128)
	s.Require().NoError(err)
	s.Empty(end)
	s.Empty(s.cache.mu.regions)
	loc, err := batch.LocateKey(s.bo, []byte("a"))
	s.Require().NoError(err)
	s.Require().NotNil(loc)
	local := batch.cache.GetCachedRegionWithRLock(loc.Region)

	batch.Promote(loc.Region)
	promoted := s.cache.GetCachedRegionWithRLock(loc.Region)
	s.Require().NotNil(promoted)
	s.NotSame(local, promoted)
	s.NotSame(local.getStore(), promoted.getStore())
	s.Same(local.meta, promoted.meta, "decoded metadata must not need copying")
	batch.Promote(loc.Region)
	s.Same(promoted, s.cache.GetCachedRegionWithRLock(loc.Region), "keep an existing valid route")
	batch.Invalidate(loc.Region)
	s.Nil(batch.cache.TryLocateKey([]byte("a")))
	s.True(promoted.isValid(), "invalidating the temporary route must not invalidate the global route")

	batch.Reset()
	s.Empty(batch.cache.mu.regions)
	s.Empty(batch.cache.mu.latestVersions)
	s.Zero(batch.cache.mu.sorted.b.Len())
	s.Nil(batch.cache.TryLocateKey([]byte("a")))
	s.True(promoted.isValid())
	s.Equal(loc.Region, promoted.VerID(), "batch recycling must not mutate metadata retained by RPCs or the parent")
	_, err = batch.Load(s.bo, nil, 0)
	s.Error(err)
	s.True(promoted.isValid())
}

func (s *testRegionCacheSuite) TestRegionBatchLoadReuse() {
	regionID := s.cluster.AllocID()
	peers := s.cluster.AllocIDs(2)
	s.cluster.Split(s.region1, regionID, []byte("m"), peers, peers[0])
	foreground := s.getRegion([]byte("a"))
	batch := s.cache.NewRegionBatch()
	end, err := batch.Load(s.bo, nil, 1)
	s.Require().NoError(err)
	s.Equal([]byte("m"), end)
	loc, err := batch.LocateKey(s.bo, []byte("a"))
	s.Require().NoError(err)
	s.Require().NotNil(loc)
	first := batch.cache.GetCachedRegionWithRLock(loc.Region)
	s.NotSame(foreground, first)
	batch.Promote(loc.Region)
	s.Same(foreground, s.cache.GetCachedRegionWithRLock(loc.Region))

	nextEnd, err := batch.Load(s.bo, end, 1)
	s.Require().NoError(err)
	s.Empty(nextEnd)
	s.Nil(batch.cache.TryLocateKey([]byte("a")))
	loc2, err := batch.LocateKey(s.bo, []byte("z"))
	s.Require().NoError(err)
	s.Require().NotNil(loc2)
	s.Len(batch.cache.mu.regions, 1)
	s.Len(batch.cache.mu.latestVersions, 1)
	s.Equal([]byte("m"), first.EndKey(), "reloading a batch must not mutate a previous Region")
	s.True(foreground.isValid())
	s.Same(foreground, s.cache.GetCachedRegionWithRLock(loc.Region))
}

func (s *testRegionCacheSuite) TestRegionBatchReloadStaysPrivate() {
	batch := s.cache.NewRegionBatch()
	loc, err := batch.LocateKey(s.bo, []byte("a"))
	s.Require().NoError(err)
	first := batch.cache.GetCachedRegionWithRLock(loc.Region)
	s.Require().NotNil(first)
	s.Empty(s.cache.mu.regions)

	batch.Invalidate(loc.Region)
	reloaded, err := batch.LocateKey(s.bo, []byte("a"))
	s.Require().NoError(err)
	s.Equal(loc.Region, reloaded.Region)
	s.NotSame(first, batch.cache.GetCachedRegionWithRLock(reloaded.Region))
	s.Empty(s.cache.mu.regions, "a missing or invalid scan route must only populate the private cache")
}
