package shardedmeta

import (
	"hash/fnv"
	"sync"
	"sync/atomic"
)

// MetaStore models concurrent shard tombstone/metadata lookups and updates
// under high goroutine contention (e.g., code-search index servers).
type MetaStore interface {
	IsTombstoned(repoID uint32) bool
	SetTombstone(repoID uint32, dead bool)
	Version() uint64
}

// CoarseMetaStore guards all repository metadata behind a single global RWMutex.
type CoarseMetaStore struct {
	mu      sync.RWMutex
	dead    map[uint32]bool
	version atomic.Uint64
}

func NewCoarseMetaStore() *CoarseMetaStore {
	return &CoarseMetaStore{dead: make(map[uint32]bool, 4096)}
}

func (s *CoarseMetaStore) IsTombstoned(repoID uint32) bool {
	s.mu.RLock()
	v := s.dead[repoID]
	s.mu.RUnlock()
	return v
}

func (s *CoarseMetaStore) SetTombstone(repoID uint32, dead bool) {
	s.mu.Lock()
	if dead {
		s.dead[repoID] = true
	} else {
		delete(s.dead, repoID)
	}
	s.version.Add(1)
	s.mu.Unlock()
}

func (s *CoarseMetaStore) Version() uint64 { return s.version.Load() }

// ShardedMetaStore stripes metadata across 64 cache-line-isolated RWMutex shards.
type shardBucket struct {
	mu   sync.RWMutex
	dead map[uint32]bool
	_    [40]byte // reduce false sharing across adjacent shards
}

type ShardedMetaStore struct {
	shards  [64]shardBucket
	version atomic.Uint64
}

func NewShardedMetaStore() *ShardedMetaStore {
	s := &ShardedMetaStore{}
	for i := range s.shards {
		s.shards[i].dead = make(map[uint32]bool, 128)
	}
	return s
}

func shardIndex(repoID uint32) uint32 {
	h := fnv.New32a()
	var b [4]byte
	b[0] = byte(repoID)
	b[1] = byte(repoID >> 8)
	b[2] = byte(repoID >> 16)
	b[3] = byte(repoID >> 24)
	_, _ = h.Write(b[:])
	return h.Sum32() & 63
}

func (s *ShardedMetaStore) IsTombstoned(repoID uint32) bool {
	sh := &s.shards[shardIndex(repoID)]
	sh.mu.RLock()
	v := sh.dead[repoID]
	sh.mu.RUnlock()
	return v
}

func (s *ShardedMetaStore) SetTombstone(repoID uint32, dead bool) {
	sh := &s.shards[shardIndex(repoID)]
	sh.mu.Lock()
	if dead {
		sh.dead[repoID] = true
	} else {
		delete(sh.dead, repoID)
	}
	sh.mu.Unlock()
	s.version.Add(1)
}

func (s *ShardedMetaStore) Version() uint64 { return s.version.Load() }
