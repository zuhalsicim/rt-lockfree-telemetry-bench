package shardedmeta

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
)

type contentionStats struct {
	Name        string  `json:"name"`
	Goroutines  int     `json:"goroutines"`
	TotalOps    int     `json:"total_ops"`
	ElapsedMs   float64 `json:"elapsed_ms"`
	MopsPerSec  float64 `json:"mops_per_sec"`
	FinalWrites uint64  `json:"final_writes"`
}

type goBenchReport struct {
	GoVersion   string          `json:"go_version"`
	NumCPU      int             `json:"num_cpu"`
	Coarse      contentionStats `json:"coarse_rwmutex"`
	Sharded64   contentionStats `json:"sharded_64_rwmutex"`
	Speedup     float64         `json:"sharded_speedup"`
}

func runWorkload(name string, store MetaStore, workers int, opsPerWorker int) contentionStats {
	// Pre-populate 4096 repositories
	for id := uint32(0); id < 4096; id++ {
		if id%7 == 0 {
			store.SetTombstone(id, true)
		}
	}
	baseVer := store.Version()

	var wg sync.WaitGroup
	wg.Add(workers)
	start := time.Now()
	for w := 0; w < workers; w++ {
		go func(wid int) {
			defer wg.Done()
			x := uint32(wid*2654435761 + 17)
			for i := 0; i < opsPerWorker; i++ {
				x ^= x << 13
				x ^= x >> 17
				x ^= x << 5
				repoID := x & 4095
				// 95% read lookups, 5% tombstone writes
				if i%20 == 0 {
					store.SetTombstone(repoID, (x&1) == 0)
				} else {
					_ = store.IsTombstoned(repoID)
				}
			}
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)
	totalOps := workers * opsPerWorker
	return contentionStats{
		Name:        name,
		Goroutines:  workers,
		TotalOps:    totalOps,
		ElapsedMs:   float64(elapsed.Nanoseconds()) / 1e6,
		MopsPerSec:  (float64(totalOps) / elapsed.Seconds()) / 1e6,
		FinalWrites: store.Version() - baseVer,
	}
}

func TestShardedMetaCorrectnessAndContentionBenchmark(t *testing.T) {
	// 1. Exact functional parity between Coarse and Sharded stores
	c := NewCoarseMetaStore()
	s := NewShardedMetaStore()
	for id := uint32(0); id < 512; id++ {
		dead := (id%3 == 0)
		c.SetTombstone(id, dead)
		s.SetTombstone(id, dead)
	}
	for id := uint32(0); id < 512; id++ {
		if c.IsTombstoned(id) != s.IsTombstoned(id) {
			t.Fatalf("mismatch at repoID=%d", id)
		}
	}
	if c.Version() != 512 || s.Version() != 512 {
		t.Fatalf("unexpected versions: coarse=%d sharded=%d", c.Version(), s.Version())
	}

	// 2. 32-goroutine, 2,000,000-op contention benchmark (95% read / 5% write)
	workers := 32
	opsPerWorker := 62_500 // 32 * 62,500 = 2,000,000 ops
	coarseRes := runWorkload("coarse_rwmutex", NewCoarseMetaStore(), workers, opsPerWorker)
	shardedRes := runWorkload("sharded_64_rwmutex", NewShardedMetaStore(), workers, opsPerWorker)

	expectedWrites := uint64(workers * (opsPerWorker / 20))
	if coarseRes.FinalWrites != expectedWrites || shardedRes.FinalWrites != expectedWrites {
		t.Fatalf("lost writes: coarse=%d sharded=%d expected=%d", coarseRes.FinalWrites, shardedRes.FinalWrites, expectedWrites)
	}

	speedup := shardedRes.MopsPerSec / coarseRes.MopsPerSec
	t.Logf("Coarse RWMutex: %.2f Mops/s (%.2f ms) | Sharded-64: %.2f Mops/s (%.2f ms) | Speedup: %.2fx",
		coarseRes.MopsPerSec, coarseRes.ElapsedMs, shardedRes.MopsPerSec, shardedRes.ElapsedMs, speedup)

	if speedup <= 1.0 {
		t.Fatalf("expected 64-shard RWMutex to outperform coarse RWMutex under 32-goroutine contention, got %.2fx", speedup)
	}

	rep := goBenchReport{
		GoVersion: runtime.Version(),
		NumCPU:    runtime.NumCPU(),
		Coarse:    coarseRes,
		Sharded64: shardedRes,
		Speedup:   speedup,
	}
	outDir := filepath.Join("..", "results")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		t.Fatalf("mkdir results: %v", err)
	}
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		t.Fatalf("marshal json: %v", err)
	}
	if err := os.WriteFile(filepath.Join(outDir, "go_sharded_tombstone.json"), append(raw, '\n'), 0o644); err != nil {
		t.Fatalf("write json: %v", err)
	}
}
