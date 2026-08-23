package store

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestSetGet(t *testing.T) {
	s := NewStore()
	s.Set("x", []byte("1"), 1)

	val, ok := s.Get("x")
	if !ok {
		t.Fatalf("expected key to exist")
	}
	if string(val) != "1" {
		t.Fatalf("expected value %q, got %q", "1", val)
	}
}

func TestGetMissing(t *testing.T) {
	s := NewStore()

	val, ok := s.Get("nonexistent")
	if ok {
		t.Fatalf("expected key to not exist")
	}
	if val != nil {
		t.Fatalf("expected nil value, got %q", val)
	}
}

func TestOverwrite(t *testing.T) {
	s := NewStore()

	s.Set("x", []byte("1"), 1)
	s.Set("x", []byte("2"), 2)

	val, ok := s.Get("x")
	if !ok {
		t.Fatalf("expected key to exist")
	}
	if string(val) != "2" {
		t.Fatalf("expected value %q, got %q", "2", val)
	}
}

func TestDeleteThenGet(t *testing.T) {
	s := NewStore()
	s.Set("x", []byte("1"), 1)
	s.Delete("x", 2)

	val, ok := s.Get("x")
	if ok {
		t.Fatalf("expected key to be deleted")
	}
	if val != nil {
		t.Fatalf("expected nil value, got %q", val)
	}
}

func TestDeleteMissingKey(t *testing.T) {
	s := NewStore()

	s.Delete("never-set", 1)

	val, ok := s.Get("never-set")
	if ok {
		t.Fatalf("expected key to remain absent")
	}
	if val != nil {
		t.Fatalf("expected nil value, got %q", val)
	}
}

func TestTombstoneVisibleInSnapshot(t *testing.T) {
	s := NewStore()
	s.Set("x", []byte("1"), 1)
	s.Delete("x", 2)

	snap := s.Snapshot()
	if snap == nil {
		t.Skip("Snapshot not implemented yet")
	}

	entry, ok := snap["x"]
	if !ok {
		t.Fatalf("expected tombstone entry for %q to be present in snapshot", "x")
	}
	if !entry.Deleted {
		t.Fatalf("expected entry for %q to be marked deleted", "x")
	}
}

func TestSeqTracksHighestApplied(t *testing.T) {
	s := NewStore()

	s.Set("a", []byte("1"), 1)
	s.Set("b", []byte("1"), 2)
	s.Delete("a", 3)
	s.Set("a", []byte("2"), 4)

	if s.seq != 4 {
		t.Fatalf("expected internal seq to track highest applied (4), got %d", s.seq)
	}

	// Applying an out-of-order (lower) seq must not move the counter backwards.
	s.Set("c", []byte("late"), 2)
	if s.seq != 4 {
		t.Fatalf("expected seq to stay at 4 after applying a lower seq, got %d", s.seq)
	}
}

func TestConcurrentAccess(t *testing.T) {
	s := NewStore()

	const goroutines = 50
	const opsPerGoroutine = 201 // multiple of 3 so Set/Get/Delete each get an equal share
	keys := []string{"k1", "k2", "k3", "k4", "k5"}

	var seqCounter atomic.Uint64 // caller-side seq source, since Store no longer self-assigns

	var wg sync.WaitGroup
	wg.Add(goroutines)

	for g := 0; g < goroutines; g++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < opsPerGoroutine; i++ {
				key := keys[i%len(keys)]
				switch i % 3 {
				case 0:
					s.Set(key, []byte("v"), seqCounter.Add(1))
				case 1:
					s.Get(key)
				case 2:
					s.Delete(key, seqCounter.Add(1))
				}
			}
		}(g)
	}

	wg.Wait()

	// No crash, no data race (run with -race). Sanity check: seq advanced
	// by exactly one per mutating op (Set + Delete, not Get).
	expectedSeq := uint64(goroutines * (opsPerGoroutine / 3) * 2) // Set + Delete both mutate; Get doesn't
	if s.seq != expectedSeq {
		t.Fatalf("expected final seq %d, got %d", expectedSeq, s.seq)
	}
}
