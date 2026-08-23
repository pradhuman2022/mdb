package store

import "sync"

type Entry struct {
	Value   []byte
	Seq     uint64
	Deleted bool
}

type Store struct {
	mem map[string]Entry
	mu  sync.RWMutex
	seq uint64
}

func NewStore() *Store {
	return &Store{
		mem: make(map[string]Entry),
	}
}

func (s *Store) Get(key string) ([]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	entry, ok := s.mem[key]

	if !ok || entry.Deleted {
		return nil, false
	}

	return entry.Value, ok
}

// Set writes a value under a seq assigned externally (by the WAL/Engine).
// Seq must always be provided by the caller, since it has to match whatever
// was written to the WAL for this same mutation, and (once replication
// exists) match the seq every other replica agrees this write happened at.
func (s *Store) Set(key string, value []byte, seq uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.mem[key] = Entry{
		Value:   value,
		Seq:     seq,
		Deleted: false,
	}
	if seq > s.seq {
		s.seq = seq
	}
}

// Delete writes a tombstone under a seq assigned externally, mirroring Set.
func (s *Store) Delete(key string, seq uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry := s.mem[key]
	s.mem[key] = Entry{
		Value:   entry.Value,
		Seq:     seq,
		Deleted: true,
	}
	if seq > s.seq {
		s.seq = seq
	}
}

// Snapshot returns a copy of the current state, including tombstones — see
// the tombstone discussion from milestone 0: a monitoring/replication
// consumer needs to see deleted keys, not just live ones, so this can't
// just filter them out. Copies both the map and each Value slice so a
// caller can't mutate the Store through the returned data.
func (s *Store) Snapshot() map[string]Entry {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make(map[string]Entry, len(s.mem))
	for k, e := range s.mem {
		valueCopy := make([]byte, len(e.Value))
		copy(valueCopy, e.Value)
		out[k] = Entry{Value: valueCopy, Seq: e.Seq, Deleted: e.Deleted}
	}
	return out
}
