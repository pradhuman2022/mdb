package engine

import (
	"errors"
	"sync"
	"time"

	"github.com/pradhuman2022/mdb/internal/store"
	"github.com/pradhuman2022/mdb/internal/wal"
)

const (
	opSet byte = 1
	opDel byte = 2
)

// ErrNotLeader is returned by Set/Delete when this node doesn't currently
// believe itself to be the elected leader. Under the candidate model every
// node runs identical code; whether writes are accepted is runtime state
// (isLeader), not static config.
var ErrNotLeader = errors.New("not currently leader")

// ErrStaleEpoch is returned by ApplyReplicated when a record's Epoch is
// lower than the highest this node has already seen — i.e. it came from a
// leader that a newer election has since superseded. This is the fencing
// mechanism: a partitioned-away former leader can keep writing to its own
// WAL all it wants, but nothing it replicates can land on a node that
// already knows about a newer epoch.
var ErrStaleEpoch = errors.New("record epoch is stale (a newer leader has since been elected)")

// Engine ties the WAL and the in-memory Store together: every mutation is
// assigned a seq, appended to the WAL, and only then applied to the Store —
// all under one lock, so seq assignment, durability, and visibility happen
// as a single atomic step. Everything replication-related (live tailing,
// ack tracking for semi-sync) is delegated to replicationHub — see
// replication.go — so this file stays focused on the single-node engine.
type Engine struct {
	mu       sync.Mutex
	w        *wal.WAL
	store    *store.Store
	seq      uint64
	epoch    uint64 // highest leadership epoch this node has seen, from any source
	isLeader bool   // whether this node currently believes it's the elected leader
	repl     *replicationHub
}

// Open opens (or creates) the WAL at path, replays it into a fresh Store to
// rebuild in-memory state, and returns a ready-to-use Engine. epoch is
// restored from the highest Epoch seen in the WAL, not reset to 0 — a
// restarted node must not forget it already saw epoch N and risk accepting
// a stale replication stream from an epoch-(N-1) leader.
func Open(path string) (*Engine, error) {
	w, err := wal.Open(path)
	if err != nil {
		return nil, err
	}

	s := store.NewStore()
	var lastSeq, lastEpoch uint64

	replayErr := w.ReplayAll(func(rec wal.Record) {
		switch rec.Op {
		case opSet:
			s.Set(rec.Key, rec.Value, rec.Seq)
		case opDel:
			s.Delete(rec.Key, rec.Seq)
		}
		if rec.Seq > lastSeq {
			lastSeq = rec.Seq
		}
		if rec.Epoch > lastEpoch {
			lastEpoch = rec.Epoch
		}
	})
	if replayErr != nil {
		return nil, replayErr
	}

	return &Engine{w: w, store: s, seq: lastSeq, epoch: lastEpoch, repl: newReplicationHub()}, nil
}

func (e *Engine) Get(key string) ([]byte, bool) {
	return e.store.Get(key)
}

// Snapshot returns a copy of this node's current key-value state, including
// tombstones. Used by the monitoring dashboard to show a node's full
// contents, not just one key at a time.
func (e *Engine) Snapshot() map[string]store.Entry {
	return e.store.Snapshot()
}

// LastSeq returns the highest seq currently applied. A follower uses this on
// startup/reconnect to tell whichever node is leader where to resume
// streaming from.
func (e *Engine) LastSeq() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.seq
}

// CurrentEpoch returns the highest leadership epoch this node has seen.
func (e *Engine) CurrentEpoch() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.epoch
}

// IsLeader reports whether this node currently believes itself elected.
func (e *Engine) IsLeader() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.isLeader
}

// BecomeLeader marks this node as the active leader under the given epoch.
// The caller (the election state machine) must only call this after
// durably winning both the ZK leader znode and the epoch counter — Engine
// itself has no opinion on how leadership was won, only on enforcing it
// once granted.
func (e *Engine) BecomeLeader(epoch uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.isLeader = true
	if epoch > e.epoch {
		e.epoch = epoch
	}
}

// BecomeFollower demotes this node: Set/Delete start rejecting with
// ErrNotLeader, and any followers currently replicating from this node are
// disconnected immediately (rather than left lingering on a now-frozen
// stream) so they re-discover the real leader promptly instead of waiting
// on a dead connection to time out.
func (e *Engine) BecomeFollower() {
	e.mu.Lock()
	e.isLeader = false
	e.mu.Unlock()

	e.repl.disconnectAllSubscribers()
}

// AdoptEpoch updates this node's known epoch if epoch is newer — used when
// a follower learns of the current leader's epoch from ZooKeeper, so it can
// reject a stale leader's replication stream even before any record
// actually arrives carrying that stale epoch.
func (e *Engine) AdoptEpoch(epoch uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if epoch > e.epoch {
		e.epoch = epoch
	}
}

// ReplayFrom reads the whole WAL and calls fn for every record with
// Seq > fromSeq, in order. Used by a leader to catch a newly (re)connected
// follower up to the present before switching it to live tailing.
func (e *Engine) ReplayFrom(fromSeq uint64, fn func(wal.Record)) error {
	return e.w.ReplayAll(func(rec wal.Record) {
		if rec.Seq > fromSeq {
			fn(rec)
		}
	})
}

// Subscribe registers to receive every record newly written from this point
// on. See replicationHub.subscribe.
func (e *Engine) Subscribe() (<-chan wal.Record, func()) {
	return e.repl.subscribe()
}

// RegisterFollower starts tracking acks from a newly connected follower.
func (e *Engine) RegisterFollower(id string) {
	e.repl.registerFollower(id)
}

// UnregisterFollower stops tracking a follower whose connection closed.
func (e *Engine) UnregisterFollower(id string) {
	e.repl.unregisterFollower(id)
}

// RecordAck notes that follower id has durably applied up through seq.
func (e *Engine) RecordAck(id string, seq uint64) {
	e.repl.recordAck(id, seq)
}

// WaitForAcks blocks until at least want followers have acked at least seq,
// or timeout elapses (returning false). Used for semi-sync writes.
func (e *Engine) WaitForAcks(seq uint64, want int, timeout time.Duration) bool {
	return e.repl.waitForAcks(seq, want, timeout)
}

// ApplyReplicated applies a record received from a leader: it's appended to
// this node's own WAL (for local durability/restart-safety) and then applied
// to the Store, using the seq the leader assigned rather than generating a
// new one. Records at or below the current seq are ignored, since catch-up
// (ReplayFrom) and live tailing (Subscribe) can otherwise both deliver the
// same record once around a follower reconnect.
//
// Records from a stale epoch are rejected outright with ErrStaleEpoch — see
// that error's doc comment. The caller should treat this as a signal to
// stop following whatever sent it and re-discover the real leader, not just
// log and continue.
func (e *Engine) ApplyReplicated(rec wal.Record) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if rec.Epoch < e.epoch {
		return ErrStaleEpoch
	}
	e.epoch = rec.Epoch

	if rec.Seq <= e.seq {
		return nil
	}

	if err := e.w.Append(rec); err != nil {
		return err
	}
	e.seq = rec.Seq

	switch rec.Op {
	case opSet:
		e.store.Set(rec.Key, rec.Value, rec.Seq)
	case opDel:
		e.store.Delete(rec.Key, rec.Seq)
	}
	return nil
}

// Set writes a new value. Returns ErrNotLeader if this node isn't currently
// the elected leader — under the candidate model, whether writes are
// accepted is runtime election state, not static config.
func (e *Engine) Set(key string, value []byte) (uint64, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if !e.isLeader {
		return 0, ErrNotLeader
	}

	seq := e.seq + 1
	rec := wal.Record{Seq: seq, Op: opSet, Key: key, Value: value, Epoch: e.epoch}
	if err := e.w.Append(rec); err != nil {
		return 0, err
	}
	e.seq = seq
	e.store.Set(key, value, seq)
	e.repl.broadcast(rec)
	return seq, nil
}

// Delete writes a tombstone. See Set for the leader/epoch requirements.
func (e *Engine) Delete(key string) (uint64, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if !e.isLeader {
		return 0, ErrNotLeader
	}

	seq := e.seq + 1
	rec := wal.Record{Seq: seq, Op: opDel, Key: key, Epoch: e.epoch}
	if err := e.w.Append(rec); err != nil {
		return 0, err
	}
	e.seq = seq
	e.store.Delete(key, seq)
	e.repl.broadcast(rec)
	return seq, nil
}

func (e *Engine) Close() error {
	return e.w.Close()
}
