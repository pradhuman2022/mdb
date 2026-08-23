package engine

import (
	"path/filepath"
	"testing"

	"github.com/pradhuman2022/mdb/internal/wal"
)

func TestSetGetDelete(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.wal")

	e, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer e.Close()
	e.BecomeLeader(1)

	if _, err := e.Set("x", []byte("1")); err != nil {
		t.Fatalf("Set: %v", err)
	}

	val, ok := e.Get("x")
	if !ok || string(val) != "1" {
		t.Fatalf("Get(x) = (%q, %v), want (%q, true)", val, ok, "1")
	}

	if _, err := e.Delete("x"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, ok := e.Get("x"); ok {
		t.Fatalf("expected x to be deleted")
	}
}

func TestSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.wal")

	e1, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	e1.BecomeLeader(1)
	if _, err := e1.Set("foo", []byte("bar")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if _, err := e1.Set("baz", []byte("qux")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if _, err := e1.Delete("baz"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if err := e1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Simulate a crash + restart: reopen against the same WAL file.
	e2, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer e2.Close()

	val, ok := e2.Get("foo")
	if !ok || string(val) != "bar" {
		t.Fatalf("Get(foo) after restart = (%q, %v), want (%q, true)", val, ok, "bar")
	}
	if _, ok := e2.Get("baz"); ok {
		t.Fatalf("expected baz to remain deleted after restart")
	}

	// seq should continue from where it left off, not restart at 0.
	e2.BecomeLeader(2)
	seq, err := e2.Set("new", []byte("v"))
	if err != nil {
		t.Fatalf("Set after restart: %v", err)
	}
	if seq <= 3 {
		t.Fatalf("expected seq > 3 after replaying 3 prior records, got %d", seq)
	}
}

func TestSetRejectedWhenNotLeader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.wal")

	e, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer e.Close()

	// Fresh Engine starts as a non-leader — nothing has elected it yet.
	if _, err := e.Set("x", []byte("1")); err != ErrNotLeader {
		t.Fatalf("Set on non-leader: got err %v, want ErrNotLeader", err)
	}
	if _, err := e.Delete("x"); err != ErrNotLeader {
		t.Fatalf("Delete on non-leader: got err %v, want ErrNotLeader", err)
	}
}

func TestBecomeFollowerRejectsFurtherWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.wal")

	e, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer e.Close()

	e.BecomeLeader(1)
	if _, err := e.Set("x", []byte("1")); err != nil {
		t.Fatalf("Set while leader: %v", err)
	}

	e.BecomeFollower()
	if _, err := e.Set("y", []byte("2")); err != ErrNotLeader {
		t.Fatalf("Set after demotion: got err %v, want ErrNotLeader", err)
	}
}

func TestApplyReplicatedRejectsStaleEpoch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.wal")

	e, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer e.Close()

	// This node has already learned (e.g. via ZK) that epoch 5 is current —
	// perhaps a new leader was elected before this record from the old
	// epoch-3 leader managed to arrive.
	e.AdoptEpoch(5)

	err = e.ApplyReplicated(wal.Record{Seq: 1, Op: 1, Key: "x", Value: []byte("v"), Epoch: 3})
	if err != ErrStaleEpoch {
		t.Fatalf("ApplyReplicated with stale epoch: got err %v, want ErrStaleEpoch", err)
	}
	if _, ok := e.Get("x"); ok {
		t.Fatalf("stale-epoch record must not have been applied")
	}

	// A record from the current (or newer) epoch must still apply normally.
	if err := e.ApplyReplicated(wal.Record{Seq: 1, Op: 1, Key: "x", Value: []byte("v"), Epoch: 5}); err != nil {
		t.Fatalf("ApplyReplicated with current epoch: %v", err)
	}
	if val, ok := e.Get("x"); !ok || string(val) != "v" {
		t.Fatalf("Get(x) = (%q, %v), want (%q, true)", val, ok, "v")
	}
}

func TestOpenRestoresEpochFromWAL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.wal")

	e1, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	e1.BecomeLeader(7)
	if _, err := e1.Set("x", []byte("1")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := e1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	e2, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer e2.Close()

	if got := e2.CurrentEpoch(); got != 7 {
		t.Fatalf("expected restored epoch 7, got %d", got)
	}

	// A record claiming an older epoch than what was restored must still
	// be rejected after a restart — the fencing guarantee must survive a
	// crash, not just hold in-memory.
	if err := e2.ApplyReplicated(wal.Record{Seq: 99, Op: 1, Key: "y", Value: []byte("v"), Epoch: 6}); err != ErrStaleEpoch {
		t.Fatalf("ApplyReplicated with epoch older than restored: got err %v, want ErrStaleEpoch", err)
	}
}
