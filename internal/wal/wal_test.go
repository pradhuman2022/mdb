package wal

import (
	"path/filepath"
	"testing"
)

func TestAppendAndReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.wal")

	w, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	want := []Record{
		{Seq: 1, Op: 1, Key: "a", Value: []byte("1")},
		{Seq: 2, Op: 1, Key: "b", Value: []byte("2")},
		{Seq: 3, Op: 2, Key: "a", Value: nil},
	}

	for _, rec := range want {
		if err := w.Append(rec); err != nil {
			t.Fatalf("Append(%+v): %v", rec, err)
		}
	}

	var got []Record
	if err := w.ReplayAll(func(rec Record) {
		got = append(got, rec)
	}); err != nil {
		t.Fatalf("ReplayAll: %v", err)
	}

	if len(got) != len(want) {
		t.Fatalf("expected %d records, got %d", len(want), len(got))
	}
	for i := range want {
		if got[i].Seq != want[i].Seq || got[i].Op != want[i].Op || got[i].Key != want[i].Key || string(got[i].Value) != string(want[i].Value) {
			t.Fatalf("record %d mismatch: got %+v, want %+v", i, got[i], want[i])
		}
	}

	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestReplayAfterReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.wal")

	w, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := w.Append(Record{Seq: 1, Op: 1, Key: "x", Value: []byte("v")}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Simulate a process restart: open the same file again and replay.
	w2, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer w2.Close()

	var got []Record
	if err := w2.ReplayAll(func(rec Record) {
		got = append(got, rec)
	}); err != nil {
		t.Fatalf("ReplayAll after reopen: %v", err)
	}

	if len(got) != 1 || got[0].Key != "x" {
		t.Fatalf("expected 1 record with key %q, got %+v", "x", got)
	}

	// Append should continue after existing data, not overwrite it.
	if err := w2.Append(Record{Seq: 2, Op: 1, Key: "y", Value: []byte("v2")}); err != nil {
		t.Fatalf("Append after reopen: %v", err)
	}

	got = nil
	if err := w2.ReplayAll(func(rec Record) {
		got = append(got, rec)
	}); err != nil {
		t.Fatalf("ReplayAll after second append: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 records after append, got %d: %+v", len(got), got)
	}
}
