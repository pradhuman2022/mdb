package wal

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"io"
	"os"
	"sync"
)

type Record struct {
	Seq   uint64
	Op    byte
	Key   string
	Value []byte
	// Epoch is the leadership term this record was written under (bumped
	// by exactly one on every successful election). A follower rejects any
	// incoming record with a lower epoch than the highest it has already
	// seen — this is what prevents a stale, partitioned-away former leader
	// from corrupting state if it keeps accepting writes locally after a
	// new leader has already been elected.
	Epoch uint64
}

type WAL struct {
	mu sync.Mutex
	f  *os.File
}

func Open(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	return &WAL{f: f}, nil
}

func (w *WAL) Append(rec Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(rec); err != nil {
		return err
	}

	if err := binary.Write(w.f, binary.BigEndian, uint32(buf.Len())); err != nil {
		return err
	}
	if _, err := w.f.Write(buf.Bytes()); err != nil {
		return err
	}

	return w.f.Sync()
}

func (w *WAL) ReplayAll(fn func(Record)) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if _, err := w.f.Seek(0, io.SeekStart); err != nil {
		return err
	}

	for {
		var length uint32
		if err := binary.Read(w.f, binary.BigEndian, &length); err != nil {
			if err == io.EOF {
				break
			}
			return err
		}

		payload := make([]byte, length)
		if _, err := io.ReadFull(w.f, payload); err != nil {
			return err
		}

		var rec Record
		if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&rec); err != nil {
			return err
		}
		fn(rec)
	}

	// Seek back to the end so subsequent Appends continue writing after
	// existing records rather than corrupting the file mid-stream.
	_, err := w.f.Seek(0, io.SeekEnd)
	return err
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.f.Close()
}
