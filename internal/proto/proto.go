package proto

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"io"

	"github.com/pradhuman2022/mdb/internal/store"
)

type Op byte

const (
	OpGet Op = iota + 1
	OpSet
	OpDelete
	OpReplicate
	OpDump // returns this node's full current state — see Response.Snapshot
)

type Request struct {
	Op      Op
	Key     string
	Value   []byte // only used when Op == OpSet
	FromSeq uint64 // only used when Op == OpReplicate, meaning send every recoderd after this sequence number
}

type Response struct {
	Found bool
	Value []byte
	Error string // non-empty means the request failed; Found/Value are meaningless

	// Snapshot/LastSeq are only used when Op == OpDump: the node's full
	// current key-value state (including tombstones) and the highest seq
	// it has applied — the latter lets a caller (the monitor) compute
	// replication lag between nodes without any extra request.
	Snapshot map[string]store.Entry
	LastSeq  uint64
}

// Ack is sent by a follower back to the leader, on the same replication
// connection handleReplicate uses to stream records, to confirm a record
// has been durably applied. Used for semi-sync: the leader waits for a
// configured number of Acks before confirming a write to its own client.
type Ack struct {
	Seq uint64
}

func WriteMessage(w io.Writer, v any) error {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		return err
	}
	if err := binary.Write(w, binary.BigEndian, uint32(buf.Len())); err != nil {
		return err
	}
	_, err := w.Write(buf.Bytes())
	return err
}

func ReadMessage(r io.Reader, v any) error {
	var length uint32
	if err := binary.Read(r, binary.BigEndian, &length); err != nil {
		return err
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(r, payload); err != nil {
		return err
	}
	return gob.NewDecoder(bytes.NewReader(payload)).Decode(v)
}
