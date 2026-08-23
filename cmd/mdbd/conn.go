package main

import (
	"fmt"
	"log"
	"net"
	"time"

	"github.com/pradhuman2022/mdb/internal/engine"
	"github.com/pradhuman2022/mdb/internal/proto"
	"github.com/pradhuman2022/mdb/internal/wal"
)

// handleConn serves one client connection. Every node runs this same
// handler — under the candidate model there's no config-time distinction
// between "a leader's handler" and "a follower's handler"; whether a write
// is accepted is decided per-request by e.IsLeader(), which reflects
// runtime election state and can change under this connection's feet if a
// failover happens mid-session.
//
// readTimeout/writeTimeout bound each individual conn.Read/conn.Write on
// this normal request-response path, so a stalled client can't hold a
// server goroutine open forever. They're deliberately NOT applied once a
// connection becomes a replication stream (see handleReplicate), since that
// connection is expected to sit idle between writes.
func handleConn(conn net.Conn, e *engine.Engine, syncAcks int, syncTimeout, readTimeout, writeTimeout time.Duration) {
	defer conn.Close()
	for {
		conn.SetReadDeadline(time.Now().Add(readTimeout))
		var req proto.Request
		if err := proto.ReadMessage(conn, &req); err != nil {
			return // client disconnected, timed out, or error — close this connection
		}

		if req.Op == proto.OpReplicate {
			conn.SetDeadline(time.Time{}) // clear: this connection is now a long-lived replication stream
			handleReplicate(conn, e, req.FromSeq)
			return // connection is now dedicated to streaming, nothing more to read
		}

		var resp proto.Response
		switch req.Op {
		case proto.OpGet:
			val, ok := e.Get(req.Key)
			resp = proto.Response{Found: ok, Value: val}
		case proto.OpDump:
			resp = proto.Response{Snapshot: e.Snapshot(), LastSeq: e.LastSeq()}
		case proto.OpSet:
			seq, err := e.Set(req.Key, req.Value)
			if err != nil {
				resp = writeErrorResponse(err)
				break
			}
			resp = confirmWrite(e, seq, syncAcks, syncTimeout)
		case proto.OpDelete:
			seq, err := e.Delete(req.Key)
			if err != nil {
				resp = writeErrorResponse(err)
				break
			}
			resp = confirmWrite(e, seq, syncAcks, syncTimeout)
		}

		conn.SetWriteDeadline(time.Now().Add(writeTimeout))
		if err := proto.WriteMessage(conn, resp); err != nil {
			return
		}
	}
}

// writeErrorResponse turns a Set/Delete error into a client-facing
// Response. engine.ErrNotLeader is the expected, common case (this node
// isn't currently elected) and isn't logged as a server-side problem;
// anything else (e.g. a WAL append failure) is a real fault worth a log
// line, not just a quiet error string to the client.
func writeErrorResponse(err error) proto.Response {
	if err != engine.ErrNotLeader {
		log.Printf("write failed: %v", err)
	}
	return proto.Response{Error: err.Error()}
}

// confirmWrite implements the semi-sync wait: if syncAcks is 0, the write
// is already durable on this node and that's enough (async replication,
// milestone 3 behavior). Otherwise, block for up to syncTimeout for that
// many followers to ack seq before telling the client it succeeded.
func confirmWrite(e *engine.Engine, seq uint64, syncAcks int, syncTimeout time.Duration) proto.Response {
	if syncAcks <= 0 {
		return proto.Response{Found: true}
	}
	if !e.WaitForAcks(seq, syncAcks, syncTimeout) {
		return proto.Response{Error: fmt.Sprintf("timed out waiting for %d follower ack(s) for seq %d", syncAcks, seq)}
	}
	return proto.Response{Found: true}
}

// handleReplicate serves one follower's replication connection: first send
// every record newer than fromSeq (catch-up), then keep streaming new
// records as they're written (live tail). Concurrently, a second goroutine
// reads Acks the follower sends back on the same connection and feeds them
// into Engine's ack tracking, which confirmWrite (semi-sync) blocks on.
// Runs until the follower disconnects, a write fails, or this node stops
// being leader (BecomeFollower force-closes the subscriber channel this
// depends on — see Engine.BecomeFollower).
//
// Refuses the request outright if this node isn't currently leader: only
// the actual elected leader should ever serve a replication subscription —
// a demoted former leader serving one would hand out a frozen, increasingly
// stale stream to a follower that would otherwise be better off
// re-discovering the real leader via ZooKeeper.
func handleReplicate(conn net.Conn, e *engine.Engine, fromSeq uint64) {
	if !e.IsLeader() {
		// Deliberately write nothing: this connection only ever carries
		// wal.Record frames from here on, so a proto.Response here would
		// just corrupt the stream from the follower's point of view.
		// Closing it (handleConn's defer does this) gives the follower a
		// clean EOF instead — same practical effect, no confusing decode
		// error on their side.
		log.Printf("refusing replication subscription from %s: %v", conn.RemoteAddr(), engine.ErrNotLeader)
		return
	}

	followerID := conn.RemoteAddr().String()
	e.RegisterFollower(followerID)
	defer e.UnregisterFollower(followerID)

	go func() {
		for {
			var ack proto.Ack
			if err := proto.ReadMessage(conn, &ack); err != nil {
				return // connection closed (by us, once the write loop below returns) or follower gone
			}
			e.RecordAck(followerID, ack.Seq)
		}
	}()

	var sendErr error
	if err := e.ReplayFrom(fromSeq, func(rec wal.Record) {
		if sendErr != nil {
			return // already failed once, stop wasting writes on a dead connection
		}
		sendErr = proto.WriteMessage(conn, rec)
	}); err != nil {
		log.Printf("replay for replication: %v", err)
		return
	}
	if sendErr != nil {
		return
	}

	ch, cancel := e.Subscribe()
	defer cancel()
	for rec := range ch {
		if err := proto.WriteMessage(conn, rec); err != nil {
			return
		}
	}
}
