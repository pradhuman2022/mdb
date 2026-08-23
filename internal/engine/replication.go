package engine

import (
	"sync"
	"time"

	"github.com/pradhuman2022/mdb/internal/wal"
)

// replicationHub holds everything Engine needs to act as a replication
// leader: pushing new records out to connected followers (live tailing) and
// tracking which followers have acked which seq (for semi-sync quorums).
// It knows nothing about the WAL or Store directly — Engine feeds it
// records and ack notifications, and it fans them out / tallies them.
type replicationHub struct {
	subMu       sync.Mutex
	subscribers map[chan wal.Record]struct{}

	ackMu   sync.Mutex
	acked   map[string]uint64 // followerID -> highest seq it has acked
	ackWake chan struct{}     // closed and replaced on every ack, to wake WaitForAcks
}

func newReplicationHub() *replicationHub {
	return &replicationHub{
		subscribers: make(map[chan wal.Record]struct{}),
		acked:       make(map[string]uint64),
		ackWake:     make(chan struct{}),
	}
}

// subscribe registers a channel that receives every record newly broadcast
// from this point on (not historical ones — pair with Engine.ReplayFrom for
// catch-up first). The returned cancel func must be called when the
// subscriber is done, to stop the channel from being written to and let it
// be garbage collected.
func (h *replicationHub) subscribe() (<-chan wal.Record, func()) {
	ch := make(chan wal.Record, 256)

	h.subMu.Lock()
	h.subscribers[ch] = struct{}{}
	h.subMu.Unlock()

	cancel := func() {
		h.subMu.Lock()
		delete(h.subscribers, ch)
		h.subMu.Unlock()
	}
	return ch, cancel
}

// broadcast pushes rec to every subscriber. Non-blocking: a subscriber
// whose buffer is full (a follower that's badly behind or stuck) has this
// record dropped rather than stalling the leader's write path — that
// follower will need a fresh catch-up (Engine.ReplayFrom) rather than
// relying on the live stream.
func (h *replicationHub) broadcast(rec wal.Record) {
	h.subMu.Lock()
	defer h.subMu.Unlock()
	for ch := range h.subscribers {
		select {
		case ch <- rec:
		default:
		}
	}
}

// disconnectAllSubscribers closes every subscriber channel, ending each
// connected follower's `for rec := range ch` loop (see handleReplicate) so
// its goroutine returns and closes that connection. Used when this node is
// demoted from leader: a follower still attached to a demoted node would
// otherwise sit on a now-permanently-frozen stream (no new writes are
// possible here anymore) instead of promptly re-discovering the real
// leader. Holds the same lock broadcast() does, so a channel can never be
// closed while a send to it is in flight.
func (h *replicationHub) disconnectAllSubscribers() {
	h.subMu.Lock()
	defer h.subMu.Unlock()
	for ch := range h.subscribers {
		close(ch)
		delete(h.subscribers, ch)
	}
}

// registerFollower records that a follower with the given id (its remote
// address is a natural choice) is now connected, starting at ack 0. Call
// once when its replication connection is accepted.
func (h *replicationHub) registerFollower(id string) {
	h.ackMu.Lock()
	defer h.ackMu.Unlock()
	h.acked[id] = 0
}

// unregisterFollower removes a follower's ack tracking, e.g. when its
// replication connection closes. Without this, a disconnected follower's
// last-known ack would keep counting toward future waitForAcks quorums even
// though it's no longer receiving anything.
func (h *replicationHub) unregisterFollower(id string) {
	h.ackMu.Lock()
	delete(h.acked, id)
	h.wakeAckWaitersLocked()
	h.ackMu.Unlock()
}

// recordAck notes that follower id has durably applied up through seq.
// Wakes any goroutine blocked in waitForAcks so it can recheck.
func (h *replicationHub) recordAck(id string, seq uint64) {
	h.ackMu.Lock()
	if _, registered := h.acked[id]; registered && seq > h.acked[id] {
		h.acked[id] = seq
	}
	h.wakeAckWaitersLocked()
	h.ackMu.Unlock()
}

// wakeAckWaitersLocked must be called with ackMu held.
func (h *replicationHub) wakeAckWaitersLocked() {
	close(h.ackWake)
	h.ackWake = make(chan struct{})
}

// waitForAcks blocks until at least want followers have acked at least seq,
// or timeout elapses. Returns false on timeout — the caller (the leader's
// client-facing write path) decides what that means for the client, e.g.
// failing the write rather than silently degrading to async.
func (h *replicationHub) waitForAcks(seq uint64, want int, timeout time.Duration) bool {
	deadline := time.After(timeout)
	for {
		h.ackMu.Lock()
		wake := h.ackWake
		count := 0
		for _, acked := range h.acked {
			if acked >= seq {
				count++
			}
		}
		h.ackMu.Unlock()

		if count >= want {
			return true
		}

		select {
		case <-wake:
			continue // an ack (or unregister) happened, recheck the count
		case <-deadline:
			return false
		}
	}
}
