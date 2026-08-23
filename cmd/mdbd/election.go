package main

import (
	"context"
	"log"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/go-zookeeper/zk"

	"github.com/pradhuman2022/mdb/internal/engine"
	"github.com/pradhuman2022/mdb/internal/proto"
	"github.com/pradhuman2022/mdb/internal/wal"
	"github.com/pradhuman2022/mdb/internal/zkschema"
)

const (
	zkSessionTimeout = 10 * time.Second
	zkRetryDelay     = 2 * time.Second
)

// LIMITATION: election is a plain "first Create wins" race — it does not
// check which candidate has the freshest log. Real safety needs Raft
// (milestone 7). See CLAUDE.md.

// runCandidate keeps this node in the election for the life of the
// process. One ZK session at a time; on session loss it demotes itself
// and reconnects fresh.
func runCandidate(zkAddr, selfAddr string, e *engine.Engine) {
	for {
		conn, events, err := zk.Connect([]string{zkAddr}, zkSessionTimeout)
		if err != nil {
			log.Printf("zk connect: %v, retrying in %s", err, zkRetryDelay)
			time.Sleep(zkRetryDelay)
			continue
		}

		expired := watchSessionExpiry(events)
		runElectionLoop(conn, expired, selfAddr, e)

		e.BecomeFollower() // session is gone either way
		conn.Close()
	}
}

// watchSessionExpiry drains conn's event stream (required by the zk
// client) and signals once, the moment the session expires.
func watchSessionExpiry(events <-chan zk.Event) <-chan struct{} {
	expired := make(chan struct{})
	go func() {
		var once sync.Once
		for ev := range events {
			if ev.State == zk.StateExpired {
				once.Do(func() { close(expired) })
			}
		}
	}()
	return expired
}

// runElectionLoop: no leader -> try to win it; someone else is leader ->
// follow them until that changes. Returns once expired fires.
func runElectionLoop(conn *zk.Conn, expired <-chan struct{}, selfAddr string, e *engine.Engine) {
	ensureBasePaths(conn)

	for {
		select {
		case <-expired:
			return
		default:
		}

		data, _, watch, err := conn.GetW(zkschema.LeaderPath)
		switch {
		case err == zk.ErrNoNode:
			if becomeLeaderAndHold(conn, selfAddr, expired, e) {
				return // we were leader; session is now gone
			}

		case err != nil:
			log.Printf("watch leader znode: %v", err)
			time.Sleep(zkRetryDelay)

		default:
			followUntilLeaderChanges(conn, data, watch, expired, selfAddr, e)
		}
	}
}

// becomeLeaderAndHold tries to win the election. If it wins, it blocks
// until the session dies and returns true. If it loses the race, returns
// false immediately so the caller can fall back to following.
func becomeLeaderAndHold(conn *zk.Conn, selfAddr string, expired <-chan struct{}, e *engine.Engine) bool {
	won, epoch, err := tryBecomeLeader(conn, selfAddr)
	if err != nil {
		log.Printf("election attempt: %v", err)
		time.Sleep(zkRetryDelay)
		return false
	}
	if !won {
		return false
	}

	log.Printf("elected leader (epoch %d)", epoch)
	e.BecomeLeader(epoch)
	<-expired
	return true
}

// tryBecomeLeader bumps the durable epoch counter and creates the
// ephemeral leader znode. The Create IS the lock: ZooKeeper guarantees
// only one caller can ever succeed on the same path.
func tryBecomeLeader(conn *zk.Conn, selfAddr string) (won bool, epoch uint64, err error) {
	data, stat, err := conn.Get(zkschema.EpochPath)
	if err != nil {
		return false, 0, err
	}
	current, _ := strconv.ParseUint(string(data), 10, 64)
	newEpoch := current + 1

	info := zkschema.LeaderInfo{Addr: selfAddr, Epoch: newEpoch}
	_, err = conn.Create(zkschema.LeaderPath, info.Encode(), zk.FlagEphemeral, zk.WorldACL(zk.PermAll))
	if err == zk.ErrNodeExists {
		return false, 0, nil // someone else won, not a failure
	}
	if err != nil {
		return false, 0, err
	}

	// Persist the epoch bump (CAS). If this fails, give the leader znode
	// back up rather than hold leadership under an epoch nobody recorded.
	if _, err := conn.Set(zkschema.EpochPath, []byte(strconv.FormatUint(newEpoch, 10)), stat.Version); err != nil {
		conn.Delete(zkschema.LeaderPath, -1)
		return false, 0, err
	}
	return true, newEpoch, nil
}

// followUntilLeaderChanges registers as a follower of leaderData's node
// and replicates from it until watch or expired fires.
func followUntilLeaderChanges(conn *zk.Conn, leaderData []byte, watch <-chan zk.Event, expired <-chan struct{}, selfAddr string, e *engine.Engine) {
	info, err := zkschema.DecodeLeaderInfo(leaderData)
	if err != nil {
		log.Printf("decode leader znode: %v", err)
		time.Sleep(zkRetryDelay)
		return
	}

	followerPath := registerAsFollower(conn, selfAddr)
	defer deregisterFollower(conn, followerPath)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		replicateLoop(ctx, info.Addr, e)
	}()

	select {
	case <-watch:
	case <-expired:
	}
	cancel() // stops replicateLoop and force-closes its connection, see replicateOnce
	<-done
}

// replicateLoop reconnects to leaderAddr with a fixed backoff until ctx
// is cancelled.
func replicateLoop(ctx context.Context, leaderAddr string, e *engine.Engine) {
	for ctx.Err() == nil {
		if err := replicateOnce(ctx, leaderAddr, e); err != nil {
			log.Printf("replication from %s: %v", leaderAddr, err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

// replicateOnce runs one replication connection: catch up, then tail new
// writes, until ctx is cancelled or the connection errors.
func replicateOnce(ctx context.Context, leaderAddr string, e *engine.Engine) error {
	conn, err := net.Dial("tcp", leaderAddr)
	if err != nil {
		return err
	}
	defer conn.Close()

	// Close conn the instant ctx is cancelled, so a blocked ReadMessage
	// below doesn't wait for the leader's next write.
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()

	req := proto.Request{Op: proto.OpReplicate, FromSeq: e.LastSeq()}
	if err := proto.WriteMessage(conn, req); err != nil {
		return err
	}

	for {
		var rec wal.Record
		if err := proto.ReadMessage(conn, &rec); err != nil {
			return err
		}
		if err := e.ApplyReplicated(rec); err != nil {
			return err // stale epoch: stop, let the caller re-check who's leader
		}
		if err := proto.WriteMessage(conn, proto.Ack{Seq: rec.Seq}); err != nil {
			return err
		}
	}
}

func registerAsFollower(conn *zk.Conn, selfAddr string) string {
	path, err := conn.Create(zkschema.FollowersPath+"/member-", []byte(selfAddr), zk.FlagEphemeral|zk.FlagSequence, zk.WorldACL(zk.PermAll))
	if err != nil {
		log.Printf("register as follower: %v", err)
		return ""
	}
	return path
}

func deregisterFollower(conn *zk.Conn, path string) {
	if path == "" {
		return
	}
	if err := conn.Delete(path, -1); err != nil && err != zk.ErrNoNode {
		log.Printf("deregister follower %s: %v", path, err)
	}
}

// ensureBasePaths creates the fixed persistent znodes if missing.
// EpochPath starts at "0" so the first-ever election issues epoch 1.
func ensureBasePaths(conn *zk.Conn) {
	ensureNode(conn, zkschema.RootPath, []byte{})
	ensureNode(conn, zkschema.FollowersPath, []byte{})
	ensureNode(conn, zkschema.EpochPath, []byte("0"))
}

func ensureNode(conn *zk.Conn, path string, initial []byte) {
	exists, _, err := conn.Exists(path)
	if err != nil {
		log.Printf("check zk node %s: %v", path, err)
		return
	}
	if !exists {
		if _, err := conn.Create(path, initial, 0, zk.WorldACL(zk.PermAll)); err != nil && err != zk.ErrNodeExists {
			log.Printf("create zk node %s: %v", path, err)
		}
	}
}
