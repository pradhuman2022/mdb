package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-zookeeper/zk"

	"github.com/pradhuman2022/mdb/internal/zkschema"
)

const zkSessionTimeout = 10 * time.Second

// silentZKLogger discards the zk client's default connect/disconnect
// chatter ("connected to...", "recv loop terminated: EOF", ...) — normal
// per-call noise for a short-lived CLI that opens a fresh connection per
// invocation, not something a user running `mdbctl get` needs to see.
type silentZKLogger struct{}

func (silentZKLogger) Printf(string, ...any) {}

func queryLeaderZK(zkAddr string) (string, error) {
	conn, _, err := zk.Connect([]string{zkAddr}, zkSessionTimeout, zk.WithLogger(silentZKLogger{}))
	if err != nil {
		return "", fmt.Errorf("connect to zookeeper: %w", err)
	}
	defer conn.Close()

	data, _, err := conn.Get(zkschema.LeaderPath)
	if err != nil {
		if err == zk.ErrNoNode {
			return "", fmt.Errorf("no leader currently registered in zookeeper")
		}
		return "", err
	}
	info, err := zkschema.DecodeLeaderInfo(data)
	if err != nil {
		return "", fmt.Errorf("decode leader znode: %w", err)
	}
	return info.Addr, nil
}

func queryFollowersZK(zkAddr string) ([]string, error) {
	conn, _, err := zk.Connect([]string{zkAddr}, zkSessionTimeout, zk.WithLogger(silentZKLogger{}))
	if err != nil {
		return nil, fmt.Errorf("connect to zookeeper: %w", err)
	}
	defer conn.Close()

	children, _, err := conn.Children(zkschema.FollowersPath)
	if err != nil {
		if err == zk.ErrNoNode {
			return nil, nil // parent not created yet -> no followers registered
		}
		return nil, err
	}
	// Sequential znode names are zero-padded and sort lexically in creation
	// order, giving deterministic round-robin ordering across calls.
	sort.Strings(children)

	addrs := make([]string, 0, len(children))
	for _, child := range children {
		data, _, err := conn.Get(zkschema.FollowersPath + "/" + child)
		if err != nil {
			continue // znode expired between Children() and Get(); skip it
		}
		addrs = append(addrs, string(data))
	}
	return addrs, nil
}

// resolveTarget picks which node address to actually connect to, given the
// command the user wants to run: writes must go to the leader, reads can go
// to any live follower (round-robin), falling back to the leader if none
// are currently registered.
func resolveTarget(zkAddr, cmd string) (string, error) {
	switch cmd {
	case "set", "del":
		return queryLeaderZK(zkAddr)
	case "get":
		return pickReadTarget(zkAddr)
	default:
		return "", fmt.Errorf("unknown command %q", cmd)
	}
}

// pickReadTarget chooses which node to send a read to: round-robin across
// live followers if any are registered (spreading read load, the whole
// point of having followers), falling back to the leader if none are.
func pickReadTarget(zkAddr string) (string, error) {
	followers, err := queryFollowersZK(zkAddr)
	if err != nil {
		return "", err
	}
	if len(followers) == 0 {
		return queryLeaderZK(zkAddr)
	}
	i := nextRoundRobinIndex(len(followers))
	return followers[i], nil
}

// nextRoundRobinIndex persists a counter across mdbctl invocations (each
// invocation is a fresh, short-lived process) in a small state file, so
// consecutive `mdbctl get` calls actually cycle through followers instead
// of each independently "starting over" at index 0.
func nextRoundRobinIndex(n int) int {
	path := rrStatePath()

	count := 0
	if data, err := os.ReadFile(path); err == nil {
		if v, err := strconv.Atoi(strings.TrimSpace(string(data))); err == nil {
			count = v
		}
	}

	_ = os.WriteFile(path, []byte(strconv.Itoa(count+1)), 0644)
	return count % n
}

func rrStatePath() string {
	dir, err := os.UserCacheDir()
	if err != nil {
		dir = os.TempDir()
	}
	return filepath.Join(dir, "mdbctl-rr-state")
}
