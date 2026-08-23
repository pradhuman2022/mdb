// Package zkschema defines the ZooKeeper znode layout shared by mdbd
// (writer) and mdbctl (reader), so both agree on where nodes register
// themselves without duplicating path strings in two binaries.
package zkschema

import "encoding/json"

const (
	RootPath      = "/mdb"
	LeaderPath    = "/mdb/leader"
	FollowersPath = "/mdb/followers"
	// EpochPath holds the cluster's highest-ever-issued epoch as a durable
	// counter, separate from the (ephemeral) leader znode. It must survive
	// a leader dying so the next election always issues a strictly higher
	// epoch than any before it — this is what a stale former leader's
	// writes get fenced out by, even if it's still reachable by a client
	// during a network partition.
	EpochPath = "/mdb/epoch"
)

// LeaderInfo is the JSON-encoded data stored in LeaderPath's znode. JSON
// (not gob) deliberately, so `zkCli.sh get /mdb/leader` is human-readable
// during debugging — this is a small, stable, cross-tool interop point.
type LeaderInfo struct {
	Addr  string `json:"addr"`
	Epoch uint64 `json:"epoch"`
}

func (l LeaderInfo) Encode() []byte {
	data, _ := json.Marshal(l) // fixed shape, Marshal can't fail here
	return data
}

func DecodeLeaderInfo(data []byte) (LeaderInfo, error) {
	var l LeaderInfo
	err := json.Unmarshal(data, &l)
	return l, err
}
