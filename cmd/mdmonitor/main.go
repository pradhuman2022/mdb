// mdmonitor is a small standalone dashboard: it polls ZooKeeper for cluster
// membership and every known node for its full state, then serves a
// self-refreshing HTML page showing ZK registrations and per-node
// key-value contents side by side — useful for actually watching
// replication lag and tombstones happen, instead of reasoning about them.
package main

import (
	_ "embed"
	"encoding/json"
	"flag"
	"log"
	"net"
	"net/http"
	"sort"
	"time"

	"github.com/go-zookeeper/zk"

	"github.com/pradhuman2022/mdb/internal/proto"
	"github.com/pradhuman2022/mdb/internal/zkschema"
)

//go:embed dashboard.html
var dashboardHTML []byte

type nodeView struct {
	Addr      string      `json:"addr"`
	Role      string      `json:"role"`            // "leader" or "follower", from ZK's perspective
	Epoch     uint64      `json:"epoch,omitempty"` // only set for the leader, from its znode data
	Reachable bool        `json:"reachable"`
	LastSeq   uint64      `json:"lastSeq"`
	Error     string      `json:"error,omitempty"`
	Entries   []entryView `json:"entries"`
}

type entryView struct {
	Key     string `json:"key"`
	Value   string `json:"value"`
	Seq     uint64 `json:"seq"`
	Deleted bool   `json:"deleted"`
}

type clusterView struct {
	FetchedAt string     `json:"fetchedAt"`
	ZKAddr    string     `json:"zkAddr"`
	ZKError   string     `json:"zkError,omitempty"`
	Nodes     []nodeView `json:"nodes"`
}

func main() {
	httpAddr := flag.String("addr", ":8090", "address to serve the dashboard on")
	zkAddr := flag.String("zk", "localhost:2181", "zookeeper address")
	flag.Parse()

	http.HandleFunc("/api/state", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(fetchClusterView(*zkAddr))
	})
	http.HandleFunc("/", serveDashboard)

	log.Printf("mdmonitor serving %s (watching zookeeper at %s)", *httpAddr, *zkAddr)
	log.Fatal(http.ListenAndServe(*httpAddr, nil))
}

func fetchClusterView(zkAddr string) clusterView {
	view := clusterView{FetchedAt: time.Now().Format(time.RFC3339), ZKAddr: zkAddr}

	conn, _, err := zk.Connect([]string{zkAddr}, 5*time.Second, zk.WithLogger(silentZKLogger{}))
	if err != nil {
		view.ZKError = err.Error()
		return view
	}
	defer conn.Close()

	type target struct {
		addr, role string
		epoch      uint64
	}
	var targets []target

	if data, _, err := conn.Get(zkschema.LeaderPath); err == nil {
		if info, decodeErr := zkschema.DecodeLeaderInfo(data); decodeErr == nil {
			targets = append(targets, target{addr: info.Addr, role: "leader", epoch: info.Epoch})
		} else {
			log.Printf("decode leader znode: %v", decodeErr)
		}
	}

	if children, _, err := conn.Children(zkschema.FollowersPath); err == nil {
		sort.Strings(children)
		for _, child := range children {
			if data, _, err := conn.Get(zkschema.FollowersPath + "/" + child); err == nil {
				targets = append(targets, target{addr: string(data), role: "follower"})
			}
		}
	}

	for _, t := range targets {
		nv := fetchNodeView(t.addr, t.role)
		nv.Epoch = t.epoch
		view.Nodes = append(view.Nodes, nv)
	}
	return view
}

func fetchNodeView(addr, role string) nodeView {
	nv := nodeView{Addr: addr, Role: role}

	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		nv.Error = err.Error()
		return nv
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(5 * time.Second))

	if err := proto.WriteMessage(conn, proto.Request{Op: proto.OpDump}); err != nil {
		nv.Error = err.Error()
		return nv
	}
	var resp proto.Response
	if err := proto.ReadMessage(conn, &resp); err != nil {
		nv.Error = err.Error()
		return nv
	}

	nv.Reachable = true
	nv.LastSeq = resp.LastSeq

	keys := make([]string, 0, len(resp.Snapshot))
	for k := range resp.Snapshot {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		e := resp.Snapshot[k]
		nv.Entries = append(nv.Entries, entryView{Key: k, Value: string(e.Value), Seq: e.Seq, Deleted: e.Deleted})
	}
	return nv
}

type silentZKLogger struct{}

func (silentZKLogger) Printf(string, ...any) {}

func serveDashboard(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(dashboardHTML)
}
