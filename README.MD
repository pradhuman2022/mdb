# mdb

A minimal in-memory key-value database, built from scratch to learn replication
protocols hands-on: leader-follower, semi-sync, automatic failover via
ZooKeeper election with epoch fencing.

## Prerequisites

- Go 1.23+
- Docker (for ZooKeeper)

## Quickstart

Run these from the repo root, in order.

### 1. Start the cluster

```bash
scripts/start-cluster.sh 3
```

Starts ZooKeeper (via Docker, if not already running), builds `mdbd`/`mdbctl`/
`mdmonitor`, starts 3 candidate nodes, and starts the live dashboard at
[http://localhost:8090](http://localhost:8090). Always starts from a clean
slate (wipes previous WAL files and ZooKeeper state under `/mdb`), so re-runs
are reproducible.

Pass a different number to start more or fewer nodes, e.g. `scripts/start-cluster.sh 5`.

### 2. Check cluster status

```bash
scripts/status.sh
```

Shows the current leader and its epoch, registered followers, and whether
each candidate process is actually alive.

### 3. Use the client

```bash
run/mdbctl -zk localhost:2181 set x hello   # writes always auto-route to the leader
run/mdbctl -zk localhost:2181 get x         # reads round-robin across followers
run/mdbctl -zk localhost:2181 del x
```

No need to know which node is leader — `mdbctl` discovers it via ZooKeeper.

### 4. Run a demo scenario

```bash
scripts/demo-failover.sh     # kill the leader, watch automatic re-election, confirm no data loss
scripts/demo-add-node.sh     # add a live node, watch it catch up via replication
```

Add `PAUSE=1` before either command to step through interactively (waits for
Enter between steps):

```bash
PAUSE=1 scripts/demo-failover.sh
```

### 5. Stop the cluster

```bash
scripts/stop-cluster.sh
```

Stops all candidate nodes and the dashboard. Leaves the ZooKeeper container
running (it's reusable infra) — pass `--with-zk` to also stop and remove it:

```bash
scripts/stop-cluster.sh --with-zk
```

## Manual setup

If you'd rather not use the scripts, see `configs/candidate1.yaml` for the
config shape (every node uses the same shape — only `addr`/`wal` differ) and
run `mdbd -config path/to/config.yaml` directly. `go test ./... -race` runs
the unit test suite (no ZooKeeper required for that).
