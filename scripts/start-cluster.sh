#!/usr/bin/env bash
# Spins up the full mdb stack from a clean slate: ZooKeeper, N candidate
# nodes, and the live monitor dashboard.
#
# Usage: scripts/start-cluster.sh [N]
#   N = number of candidate nodes to start (default 3)
#
# Always starts from a clean slate (wipes previous WAL files and ZK state
# under /mdb) so the cluster's behavior is reproducible for a demo — this
# is a demo/dev convenience, not something you'd want against real data.

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

NUM="${1:-$NUM_CANDIDATES_DEFAULT}"

step "Starting mdb cluster (${NUM} candidates)"

mkdir -p "$RUN_DIR" "$CONFIG_DIR"

ensure_zk_running

step "Clearing previous state for a clean, reproducible run"
docker exec "$ZK_CONTAINER" zkCli.sh deleteall /mdb >/dev/null 2>&1 || true
rm -f "$RUN_DIR"/candidate*.wal "$RUN_DIR"/candidate*.log "$RUN_DIR"/candidate*.pid
ok "previous WAL files and ZooKeeper state cleared"

step "Building binaries"
build_binaries

step "Writing configs for ${NUM} candidates"
for n in $(seq 1 "$NUM"); do
	write_candidate_config "$n"
	info "candidate${n}.yaml -> port $(candidate_port "$n")"
done

step "Starting candidates"
for n in $(seq 1 "$NUM"); do
	start_candidate "$n"
	info "candidate${n} started (pid $(candidate_pid "$n"))"
done

step "Waiting for leader election"
if leader_addr="$(wait_for_leader 15)"; then
	ok "leader elected: ${leader_addr} (epoch $(zk_leader_epoch))"
else
	fail "no leader elected within timeout — check run/candidate*.log"
fi

step "Starting monitor dashboard"
start_monitor
sleep 1
ok "dashboard: http://localhost${MONITOR_ADDR}"

step "Cluster is up"
info "write:  $RUN_DIR/mdbctl -zk $ZK_ADDR set <key> <value>"
info "read:   $RUN_DIR/mdbctl -zk $ZK_ADDR get <key>"
info "status: scripts/status.sh"
info "stop:   scripts/stop-cluster.sh"
