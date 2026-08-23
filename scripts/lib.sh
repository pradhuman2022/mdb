#!/usr/bin/env bash
# Shared helpers for the demo scripts in this directory. Not meant to be
# run directly — sourced by start-cluster.sh, stop-cluster.sh, status.sh,
# and the demo-*.sh scripts.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUN_DIR="$REPO_ROOT/run"
CONFIG_DIR="$RUN_DIR/configs"

ZK_CONTAINER="mdb-zk"
ZK_ADDR="localhost:2181"
MONITOR_ADDR=":8090"
BASE_PORT=9000
NUM_CANDIDATES_DEFAULT=3

# --- output helpers -----------------------------------------------------

step() { printf '\n\033[1;36m==> %s\033[0m\n' "$1"; }
info() { printf '    %s\n' "$1"; }
ok()   { printf '    \033[1;32m✓ %s\033[0m\n' "$1"; }
warn() { printf '    \033[1;33m! %s\033[0m\n' "$1"; }
fail() { printf '    \033[1;31m✗ %s\033[0m\n' "$1"; exit 1; }

pause_for_demo() {
	if [ "${PAUSE:-0}" = "1" ]; then
		read -r -p "    (press Enter to continue) "
	fi
}

# --- zookeeper ------------------------------------------------------------

ZK_IMAGE="zookeeper:3.9"

# ensure_docker_daemon_running makes sure `docker` commands will actually
# work — having the docker CLI installed isn't enough if Docker Desktop
# itself isn't running (a real gap: earlier in this project we hit exactly
# this and had to fix it manually with `open -a Docker`).
ensure_docker_daemon_running() {
	if ! command -v docker >/dev/null 2>&1; then
		fail "docker is not installed — install Docker Desktop first: https://www.docker.com/products/docker-desktop"
	fi

	if docker info >/dev/null 2>&1; then
		ok "Docker daemon is running"
		return
	fi

	info "Docker daemon isn't running yet"
	case "$(uname -s)" in
	Darwin)
		info "attempting to launch Docker Desktop..."
		open -a Docker 2>/dev/null || fail "could not launch Docker Desktop — start it manually and re-run this script"
		;;
	*)
		fail "Docker daemon isn't running — start it manually (e.g. 'sudo systemctl start docker') and re-run this script"
		;;
	esac

	info "waiting for Docker daemon to become ready..."
	for _ in $(seq 1 60); do
		if docker info >/dev/null 2>&1; then
			ok "Docker daemon is up"
			return
		fi
		sleep 2
	done
	fail "Docker daemon did not become ready in time"
}

ensure_zk_running() {
	ensure_docker_daemon_running

	if docker ps --filter "name=${ZK_CONTAINER}" --format '{{.Status}}' | grep -q Up; then
		ok "ZooKeeper already running (container ${ZK_CONTAINER})"
		return
	fi
	if docker ps -a --filter "name=${ZK_CONTAINER}" --format '{{.Names}}' | grep -q "^${ZK_CONTAINER}\$"; then
		info "starting existing stopped container ${ZK_CONTAINER}..."
		docker start "${ZK_CONTAINER}" >/dev/null
	else
		if ! docker image inspect "${ZK_IMAGE}" >/dev/null 2>&1; then
			info "pulling ${ZK_IMAGE} (first run only)..."
			docker pull "${ZK_IMAGE}"
		fi
		info "creating new ZooKeeper container ${ZK_CONTAINER}..."
		docker run -d --name "${ZK_CONTAINER}" -p 2181:2181 "${ZK_IMAGE}" >/dev/null
	fi
	info "waiting for ZooKeeper to accept connections..."
	# Deliberately not using the classic `ruok`/`imok` four-letter-word
	# check here: ZooKeeper 3.6+ disables it by default (only `srvr` is
	# whitelisted out of the box), so `ruok` reliably fails even against a
	# perfectly healthy server. `zkCli.sh ls /` instead does a real client
	# handshake over the actual protocol, sidestepping that whitelist.
	for _ in $(seq 1 30); do
		if docker exec "${ZK_CONTAINER}" zkCli.sh -timeout 2000 ls / >/dev/null 2>&1; then
			ok "ZooKeeper is up"
			return
		fi
		sleep 1
	done
	fail "ZooKeeper did not become ready in time"
}

# zk_leader_json: prints the raw {"addr":...,"epoch":...} line, or nothing
# if no leader is currently registered.
zk_leader_json() {
	docker exec "${ZK_CONTAINER}" zkCli.sh get /mdb/leader 2>/dev/null | grep '^{' || true
}

zk_leader_addr() {
	zk_leader_json | python3 -c 'import json,sys; d=sys.stdin.read().strip(); print(json.loads(d)["addr"]) if d else None' 2>/dev/null || true
}

zk_leader_epoch() {
	zk_leader_json | python3 -c 'import json,sys; d=sys.stdin.read().strip(); print(json.loads(d)["epoch"]) if d else None' 2>/dev/null || true
}

zk_followers() {
	docker exec "${ZK_CONTAINER}" zkCli.sh ls /mdb/followers 2>/dev/null | grep '^\[' || true
}

wait_for_leader() {
	local timeout="${1:-15}" waited=0
	while [ "$waited" -lt "$timeout" ]; do
		local addr
		addr="$(zk_leader_addr)"
		if [ -n "$addr" ] && [ "$addr" != "None" ]; then
			echo "$addr"
			return 0
		fi
		sleep 1
		waited=$((waited + 1))
	done
	return 1
}

# --- cluster lifecycle ----------------------------------------------------

build_binaries() {
	info "building mdbd, mdbctl, mdmonitor..."
	( cd "$REPO_ROOT" && go build -o "$RUN_DIR/mdbd" ./cmd/mdbd )
	( cd "$REPO_ROOT" && go build -o "$RUN_DIR/mdbctl" ./cmd/mdbctl )
	( cd "$REPO_ROOT" && go build -o "$RUN_DIR/mdmonitor" ./cmd/mdmonitor )
	ok "binaries built in $RUN_DIR"
}

write_candidate_config() {
	local n="$1"
	local port=$((BASE_PORT + n))
	cat > "$CONFIG_DIR/candidate${n}.yaml" <<-EOF
	addr: ":${port}"
	wal: "${RUN_DIR}/candidate${n}.wal"
	zk_addr: "${ZK_ADDR}"
	EOF

	# SYNC_ACKS env var (optional): SYNC_ACKS=1 scripts/start-cluster.sh
	# turns on semi-sync on every candidate, since any of them could end up
	# leader. Unset/empty leaves it out entirely, so mdbd's own default
	# (0, async) applies.
	if [ -n "${SYNC_ACKS:-}" ]; then
		{
			echo "sync_acks: ${SYNC_ACKS}"
			echo "sync_timeout: \"${SYNC_TIMEOUT:-2s}\""
		} >> "$CONFIG_DIR/candidate${n}.yaml"
	fi
}

# start_candidate N: starts candidateN.yaml in the background, records its
# PID to run/candidateN.pid so stop-cluster.sh can find it later.
start_candidate() {
	local n="$1"
	"$RUN_DIR/mdbd" -config "$CONFIG_DIR/candidate${n}.yaml" > "$RUN_DIR/candidate${n}.log" 2>&1 &
	echo $! > "$RUN_DIR/candidate${n}.pid"
}

candidate_pid() {
	local n="$1"
	local f="$RUN_DIR/candidate${n}.pid"
	[ -f "$f" ] && cat "$f" || true
}

candidate_port() {
	local n="$1"
	echo $((BASE_PORT + n))
}

# candidate_num_for_addr ":9002" -> "2"
candidate_num_for_addr() {
	local addr="$1"
	local port="${addr#:}"
	echo $((10#$port - BASE_PORT))
}

start_monitor() {
	"$RUN_DIR/mdmonitor" -addr "$MONITOR_ADDR" -zk "$ZK_ADDR" > "$RUN_DIR/mdmonitor.log" 2>&1 &
	echo $! > "$RUN_DIR/mdmonitor.pid"
}
