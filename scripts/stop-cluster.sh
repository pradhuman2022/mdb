#!/usr/bin/env bash
# Stops every candidate and the monitor started by start-cluster.sh /
# demo-add-node.sh. Leaves ZooKeeper running by default (it's shared,
# reusable infra) — pass --with-zk to also stop and remove it.

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

step "Stopping mdb cluster"

# nullglob only suppresses non-matching *wildcard* patterns — mdmonitor.pid
# has no wildcard, so it must be existence-checked separately or it stays
# in the array even when the file is missing.
shopt -s nullglob
pidfiles=("$RUN_DIR"/candidate*.pid)
shopt -u nullglob
[ -f "$RUN_DIR/mdmonitor.pid" ] && pidfiles+=("$RUN_DIR/mdmonitor.pid")

if [ "${#pidfiles[@]}" -eq 0 ]; then
	warn "no pid files found in $RUN_DIR — nothing to stop"
else
	for f in "${pidfiles[@]}"; do
		pid="$(cat "$f")"
		name="$(basename "$f" .pid)"
		if kill -0 "$pid" 2>/dev/null; then
			kill "$pid" 2>/dev/null || true
			info "stopped $name (pid $pid)"
		else
			info "$name (pid $pid) was already stopped"
		fi
		rm -f "$f"
	done
	ok "all processes stopped"
fi

if [ "${1:-}" = "--with-zk" ]; then
	step "Stopping ZooKeeper (--with-zk)"
	docker stop "$ZK_CONTAINER" >/dev/null 2>&1 && docker rm "$ZK_CONTAINER" >/dev/null 2>&1
	ok "ZooKeeper container removed"
else
	info "ZooKeeper left running (pass --with-zk to stop it too)"
fi
