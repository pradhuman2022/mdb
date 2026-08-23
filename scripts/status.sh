#!/usr/bin/env bash
# Quick snapshot of cluster health: current leader/epoch, registered
# followers, and whether each known candidate process is actually alive.

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

step "Cluster status"

leader_addr="$(zk_leader_addr)"
if [ -n "$leader_addr" ] && [ "$leader_addr" != "None" ]; then
	ok "leader: ${leader_addr} (epoch $(zk_leader_epoch))"
else
	warn "no leader currently registered in ZooKeeper"
fi

info "followers: $(zk_followers)"

step "Candidate processes"
shopt -s nullglob
pidfiles=("$RUN_DIR"/candidate*.pid)
shopt -u nullglob
if [ "${#pidfiles[@]}" -eq 0 ]; then
	warn "no candidate pid files found — cluster not started via scripts/start-cluster.sh?"
fi
for f in "${pidfiles[@]}"; do
	n="$(basename "$f" .pid | sed 's/candidate//')"
	pid="$(cat "$f")"
	port="$(candidate_port "$n")"
	if kill -0 "$pid" 2>/dev/null; then
		ok "candidate${n} (:${port}, pid ${pid}) is running"
	else
		warn "candidate${n} (:${port}, pid ${pid}) is NOT running"
	fi
done
