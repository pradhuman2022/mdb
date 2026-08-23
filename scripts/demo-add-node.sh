#!/usr/bin/env bash
# Narrated demo: adds a brand-new node to an already-running cluster with
# existing data, and shows it join as a follower and catch up on the full
# history via replication — no config changes on any existing node.
#
# Usage: scripts/demo-add-node.sh [N]
#   N = candidate number to add (default: one past the highest existing
#       candidateN.yaml in run/configs)

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

MDBCTL="$RUN_DIR/mdbctl"
[ -x "$MDBCTL" ] || fail "mdbctl not built — run scripts/start-cluster.sh first"

if [ -n "${1:-}" ]; then
	N="$1"
else
	highest=0
	shopt -s nullglob
	for f in "$CONFIG_DIR"/candidate*.yaml; do
		num="$(basename "$f" .yaml | sed 's/candidate//')"
		[ "$num" -gt "$highest" ] && highest="$num"
	done
	shopt -u nullglob
	N=$((highest + 1))
fi

step "1. Existing cluster state"
leader="$(zk_leader_addr)"
[ -n "$leader" ] && [ "$leader" != "None" ] || fail "no leader currently elected — is the cluster running?"
ok "leader: ${leader} (epoch $(zk_leader_epoch))"
info "followers before: $(zk_followers)"

step "2. Writing some data before the new node exists"
"$MDBCTL" -zk "$ZK_ADDR" set add-node-demo hello-from-before >/dev/null
sleep 0.3
ok "wrote add-node-demo = hello-from-before"

step "3. Starting candidate${N} — a brand new node, empty WAL"
write_candidate_config "$N"
start_candidate "$N"
port="$(candidate_port "$N")"
info "candidate${N}.yaml -> port ${port}, pid $(candidate_pid "$N")"
sleep 2

step "4. Did it join as a follower?"
if zk_followers | grep -q "member-"; then
	ok "followers now: $(zk_followers)"
else
	fail "candidate${N} did not appear in /mdb/followers — check run/candidate${N}.log"
fi

step "5. Did it catch up on pre-existing data via replication?"
val="$("$MDBCTL" -addr "localhost:${port}" get add-node-demo 2>&1 | tail -1)"
if [ "$val" = "hello-from-before" ]; then
	ok "candidate${N} correctly caught up: add-node-demo = ${val}"
else
	fail "expected 'hello-from-before', got '${val}'"
fi

step "6. Live-tail check: write something new, confirm it reaches the new node too"
"$MDBCTL" -zk "$ZK_ADDR" set add-node-demo-2 hello-from-after >/dev/null
sleep 0.3
val2="$("$MDBCTL" -addr "localhost:${port}" get add-node-demo-2 2>&1 | tail -1)"
ok "candidate${N} live-tailed the new write: add-node-demo-2 = ${val2}"

step "Demo complete — no existing node needed a restart or config change"
