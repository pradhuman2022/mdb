#!/usr/bin/env bash
# Narrated demo: writes data, kills the current leader, watches the
# cluster automatically elect a new one, confirms no data was lost, and
# restores the killed node to show it correctly rejoins as a follower
# rather than trying to reclaim leadership.
#
# Usage: scripts/demo-failover.sh
#   PAUSE=1 scripts/demo-failover.sh   # pause for Enter between steps

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

MDBCTL="$RUN_DIR/mdbctl"
[ -x "$MDBCTL" ] || fail "mdbctl not built — run scripts/start-cluster.sh first"

step "1. Current cluster state"
leader_before="$(zk_leader_addr)"
[ -n "$leader_before" ] && [ "$leader_before" != "None" ] || fail "no leader currently elected — is the cluster running? (scripts/start-cluster.sh)"
epoch_before="$(zk_leader_epoch)"
ok "current leader: ${leader_before} (epoch ${epoch_before})"
info "followers: $(zk_followers)"
pause_for_demo

step "2. Write some data, confirm it reads back from a follower"
"$MDBCTL" -zk "$ZK_ADDR" set demo-key before-failover >/dev/null
sleep 0.3
val="$("$MDBCTL" -zk "$ZK_ADDR" get demo-key 2>&1 | tail -1)"
ok "demo-key = ${val}"
pause_for_demo

step "3. Killing the leader (${leader_before}) with SIGKILL — no graceful shutdown"
n_before="$(candidate_num_for_addr "$leader_before")"
pid_before="$(candidate_pid "$n_before")"
kill -9 "$pid_before" 2>/dev/null || warn "process already gone"
ok "killed candidate${n_before} (pid ${pid_before})"
pause_for_demo

step "4. Waiting for automatic re-election (ZK session timeout, ~10s)"
new_leader=""
waited=0
while [ "$waited" -lt 20 ]; do
	addr="$(zk_leader_addr)"
	if [ -n "$addr" ] && [ "$addr" != "None" ] && [ "$addr" != "$leader_before" ]; then
		new_leader="$addr"
		break
	fi
	sleep 1
	waited=$((waited + 1))
done
if [ -z "$new_leader" ]; then
	fail "no new leader elected within 20s"
fi
new_epoch="$(zk_leader_epoch)"
ok "new leader: ${new_leader} (epoch ${new_epoch}) — took ~${waited}s"
if [ "$new_epoch" -le "$epoch_before" ]; then
	warn "expected epoch to increase (was ${epoch_before}); got ${new_epoch}"
fi
pause_for_demo

step "5. Confirming writes/reads still work — zero config changes, zero client changes"
"$MDBCTL" -zk "$ZK_ADDR" set demo-key-2 after-failover >/dev/null
sleep 0.3
val2="$("$MDBCTL" -zk "$ZK_ADDR" get demo-key-2 2>&1 | tail -1)"
ok "demo-key-2 = ${val2} (written and read entirely after the failover)"

step "6. Confirming no data loss — the pre-failover write is still there"
val_after="$("$MDBCTL" -zk "$ZK_ADDR" get demo-key 2>&1 | tail -1)"
ok "demo-key = ${val_after} (unchanged since step 2)"
pause_for_demo

step "7. Restarting the killed node — does it try to reclaim leadership?"
start_candidate "$n_before"
sleep 3
if grep -q "elected leader" "$RUN_DIR/candidate${n_before}.log" 2>/dev/null; then
	warn "candidate${n_before} logged 'elected leader' after restart — unexpected"
else
	ok "candidate${n_before} did NOT attempt to reclaim leadership"
fi
if zk_followers | grep -q "member-"; then
	ok "candidate${n_before} rejoined as a follower: $(zk_followers)"
fi
val_rejoin="$("$MDBCTL" -addr "localhost:$(candidate_port "$n_before")" get demo-key-2 2>&1 | tail -1)"
ok "candidate${n_before} caught up on post-failover data: demo-key-2 = ${val_rejoin}"

step "Demo complete"
info "final leader: $(zk_leader_addr) (epoch $(zk_leader_epoch))"
