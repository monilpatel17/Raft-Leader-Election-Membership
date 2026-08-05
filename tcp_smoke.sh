#!/usr/bin/env bash
# Runs a real 3-node cluster over TCP, kills the leader, and verifies that the
# survivors elect a new one in a higher term. This is the end-to-end proof that
# the same Node code tested in-process also works over a real network.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
RUN="${TMPDIR:-/tmp}/raftd-smoke.$$"
PEERS="0=127.0.0.1:19000,1=127.0.0.1:19001,2=127.0.0.1:19002"
PIDS=()

cleanup() {
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill "$pid" 2>/dev/null
  done
  wait 2>/dev/null
  rm -rf "$RUN"
}
trap cleanup EXIT

mkdir -p "$RUN"
go build -o "$RUN/raftd" "$ROOT/cmd/raftd" || exit 1

for id in 0 1 2; do
  "$RUN/raftd" -id "$id" -peers "$PEERS" -data "$RUN/data$id" \
    -status "127.0.0.1:1810$id" -v >"$RUN/node$id.log" 2>&1 &
  PIDS[$id]=$!
done

status() { curl -s --max-time 2 "http://127.0.0.1:1810$1/status"; }
role()   { status "$1" | python3 -c 'import sys,json; print(json.load(sys.stdin)["role"])' 2>/dev/null; }
term()   { status "$1" | python3 -c 'import sys,json; print(json.load(sys.stdin)["term"])' 2>/dev/null; }

find_leader() {
  for _ in $(seq 1 50); do
    for id in 0 1 2; do
      [ "${DEAD:-x}" = "$id" ] && continue
      if [ "$(role "$id")" = "Leader" ]; then echo "$id"; return 0; fi
    done
    sleep 0.1
  done
  return 1
}

echo "== starting 3-node cluster over TCP =="
sleep 1

LEADER=$(find_leader) || { echo "FAIL: no leader elected"; exit 1; }
TERM1=$(term "$LEADER")
echo "PASS: node $LEADER is leader in term $TERM1"

for id in 0 1 2; do
  echo "  node $id: role=$(role "$id") term=$(term "$id")"
done

echo "== killing leader $LEADER =="
kill "${PIDS[$LEADER]}" 2>/dev/null
PIDS[$LEADER]=""
DEAD=$LEADER

NEW=$(find_leader) || { echo "FAIL: no failover after killing the leader"; exit 1; }
TERM2=$(term "$NEW")
echo "PASS: node $NEW took over in term $TERM2"

if [ "$TERM2" -le "$TERM1" ]; then
  echo "FAIL: term did not advance ($TERM1 -> $TERM2)"
  exit 1
fi
echo "PASS: term advanced $TERM1 -> $TERM2"

echo "== restarting node $LEADER from its persisted state =="
"$RUN/raftd" -id "$LEADER" -peers "$PEERS" -data "$RUN/data$LEADER" \
  -status "127.0.0.1:1810$LEADER" -v >>"$RUN/node$LEADER.log" 2>&1 &
PIDS[$LEADER]=$!
DEAD=x
sleep 1

RESTARTED_ROLE=$(role "$LEADER")
RESTARTED_TERM=$(term "$LEADER")
echo "  restarted node $LEADER: role=$RESTARTED_ROLE term=$RESTARTED_TERM"
if [ "$RESTARTED_ROLE" = "Leader" ]; then
  echo "FAIL: restarted node came back as leader instead of rejoining as follower"
  exit 1
fi
if [ "$RESTARTED_TERM" -lt "$TERM2" ]; then
  echo "FAIL: restarted node is behind the cluster term"
  exit 1
fi
echo "PASS: restarted node rejoined as $RESTARTED_ROLE in term $RESTARTED_TERM"

echo
echo "ALL TCP SMOKE CHECKS PASSED"
