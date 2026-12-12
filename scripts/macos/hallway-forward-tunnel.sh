#!/bin/bash
# Reverse tunnel <target>:127.0.0.1:58021 -> this Mac's Hallway daemon
# (127.0.0.1:58021), run by launchd (com.sam.hallway-forward). The BB Hallway
# plugin on the remote box reaches the daemon through this port, so when the
# tunnel is down, coworkers' messages queue unseen.
#
# Auth is whatever non-interactive ssh auth the Mac already has to the target
# (BatchMode: it can never prompt). The daemon token is not involved: this
# script only moves TCP.
#
# Recovery:
#   - ServerAlive* ends a wedged session (sleep/wake, network change, target
#     reboot) within ~45s; launchd KeepAlive then relaunches this script.
#   - Pre-flight "poke": if the previous session died without the target
#     noticing, its listener still holds the port and the new -R bind fails.
#     Connecting to that listener makes the target write to the dead session,
#     which resets it and frees the port. The poke is hard-capped so it can
#     never block the tunnel (macOS has no timeout(1)).
#   - Backoff: a session that ends in under 20s (it never got established) counts as a failure and the
#     script sleeps 2,4,8,16,32,60s (capped) before exiting; a session that
#     lasted longer resets the count, so the first retry after a real drop is
#     immediate.
#
# Logs:  ~/Library/Logs/hallway-forward.err.log
# Stop:  launchctl bootout gui/$(id -u)/com.sam.hallway-forward

TARGET="${HALLWAY_FORWARD_TARGET:-sam@vanilla}"
REMOTE_PORT="${HALLWAY_FORWARD_REMOTE_PORT:-58021}"
LOCAL_PORT="${HALLWAY_FORWARD_LOCAL_PORT:-58021}"
STATE_DIR="${HOME}/.local/state/hallway"
FAIL_FILE="${STATE_DIR}/forward-${REMOTE_PORT}.failures"

SSH_OPTS=(
  -F /dev/null
  -o BatchMode=yes
  -o StrictHostKeyChecking=yes
  -o ConnectTimeout=10
  -o ServerAliveInterval=15
  -o ServerAliveCountMax=3
)

log() { echo "$(date '+%Y-%m-%d %H:%M:%S') $*" >&2; }

child=""
trap '[ -n "$child" ] && kill "$child" 2>/dev/null; exit 0' TERM INT HUP

mkdir -p "$STATE_DIR"

/usr/bin/ssh "${SSH_OPTS[@]}" "$TARGET" \
  "curl -s -o /dev/null -m 3 http://127.0.0.1:${REMOTE_PORT}/; true" &
child=$!
for _ in $(seq 1 20); do
  kill -0 "$child" 2>/dev/null || break
  sleep 1
done
if kill -0 "$child" 2>/dev/null; then
  log "pre-flight poke timed out after 20s; opening tunnel anyway"
  kill -9 "$child" 2>/dev/null
fi
wait "$child" 2>/dev/null

started=$(date +%s)
log "opening forward ${TARGET}:${REMOTE_PORT} -> 127.0.0.1:${LOCAL_PORT}"
/usr/bin/ssh "${SSH_OPTS[@]}" -NT \
  -o ExitOnForwardFailure=yes \
  -R "127.0.0.1:${REMOTE_PORT}:127.0.0.1:${LOCAL_PORT}" \
  "$TARGET" &
child=$!
wait "$child"
rc=$?
child=""
elapsed=$(( $(date +%s) - started ))

if [ "$elapsed" -ge 20 ]; then
  rm -f "$FAIL_FILE"
  log "forward ended after ${elapsed}s (ssh exit ${rc}); restarting"
  exit "$rc"
fi

failures=$(( $(cat "$FAIL_FILE" 2>/dev/null || echo 0) + 1 ))
echo "$failures" > "$FAIL_FILE"
delay=60
[ "$failures" -le 5 ] && delay=$(( 1 << failures ))
log "forward failed after ${elapsed}s (ssh exit ${rc}), attempt ${failures}; retrying in ${delay}s"
sleep "$delay" &
child=$!
wait "$child"
exit "$rc"
