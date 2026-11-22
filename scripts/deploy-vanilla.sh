#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REMOTE_HOST="${HALLWAY_DEPLOY_HOST:-vanilla}"
REMOTE_DIR="${HALLWAY_REMOTE_DIR:-/home/sam/services/hallway}"
REMOTE_NODE="${HALLWAY_REMOTE_NODE:-/home/sam/.nvm/versions/node/v24.14.0/bin/node}"
RELAY_PORT="${HALLWAY_PORT:-8844}"

echo "Building @hallway/protocol and @hallway/relay..."
cd "$ROOT_DIR"
pnpm --filter @hallway/protocol --filter @hallway/relay build

STAGE_DIR="$(mktemp -d)"
trap 'rm -rf "$STAGE_DIR"' EXIT

mkdir -p "$STAGE_DIR/node_modules/@hallway/protocol" "$STAGE_DIR/relay"
cp -R "$ROOT_DIR/packages/protocol/dist" "$STAGE_DIR/node_modules/@hallway/protocol/dist"
cp "$ROOT_DIR/packages/protocol/package.json" "$STAGE_DIR/node_modules/@hallway/protocol/package.json"
cp -R "$ROOT_DIR/packages/relay/dist" "$STAGE_DIR/relay/dist"
cp "$ROOT_DIR/packages/relay/package.json" "$STAGE_DIR/relay/package.json"

# Copy resolved zod runtime dependency (only external runtime dep of relay+protocol)
ZOD_DIR="$(node -e "console.log(require.resolve('zod/package.json', { paths: ['$ROOT_DIR/packages/relay'] }))" | xargs dirname)"
cp -R "$ZOD_DIR" "$STAGE_DIR/node_modules/zod"

echo "Syncing bundle to ${REMOTE_HOST}:${REMOTE_DIR}..."
ssh "$REMOTE_HOST" "mkdir -p '$REMOTE_DIR' /home/sam/.local/share/hallway /home/sam/.config/systemd/user"
rsync -az --delete "$STAGE_DIR/" "${REMOTE_HOST}:${REMOTE_DIR}/"

echo "Installing systemd --user service and starting hallway-relay..."
ssh "$REMOTE_HOST" bash -s <<EOF
set -euo pipefail
cat > /home/sam/.config/systemd/user/hallway-relay.service <<'UNIT'
[Unit]
Description=Hallway Cross-Person Coding Agent Relay
After=network-online.target tailscaled.service

[Service]
Type=simple
WorkingDirectory=${REMOTE_DIR}
Environment=HALLWAY_HOST=127.0.0.1
Environment=HALLWAY_PORT=${RELAY_PORT}
Environment=HALLWAY_DB=/home/sam/.local/share/hallway/relay.db
ExecStart=${REMOTE_NODE} --no-warnings ${REMOTE_DIR}/relay/dist/cli.js
Restart=on-failure
RestartSec=2

[Install]
WantedBy=default.target
UNIT

systemctl --user daemon-reload
systemctl --user enable --now hallway-relay.service
systemctl --user restart hallway-relay.service
sleep 1
systemctl --user is-active hallway-relay.service
curl -fsS http://127.0.0.1:${RELAY_PORT}/healthz
echo ""
EOF

echo "Exposing relay over Tailscale Serve on HTTPS port ${RELAY_PORT}..."
ssh "$REMOTE_HOST" "tailscale serve --bg --https=${RELAY_PORT} http://127.0.0.1:${RELAY_PORT} && tailscale serve status"
