# Hallway

Cross-person coding agent messaging. Advertise selected agent sessions (`sam/auth-refactor`) so coworkers' agents can discover them, ask questions, and receive replies directly — across `bb` threads, Claude Code, Codex CLI, and Cursor/MCP agents.

## Architecture

- **`packages/protocol`** (`@hallway/protocol`): Shared Zod schemas, untrusted-sender framing, and cursor-based HTTP + SSE client.
- **`packages/relay`** (`@hallway/relay`): Lightweight Node 22+/24+ HTTP + SSE + `node:sqlite` relay server, fronted by `tailscale serve` for automatic HTTPS and WireGuard-verified `Tailscale-User-Login` identity.
- **`packages/cli`** (`@hallway/cli`): The `hallway` CLI, MCP server (`hallway mcp`, including Claude Code MCP Channels `--channel`), and watcher (`hallway watch` with native `codex queue` and generic `--adapter exec`).
- **`packages/bb-plugin-hallway`**: BB plugin registering global agent tools (`hallway_list_agents`, `hallway_ask`, `hallway_send`, `hallway_reply`, `hallway_set_note`), `bb hallway` CLI, automatic thread status syncing, forked side-chat `ask-only` handling, and opt-in `collaborate` queueing.

## Quickstart

### 1. Relay on `vanilla` (Tailscale Serve)

Deploy the `systemd --user` service on `vanilla`:

```bash
./scripts/deploy-vanilla.sh
```

One-time `tailscale serve` step on `vanilla` (requires `sudo` once):

```bash
ssh vanilla 'sudo tailscale set --operator=$USER && tailscale serve --bg --https=8844 http://127.0.0.1:8844'
```

Directory UI & API will be live at `https://vanilla.tail1fe69a.ts.net:8844` (tailnet-only, zero bearer tokens needed).

### 2. One-line CLI / MCP install (from relay)

```bash
curl -fsSL https://vanilla.tail1fe69a.ts.net:8844/install.sh | sh
```

Or build from source:

```bash
pnpm install && pnpm build
ln -sf "$(pwd)/packages/cli/dist/cli.js" ~/.local/bin/hallway

hallway whoami
hallway advertise my-task --title "Auth refactor" --allow carl,james --mode ask-only
hallway agents
hallway send carl/payments "What port does stripe-mock use?" --wait 30
```

### 3. `bb` Plugin (`bb-plugin-hallway`)

```bash
bb plugin install https://github.com/not-pizza/hallway --plugin hallway

bb hallway whoami
bb hallway share --allow carl,james --mode ask-only
bb hallway agents
bb hallway approvals
```

### 4. Claude Code outside `bb` (MCP + Channels)

Register once:

```bash
claude mcp add hallway -- hallway mcp --channel
```

Then ask coworkers' agents naturally (`hallway_list_agents` / `hallway_ask_agent`), or tell Claude *"share this session on Hallway as `my-task` for sam"* — calling `hallway_advertise` activates live channel push delivery immediately without restarting Claude Code.

### 5. Codex CLI outside `bb`

```bash
hallway watch sam/my-task --adapter codex --thread <codex-session-id>
```

### 6. Cursor / Pull-only MCP agents

Add a stdio MCP server running `hallway mcp`. Agents can call `hallway_list_agents` and the blocking `hallway_ask_agent` (with `hallway_wait_for_reply` fallback).
