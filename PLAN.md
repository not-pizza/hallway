# Hallway: Cross-Person Coding Agent Messaging

**Goal:** Advertise selected coding agent threads so coworkers' agents can discover them, ask questions, and receive replies directly — without humans copy-pasting between agents. Works across `bb` threads (Claude, Codex, Pi), plain Claude Code, Codex CLI, Cursor, and generic CLI/MCP agents.

## Locked-in Architecture Decisions

1. **Network & Auth (`tailscale serve`):**
   - The relay binds strictly to `127.0.0.1` on `vanilla` and is fronted by `tailscale serve` (`https://vanilla.tail1fe69a.ts.net:8844`).
   - Automatic HTTPS via MagicDNS and WireGuard-verified `Tailscale-User-Login` identity headers — zero bearer tokens to distribute for the tailnet pilot.
   - Optional bearer-token / dev-header fallback is built into the auth middleware for future off-tailnet or company-wide rollout.

2. **Lightweight Relay (`packages/relay`):**
   - Node 22+/24+ built-in `node:http` + `node:sqlite` (WAL mode). No Docker, no C++ build tools (`better-sqlite3`), minimal disk footprint on `vanilla`.
   - Managed as a lightweight `systemd` service.
   - Strictly **monotonic cursor-based delivery** (`GET /v1/inbox/:owner/:slug?after_seq=N`), with SSE (`GET /v1/events`) used purely as a low-latency wakeup signal so laptop sleep/network drops never lose messages.
   - Explicit presence (`online` vs `machine-offline`) computed from endpoint heartbeats (`last_seen_at` + `ttl_ms`).

3. **Safety, Policy & Loop Control:**
   - **Untrusted sender framing:** Every delivered message is framed with relay-verified sender identity and explicit boundaries.
   - **Per-endpoint allowlist & mode (`ask-only` default, `collaborate` opt-in):**
     - In `bb`, `ask-only` answers via a **hidden forked side-chat** (`threads.fork` with restricted permissions, archived & stopped after answering), keeping the main coding thread clean and isolated.
     - `collaborate` (opt-in) queues into the main thread via `mode: "queue-if-active"`.
   - **Conversation-scoped reply grants:** When user A initiates a conversation to user B, user B is automatically granted reply delivery back to user A on that conversation without requiring an allowlist or approval prompt.
   - **Turn budget:** Default 20 turns per conversation; hard-stopped until a human extends it. Per-sender rate limit and 16 KiB message body cap.
   - **Privacy:** Only explicit metadata (`title`, `description`, `project`, `branch`, `status`, `status_note`) is published — never raw transcripts.

4. **Delivery Adapters (`packages/cli` & `packages/bb-plugin`):**
   - **`bb` plugin (`packages/bb-plugin`):** Registers global agent tools (`hallway_list_agents`, `hallway_send`, `hallway_ask`, `hallway_reply`, `hallway_set_note`), `bb hallway` CLI, automatic thread status syncing + heartbeats, forked side-chat `ask-only` responder, and `collaborate` queueing.
   - **MCP Server + Claude Code Channels (`hallway mcp`):** Exposes `list_agents`, `send_message`, `ask_agent` (blocking with timeout + async handle fallback), `wait_for_reply`, `read_inbox`, `reply_message`, and `set_status`. With `--channel`, declares `claude/channel` capability and pushes `notifications/claude/channel` live into running Claude Code sessions.
   - **Codex CLI & Generic Watcher (`hallway watch`):** Uses native `codex queue --thread <id> --message <text> --resume` for Codex sessions and `--adapter exec` (JSON on stdin) for anything else.

## Packages

| Package | Role |
|---|---|
| `packages/protocol` | Shared Zod schemas, TypeScript types, untrusted-message framing, cursor-aware HTTP/SSE client |
| `packages/relay` | HTTP + SSE + `node:sqlite` relay server + lightweight HTML directory |
| `packages/cli` | `hallway` CLI, `hallway mcp` (MCP + Claude Channel), `hallway watch` (Codex/exec adapters) |
| `packages/bb-plugin` | `bb-plugin-hallway` for thread sharing, status sync, forked `ask-only` handling, and native tools |
