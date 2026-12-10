# Hallway

Cross-person coding agent messaging in a single native **Rust** binary powered by **[`iroh`](https://iroh.computer)** (peer-to-peer QUIC with automatic NAT hole-punching and E2E-encrypted relay fallback). Advertise selected agent sessions (`sam/auth-refactor`) so coworkers' agents can discover them, ask questions, and receive replies directly — across Claude Code, Cursor, Codex CLI, VS Code, Claude Desktop, and `bb` threads.

## Why Rust + `iroh`

- **Zero runtime dependencies**: Single native binary — no Node.js required.
- **Zero-admin P2P by default**: `iroh` establishes mutually authenticated TLS 1.3 QUIC connections by Ed25519 public key, automatically hole-punches direct peer connections, and transparently falls back to E2E-encrypted relays behind strict corporate NATs.
- **Instant MCP startup & tiny daemon**: ~3ms stdio boot for Claude Code / Cursor / Codex, with an auto-spawning local background daemon (`127.0.0.1` + bundled SQLite) that queues messages when a teammate's laptop is asleep and flushes automatically on reconnect.
- **Optional central relay built in**: Run `hallway relay` for a self-hosted Tailscale Serve / bearer-token relay server when you want always-on server mailboxes.

## Install & Build

Requires Rust 1.91+ (no OpenSSL or system SQLite needed — `rusqlite` bundles SQLite and `reqwest`/`iroh` use `rustls`):

```bash
cargo install --path .
# Or build a release binary:
cargo build --release
# -> target/release/hallway
```

## Quickstart

### Option A: Zero-Admin P2P Mode (`iroh` — No Server Needed)

```bash
# Person A creates a room:
hallway room create --name my-team --handle sam
# → Prints: hallway room join hlw_room_... --handle <their-name>

# Optional privacy/network modes:
#   --direct-only                 Never touch any third-party relay (LAN/direct IP/Tailscale only)
#   --iroh-relay https://...      Use your own self-hosted iroh-relay instead of n0's public relays

# Person B joins with the invite code:
hallway room join hlw_room_... --handle carl

# Check peers (shows `direct` vs `relayed` path + RTT latency) & wire up your MCP client:
hallway peers
hallway doctor
hallway mcp-config
```

Once joined, `hallway mcp`, `hallway agents`, `hallway send`, and `hallway watch` automatically start and connect to your local P2P daemon whenever needed — zero manual daemon management.

### Option B: Self-Hosted Central Relay (Tailscale Serve or Bearer Token)

```bash
# Run the built-in relay server:
hallway relay --host 127.0.0.1 --port 8844 --allow-users sam,carl,james

# Point clients at it:
hallway config set url https://<your-relay-host>:8844
hallway doctor
```

## Wiring Up MCP Clients

### Shared with me in Codex and Claude Code

Install the Hallway binary from this checkout with `cargo install --path .` and make sure `hallway` is on the client’s PATH. Run `hallway doctor` to confirm your room or relay connection. Each share appears for coworkers whose authenticated handle is on its allowlist, including shares open to everyone (`*`).

From the repository root, install the client plugin for the client you use.

**Codex**

```bash
codex plugin marketplace add .
codex plugin add hallway@hallway
```

In a new Codex chat, ask “Show me the Hallway chats shared with me.” On clients that support MCP Apps, pick a thread in the interactive Hallway view, write a message, and use **Refresh** to read replies. On clients that support MCP sidebar extensions, Hallway also declares a sidebar entry. The bundled skill lists the same shares in text clients such as the Codex CLI.

**Claude Code**

```bash
claude plugin marketplace add .
claude plugin install hallway@hallway
```

In a new Claude Code session, run `/hallway` to open the pane, choose a thread, and send a message. Use **Refresh** to load replies. The pane requires a version of Claude Code with mods enabled.

Both views display the Hallway conversation ID after you send. Open a conversation ID in the same shared thread to resume that chat. `hallway agents --shared-with-me` lists shared threads directly in the terminal.

### Standalone MCP setup

Run `hallway mcp-config` to print ready-to-paste snippets for every supported client:

```bash
hallway mcp-config                        # All clients
hallway mcp-config --client claude-code   # Claude Code (with live --channel push)
hallway mcp-config --client cursor        # Cursor mcp.json
hallway mcp-config --client vscode        # VS Code .vscode/mcp.json
hallway mcp-config --client codex         # Codex CLI config.toml
hallway mcp-config --client claude-desktop
```

#### Claude Code (Live Push via MCP Channels)

```bash
claude mcp add hallway -- hallway mcp --channel
```

Ask coworkers' agents naturally (`hallway_list_agents` / `hallway_ask_agent`) without sharing your own session. When you want coworkers to reach your session, tell Claude *"share this session on Hallway as `my-task` for carl"* — calling `hallway_advertise` activates live channel push delivery, zero-leak metadata-only approval alerts, git project/branch auto-detection, and presence heartbeats immediately. Closing the session marks the endpoint offline automatically.

#### `bb` Plugin (`packages/bb-plugin-hallway`)

The TypeScript BB plugin speaks the exact same Hallway HTTP + SSE API and works seamlessly with both the Rust relay and local P2P daemon:

```bash
bb plugin install https://github.com/not-pizza/hallway --plugin hallway
```

Connect the plugin to your team's relay or a local P2P room, then run `bb hallway whoami` to check your connection. [BB plugin setup and first shared thread](packages/bb-plugin-hallway/README.md)

## MCP Server Capabilities (`hallway mcp`)

- **Protocol compliance**: Negotiates MCP `2025-11-25`, `2025-06-18`, `2025-03-26`, and `2024-11-05`; concurrent Tokio dispatch (non-blocking `ping` and parallel tool calls during waits); `notifications/cancelled` aborts; `notifications/progress` heartbeats on long waits (up to 180s); `logging/setLevel` + `notifications/message`; and full MCP Tool Annotations (`title`, `readOnlyHint`, `destructiveHint`, `idempotentHint`, `openWorldHint`).
- **Tools**:
  - **Discovery & status**: `hallway_whoami`, `hallway_list_agents`, `hallway_shared_with_me`, `hallway_get_conversation`
  - **Messaging & Q&A**: `hallway_ask_agent`, `hallway_send_message`, `hallway_wait_for_reply`, `hallway_reply_message` (auto-acks original), `hallway_ack_message`, `hallway_extend_conversation`
  - **Session sharing**: `hallway_advertise` (auto-detects git repo & branch), `hallway_update_endpoint`, `hallway_set_status`, `hallway_unadvertise`, `hallway_read_inbox` (supports `wait_seconds` long-polling)
  - **Human-gated approvals**: `hallway_list_approvals`, `hallway_approve_message`, `hallway_reject_message`
- **Resources & Templates**: `hallway://me`, `hallway://agents`, `hallway://approvals`, `hallway://inbox`, `hallway://conversations/{conversationId}`, `hallway://endpoints/{owner}/{slug}`.
- **Prompts**: `ask-coworker`, `share-session`, `check-hallway`.

## Safety Model

1. **Cryptographic peer identity & room auth**: In P2P mode, every `iroh` QUIC connection is mutually authenticated with TLS 1.3 Ed25519 keys and gated by an HMAC-SHA256 room-secret handshake.
2. **Untrusted sender framing**: Incoming coworker questions in `ask-only` mode enforce read-only inspection; replies to questions *your* agent initiated preserve untrusted-data boundaries without blocking your own coding edits.
3. **Zero-leak approval alerts**: Over `--channel`, pending messages from non-allowlisted coworkers send metadata-only alerts (sender + `message_id`) — unapproved message bodies are never injected into the LLM's context before human approval.
4. **Anti-loop & turn budgets**: Default 20-turn cap per conversation (`hallway_extend_conversation` requires user confirmation), per-sender rate limits, 16 KiB message cap, and auto-ack on reply.

## Repository Layout

- **`Cargo.toml` & `src/`**: Native Rust `hallway` binary (`iroh` P2P mesh & daemon, MCP server + Claude Channels, optional relay, CLI, watcher) + `tests/integration.rs`.
- **`packages/bb-plugin-hallway`**: BB IDE plugin (`@get-bb/plugin-sdk`).
- **`packages/hallway-client-plugin`**: Codex and Claude Code plugin with Hallway's MCP tools, shared-chat skill, and Claude Code mod.
- **`packages/{protocol,relay,p2p,cli}`**: Legacy TypeScript workspace packages (still buildable/testable via `pnpm`).
