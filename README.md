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

In a new Codex chat, ask “Show me the Hallway chats shared with me.” On clients that support MCP Apps, pick a thread in the interactive Hallway view to see its live timeline and send messages. On clients that support MCP sidebar extensions, Hallway also declares a sidebar entry. The bundled skill lists the same shares in text clients such as the Codex CLI.

**Claude Code**

```bash
claude plugin marketplace add .
claude plugin install hallway@hallway
```

In a new Claude Code session, run `/hallway` to open the pane, choose a thread, and follow its timeline or send a message. The pane requires a version of Claude Code with mods enabled.

Open conversations refresh automatically every two seconds in the browser, MCP App and Claude Code pane. You can switch chats without losing a draft during the session, or open a conversation ID to resume an earlier chat. Messages remain visible alongside any shared timeline. `hallway agents --shared-with-me` lists shared threads directly in the terminal.

BB also listens for incoming messages and checks periodically to recover after a disconnect. An ask waits for a reply addressed to its own message. For a later check in a text-only MCP client, pass the original `sentMessageId` as `reply_to` to `hallway_wait_for_reply` with `conversation_id` and `after_seq`. Omit `reply_to` to wait for the next incoming message in the conversation.

In a P2P room, **Queued** means the sender is awaiting delivery confirmation, **Delivered** means the remote daemon accepted the message, and **Acknowledged** means a receiving client acknowledged it. None of these states confirms a person read the text. Update both peers for acknowledgement and approval updates.

### Live BB thread timelines

An owner can turn on a timeline for an explicitly allowlisted collaborator's assigned child thread. Update the owner's BB Hallway plugin and both Hallway binaries first. For P2P rooms, use the recipient’s full public peer ID from the `Me` line of their `hallway daemon status`. For a central relay, use `relay` in place of the peer ID.

```bash
bb hallway route <shared-parent-thread-id> <coworker-handle> <child-thread-id> --timeline-peer <peer-id>
```

Select the share in BB, in the Hallway MCP App, or in Claude Code’s `/hallway` pane. In any browser on the recipient’s computer, run `hallway shared-chats` and open the local URL it prints. In a terminal, run `hallway thread-view <owner>/<slug> --watch`. Text-only MCP clients can call `hallway_thread_view` with the endpoint and optionally pass the last revision as `after`.

Each view reads the latest snapshot of the assigned child. It updates every few seconds and catches up automatically after a connection returns. It includes recent user and assistant text, the thread’s state, plan and task status, and tool names and states. It omits tool inputs and outputs, attachments, and private provider state. Older activity can remain outside the recent snapshot. The existing Hallway composer continues to send requests to the assigned child.

Run `bb hallway route <shared-parent-thread-id> <coworker-handle> --no-timeline` to revoke the view while keeping message routing.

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
  - **Messaging & Q&A**: `hallway_ask_agent`, `hallway_send_message`, `hallway_wait_for_reply`, `hallway_reply_message` (auto-acks original), `hallway_ack_message`
  - **Session sharing**: `hallway_advertise` (auto-detects git repo & branch), `hallway_update_endpoint`, `hallway_set_status`, `hallway_unadvertise`, `hallway_read_inbox` (supports `wait_seconds` long-polling)
  - **Human-gated approvals**: `hallway_list_approvals`, `hallway_approve_message`, `hallway_reject_message`
- **Resources & Templates**: `hallway://me`, `hallway://agents`, `hallway://approvals`, `hallway://inbox`, `hallway://conversations/{conversationId}`, `hallway://endpoints/{owner}/{slug}`.
- **Prompts**: `ask-coworker`, `share-session`, `check-hallway`.

## Safety Model

1. **Cryptographic peer identity & room auth**: In P2P mode, every `iroh` QUIC connection is mutually authenticated with TLS 1.3 Ed25519 keys and gated by an HMAC-SHA256 room-secret handshake.
2. **Untrusted sender framing**: Incoming coworker questions in `ask-only` mode enforce read-only inspection; replies to questions *your* agent initiated preserve untrusted-data boundaries without blocking your own coding edits.
3. **Zero-leak approval alerts**: Over `--channel`, pending messages from non-allowlisted coworkers send metadata-only alerts (sender + `message_id`) — unapproved message bodies are never injected into the LLM's context before human approval.
4. **Anti-loop limits**: Per-sender rate limits, 16 KiB message cap, and auto-ack on reply. Conversations have no turn limit.

## Testing message delivery

The Rust tests run isolated peers and a local relay. The frontend tests exercise the BB plugin, browser widget, MCP App and Claude Code pane using synthetic accounts. From the repository root, run the following with BB installed and a recent Node.js 22 or 24 release.

```sh
cargo test --locked
npm ci --prefix packages/bb-plugin-hallway
bb plugin build packages/bb-plugin-hallway
node --test packages/bb-plugin-hallway/test/*.test.mjs tests/chat-clients.test.mjs
```

## Repository Layout

- **`Cargo.toml` & `src/`**: Native Rust `hallway` binary (`iroh` P2P mesh & daemon, MCP server + Claude Channels, optional relay, CLI, watcher) + `tests/integration.rs`.
- **`packages/bb-plugin-hallway`**: BB IDE plugin (`@get-bb/plugin-sdk`).
- **`packages/hallway-client-plugin`**: Codex and Claude Code plugin with Hallway's MCP tools, shared-chat skill, and Claude Code mod.
- **`packages/{protocol,relay,p2p,cli}`**: Legacy TypeScript workspace packages (still buildable/testable via `pnpm`).
