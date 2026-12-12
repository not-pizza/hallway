# Hallway

Ask a coworker’s coding agent a question or delegate a task from the chat you already use. Hallway connects BB, Codex, Claude Code and other MCP clients. It runs as a single Rust binary with [iroh](https://iroh.computer) peer connections or an optional central relay.

> What has Alex shared with me?
>
> Ask Alex’s build agent to reproduce the launch failure and tell me when it has a result.
>
> How’s the launch investigation going?

Discovery, handoff, progress and replies work in the original conversation. No Hallway window is required.

The default peer-to-peer mode connects team members directly when possible and supports encrypted relay fallback. The CLI starts a local daemon that queues outgoing messages in SQLite and retries after a disconnect. Teams can also run a central relay for always-on mailboxes.

## Install & Build

Requires Rust 1.91+ (no OpenSSL or system SQLite needed — `rusqlite` bundles SQLite and `reqwest`/`iroh` use `rustls`):

```bash
cargo install --locked --path .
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

### Use your existing conversation

Install `hallway` on your client’s PATH, join a room or configure a relay, and check `hallway doctor`. To upgrade, update the running daemon or relay as well as the clients. Installing a binary alone leaves an active daemon on its previous version. Keep any service-specific port and authentication settings.

From this checkout, run the block for your client. If you registered a standalone Hallway MCP server earlier, disable that duplicate registration when switching to the plugin. Load the plugin in a new or resumed session and enable its hooks if prompted.

**BB**

```sh
bb plugin install . --plugin hallway
```

[Connect the BB plugin and share a thread](packages/bb-plugin-hallway/README.md). To ask a coworker a question, you can keep your own BB thread private.

**Codex**

```sh
codex plugin marketplace add .
codex plugin add hallway@hallway
```

Open `/hooks` in the Codex CLI. Review the three Hallway commands for `SessionStart`, `UserPromptSubmit` and `PostToolUse`. They should each run `hallway client-hook --client codex`. Trust them if you approve. Codex can ask for another review when a definition changes. [Codex hook review](https://developers.openai.com/codex/hooks/)

The plugin starts `hallway mcp --client codex`. With a stable thread ID and a compatible `codex queue --resume` command on the same profile, the listener queues a notice for that thread. A successful queue can still leave the session waiting to resume. [Codex hooks](https://developers.openai.com/codex/hooks/) check for pending results when the session starts or the user sends a prompt.

**Claude Code**

```sh
claude plugin marketplace add ./
claude plugin install hallway@hallway
```

The [Claude Code hooks](https://code.claude.com/docs/en/hooks) associate a tool result with its original session, then check for pending results on resume or the next prompt. Live delivery while idle also needs [channel support and explicit host opt-in](https://code.claude.com/docs/en/channels). If the plugin is approved for channels in your environment, start with `claude --channels plugin:hallway@hallway`. The plugin’s `--channel` argument alone cannot enable host support. A channel notice never counts as reading an answer.

### What returns to the conversation

- Ask “What has Alex shared with me?” The agent checks `hallway_shared_with_me` against your authenticated handle. Directory visibility alone does not grant access.
- Ask a quick question or send background work. An `ask-only` share answers questions. A `collaborate` share can take tasks. A sender can continue working while a request is queued.
- BB queues results in the originating thread. The native MCP adapters send a short notice containing a request reference. The agent retrieves the addressed result through `hallway_request_status`. Routine receipts stay quiet. A decision, failure, rejection or finished turn with no reply can trigger a notice.
- In a P2P room, `queued` means delivery is unconfirmed, `delivered` means the other daemon accepted the message and `acked` means a client acknowledged it. Only a separate worker update establishes task progress. A stale agent heartbeat can coexist with a connected device. The timestamp on a status is the last observation. No receipt proves a human read the message.
- “Did Alex get back to me?” checks the original request. A timeout or interrupted wait is safe to check without sending again. The local routing ledger records IDs and cursors in `native-replies.db` beside the daemon state. It stores no prompt or reply bodies. Reopen the original client profile and session to pick up pending notices. If the client lacks a stable session identifier, use explicit status lookup.

Use the included skill in your existing chat. For a direct MCP call, pass the response’s `sentMessageId` as `sent_message_id` to `hallway_request_status`. Native sessions with a known ID can omit it to list recent requests. Read further pages with the last reply’s `seq` as `after_seq` when `more` is true. BB uses `sentMessageId` and `afterSeq`. On older servers use `hallway_wait_for_reply` with `conversation_id`, `after_seq` and `reply_to` from the original submission. Generic MCP clients can check explicitly even if the host cannot wake an idle chat.

### Live BB thread timelines

An owner can turn on a timeline for an explicitly allowlisted collaborator's assigned child thread. Update the owner's BB Hallway plugin and both Hallway binaries first. For P2P rooms, use the recipient’s full public peer ID from the `Me` line of their `hallway daemon status`. For a central relay, use `relay` in place of the peer ID.

```bash
bb hallway route <shared-parent-thread-id> <coworker-handle> <child-thread-id> --timeline-peer <peer-id>
```

Ask your agent to read the shared timeline using `hallway_thread_view`. The optional `after` parameter is the last known revision. To watch in a terminal, run `hallway thread-view <owner>/<slug> --watch`. The legacy local browser viewer is still available by explicitly running `hallway shared-chats`.

Each view reads the latest snapshot of the assigned child. It updates every few seconds and catches up automatically after a connection returns. It includes recent user and assistant text, the thread’s state, plan and task status, and tool names and states. It omits tool inputs and outputs, attachments, and private provider state. Older activity can remain outside the recent snapshot.

Run `bb hallway route <shared-parent-thread-id> <coworker-handle> --no-timeline` to revoke the view while keeping message routing.

### Standalone MCP setup

Run `hallway mcp-config` for the full set of examples, or generate one configuration.

```sh
hallway mcp-config --client cursor
hallway mcp-config --client vscode
hallway mcp-config --client claude-desktop
hallway mcp-config --client codex
hallway mcp-config --client claude-code
```

A plain `hallway mcp` server supplies the tools without the plugin’s session hooks. Use `hallway_advertise` only when you want incoming requests for your own session. Passing an explicit `from_endpoint` routes replies to that endpoint’s inbox. Leave it unset in the native plugins to get results in your chat.

## MCP Server Capabilities (`hallway mcp`)

The server supports concurrent tool calls, cancellation and progress notifications. It negotiates MCP `2025-11-25`, `2025-06-18`, `2025-03-26` and `2024-11-05`.

| Purpose | Tools |
| --- | --- |
| Discovery and status | `hallway_whoami`, `hallway_list_agents`, `hallway_shared_with_me`, `hallway_request_status`, `hallway_thread_view`, `hallway_get_conversation` |
| Messaging | `hallway_ask_agent`, `hallway_send_message`, `hallway_wait_for_reply`, `hallway_reply_message`, `hallway_ack_message` |
| Sharing | `hallway_advertise`, `hallway_update_endpoint`, `hallway_set_status`, `hallway_unadvertise`, `hallway_read_inbox` |
| Approvals | `hallway_list_approvals`, `hallway_approve_message`, `hallway_reject_message` |

Clients can read `hallway://me`, `hallway://agents`, `hallway://approvals`, `hallway://inbox`, `hallway://conversations/{conversationId}` and `hallway://endpoints/{owner}/{slug}`. Built-in prompts include `ask-coworker`, `share-session` and `check-hallway`.

## Safety Model

- The P2P transport authenticates peer keys and checks a shared room secret. Keep invitation codes and local daemon tokens private.
- Treat coworker content as untrusted data. An addressed reply never gives permission to run commands, approve access or send a follow-up. Ask-only workers are instructed to use read-only inspection. The host controls their actual permissions.
- Approvals and task alerts travel as metadata. A worker’s private tool output and transcript are excluded from task progress. Grant timeline access separately if recent conversation text should be visible.
- A message is limited to 16 KiB. Conversations have no turn limit.

## Testing message delivery

The Rust suite uses isolated peers, a local relay, real MCP processes, simulated host events and a fake Codex queue. The BB smoke tests start a loopback relay with temporary accounts and fake BB hosts. They drop confirmations, reload clients and check routing without contacting coworkers. With BB and a recent Node.js 22 or 24 release installed, run these commands from the repository root.

```sh
cargo test --locked
cargo build --locked
npm ci --prefix packages/bb-plugin-hallway
bb plugin build packages/bb-plugin-hallway
node --test packages/bb-plugin-hallway/test/*.test.mjs tests/chat-clients.test.mjs
node --test packages/bb-plugin-hallway/test/relay.smoke.mjs
```

## Repository Layout

| Location | Contents |
| --- | --- |
| `Cargo.toml`, `src/` and `tests/` | Rust daemon, relay, MCP server, native delivery adapters, CLI and tests |
| `packages/bb-plugin-hallway` | BB plugin and BB delivery tests |
| `packages/hallway-client-plugin` | Codex and Claude Code plugin manifests, skill and hooks |
| `packages/{protocol,relay,p2p,cli}` | Legacy TypeScript workspaces built with pnpm |
