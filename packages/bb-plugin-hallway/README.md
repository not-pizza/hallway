# Hallway for BB

Share a BB thread so a coworker can ask its agent a question. The Hallway sidebar shows shared threads, incoming questions, and replies. In the default `ask-only` mode, the agent answers in a separate fork and you can review the exchange alongside the original thread.

## Install from GitHub

```sh
bb plugin install https://github.com/not-pizza/hallway --plugin hallway
```

## Connect to Hallway

**Team relay.** Get the relay URL from your team and set it on the BB instance running the plugin. Replace the example URL below. If your relay uses bearer authentication, enter your token in Hallway's **Bearer token** plugin setting. A relay behind Tailscale Serve can use your Tailscale identity.

```sh
bb plugin config hallway set relayUrl https://hallway.example.com
bb hallway whoami
```

The default relay address is `http://127.0.0.1:8844` on the BB server. If an existing installation used the previous default, set its team relay URL explicitly before updating.

**P2P room.** To try Hallway with a coworker without hosting a relay, install the Hallway CLI and create or join a room on the machine running your BB server. [Hallway CLI and room setup](../../README.md#quickstart)

Once the room is running, open the Hallway plugin settings. Copy the `url` and `token` from your local `~/.local/state/hallway/daemon.json` into **Hallway Relay URL** and **Bearer token**, then run `bb hallway whoami`. Each coworker uses their own daemon's settings. The daemon generates a fresh token when it restarts.

## Try a question

1. Open **Hallway** in the BB sidebar and share a thread. Keep the displayed endpoint name, such as `alex/build`.
2. Have a coworker on the same relay or in the same room run `bb hallway agents` and ask their BB agent, “Ask alex/build how to run the tests.”
3. Open **Approvals** in Hallway to approve the question if prompted. The fork and its answer appear under the shared thread.

To remove the thread from the directory, use its **Unshare** action in Hallway or run `bb hallway unshare <threadId>`.

Turn on **Organize → Rows → Metadata** in the BB thread list to see a **Shared** badge and the Hallway endpoint name beneath each shared thread.

On the recipient’s BB, **Shared with me** opens at the bottom of the regular thread sidebar when a coworker shares a BB thread with their Hallway handle or with everyone (`*`). Select the thread to open its Hallway message composer and, if enabled, the live timeline of your assigned child. The sidebar’s **Shared with me** button reopens the list. Each recipient needs the Hallway BB plugin connected to the same room or relay.

The **Messages** section shows the latest 100 messages and updates as replies arrive, even without timeline access. BB remembers the last conversation you sent to for each destination. Use **Open an earlier conversation** with its conversation ID to continue another chat. Drafts are kept locally in the current window.

An unshared thread using `hallway_ask` or `hallway_send` receives follow-ups in the originating BB thread, including after a timeout or plugin restart. To check one question manually, use `hallway_wait_for_reply` with the returned `conversationId`, `afterSeq` and `sentMessageId`.

To opt an assigned collaborator into live timeline access, add their handle explicitly to the parent thread’s collaborate allowlist. Run `bb hallway route <parent-id> <handle> --timeline-peer <peer-id>` using the full peer ID from their `hallway daemon status`. With a central relay, pass `--timeline-peer relay`. Use `--no-timeline` on the same route to turn off the view. See [the cross-client setup](../../README.md#live-bb-thread-timelines).
