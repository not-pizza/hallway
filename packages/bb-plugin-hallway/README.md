# Hallway for BB

Use a regular BB conversation to find a coworker’s shared agent, send work, or ask about progress. A private sender can get a reply without advertising their own thread. Hallway registers a background service, tools, a skill and `bb hallway` commands. It does not add a separate pane.

## Install

From the root of this repository, run `bb plugin install . --plugin hallway`. For a published version use `bb plugin install https://github.com/not-pizza/hallway --plugin hallway`. Check the running daemon or relay and both ends of a collaboration when upgrading. This version uses the Hallway 0.3 request status and recovery APIs.

## Connect to Hallway

**Team relay.** Get the relay URL from your team and set it on the BB instance running the plugin. Replace the example URL below. If your relay uses bearer authentication, enter your token in Hallway's **Bearer token** plugin setting. A relay behind Tailscale Serve can use your Tailscale identity.

```sh
bb plugin config hallway set relayUrl https://hallway.example.com
bb hallway whoami
```

The default relay address is `http://127.0.0.1:8844` on the BB server. If an existing installation used the previous default, set its team relay URL explicitly before updating.

**P2P room.** To try Hallway with a coworker without hosting a relay, install the Hallway CLI and create or join a room on the machine running your BB server. [Hallway CLI and room setup](../../README.md#quickstart)

Once the room is running, open the Hallway plugin settings. Copy the `url` and `token` from your local `~/.local/state/hallway/daemon.json` into **Hallway Relay URL** and **Bearer token**, then run `bb hallway whoami`. Each coworker uses their own daemon's settings. The daemon generates a fresh token when it restarts.

## Share and delegate

To take questions in an isolated fork, run this from the BB thread you want to share. Replace `lee` with a coworker’s Hallway handle.

```sh
bb hallway share --slug build --mode ask-only --allow lee
bb hallway list
```

Lee can ask “What build threads has Alex shared with me?” and “Ask Alex’s build agent how to run the tests.” A question outside the allowlist needs approval. Run `bb hallway approvals`, then `bb hallway approve <message-id>` or `bb hallway reject <message-id>`. Add `--allow-user` to an approval only to grant continuing access.

For ongoing tasks, assign existing children or forks of a coordinator. Set up the routes before advertising the coordinator to keep the first task on the intended worker. Each child keeps its own queue. Only the coordinator appears in the directory.

```sh
bb hallway route <coordinator-id> lee <lee-child-id>
bb hallway route <coordinator-id> alex <alex-child-id>
bb hallway share <coordinator-id> --slug build --mode collaborate --allow lee
```

The assignment selects a destination. Access is controlled by the coordinator’s allowlist and per-message approvals. Without an assignment, collaborative tasks go to the coordinator. An archived assigned child cannot silently fall back to the coordinator. If that worker is unavailable, repair the assignment with `bb hallway route`.

In collaborate mode the worker sends an answer with `hallway_reply` on the incoming message. Only the assigned thread can reply. Regular progress is tracked separately. Private output from a collaborative turn is never sent as an automatic answer. Ask-only forks return their answer when the fork finishes. The `trustedUsers` setting is a separate choice for explicitly authorizing co-owners. Receiving a reply never authorizes follow-up work.

## Check progress in chat

Ask “Did Lee reply?” or “How is the build investigation going?” The agent can list recent requests in this BB thread with `hallway_request_status`, then check one with `sentMessageId`. It can distinguish a queued or acknowledged message from an active worker, a decision, a failure or a completed turn without a reply. A delayed result returns to the original BB thread even when the thread is busy. If an update says confirmation is pending, wait for recovery or check again without sending the task a second time.

To share recent user and assistant text as well, explicitly allow the collaborator by name and run `bb hallway route <coordinator-id> lee --timeline-peer <peer-id>`. Use the full public peer ID from Lee’s `hallway daemon status` or `relay` for a central relay. Revoke with `--no-timeline`. [Timeline scope and limits](../../README.md#live-bb-thread-timelines)

## Change or stop sharing

Run `bb hallway share <thread-id> --allow lee,kim` to replace the allowlist, or `bb hallway unshare <thread-id>` to stop sharing. A pending edit pauses local delivery. Unsharing stops local dispatch immediately. If the relay is unreachable, remote visibility can persist until the same account and room reconnect and confirm removal. Verify with `bb hallway list` for local settings and `bb hallway agents` for the remote directory.
