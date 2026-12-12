use hallway::client::HallwayClient;
use hallway::config::PeerIdentity;
use hallway::p2p::{P2pNodeOptions, RelayPolicy, create_room_invite, start_p2p_node};
use hallway::protocol::{
    AdvertiseEndpointInput, EndpointMode, EndpointPresence, EndpointStatus, MessageState,
    SendMessageInput,
};
use std::time::Duration;
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

fn endpoint() -> AdvertiseEndpointInput {
    AdvertiseEndpointInput {
        slug: "board".into(),
        title: "Fixture".into(),
        description: String::new(),
        agent_kind: "bb-test".into(),
        machine: "fixture".into(),
        project: String::new(),
        branch: String::new(),
        status: EndpointStatus::Idle,
        status_note: String::new(),
        allowlist: vec!["guest".into()],
        mode: EndpointMode::Collaborate,
        ttl_ms: 10_000,
    }
}
fn question(conv: Option<String>) -> SendMessageInput {
    SendMessageInput {
        to_endpoint: "owner/board".into(),
        from_endpoint: None,
        conversation_id: conv,
        reply_to: None,
        body: "Begin a fixture task".into(),
    }
}
fn options(handle: &str, secret: &str) -> P2pNodeOptions {
    P2pNodeOptions {
        identity: PeerIdentity::generate(handle, None),
        room_name: "fixture".into(),
        room_secret: secret.into(),
        bootstrap_peers: vec![],
        bootstrap_addrs: vec![],
        db_path: None,
        host: "127.0.0.1".into(),
        port: 0,
        local_token: Some(format!("fixture-{handle}")),
        use_n0_network: false,
        relay_policy: RelayPolicy::DirectOnly,
        enable_lan_discovery: false,
        log_stderr: false,
    }
}

// Isolated in-memory peers. No production data or external discovery.
#[tokio::test]
async fn distinguish_device_from_thread_and_retry() {
    let (room, _, _) = create_room_invite("fixture", vec![]);
    let server = start_p2p_node(options("owner", &room.secret))
        .await
        .unwrap();
    let mut opts = options("guest", &room.secret);
    opts.bootstrap_addrs.push(server.iroh_addr.clone());
    let client = start_p2p_node(opts).await.unwrap();
    let a = HallwayClient::new(&server.url, server.token.clone(), None);
    let b = HallwayClient::new(&client.url, client.token.clone(), None);
    let key = "owner/board";
    a.advertise_endpoint(&endpoint()).await.unwrap();
    timeout(Duration::from_secs(6), async {
        while b.get_endpoint(key).await.is_err() {
            sleep(Duration::from_millis(30)).await
        }
    })
    .await
    .unwrap();
    assert_eq!(
        b.get_endpoint(key).await.unwrap().presence,
        EndpointPresence::Online
    );
    let cancel = CancellationToken::new();
    let mut events = b.subscribe_events(None, cancel.clone());
    assert!(
        timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    let first = b.send_message(&question(None)).await.unwrap();
    let cid = first.conversation.id;
    a.ack_message(&first.message.id).await.unwrap();
    timeout(Duration::from_secs(2), async {
        while b.get_conversation(&cid).await.unwrap().messages[0].state != MessageState::Acked {
            sleep(Duration::from_millis(20)).await
        }
    })
    .await
    .unwrap();
    // Retry one operation after losing the response, then intentionally send the same text.
    let post = question(Some(cid.clone()));
    let original = b
        .send_message_with_id(&post, "same-operation")
        .await
        .unwrap();
    let retry = b
        .send_message_with_id(&post, "same-operation")
        .await
        .unwrap();
    assert_eq!(original.message.id, retry.message.id);
    let another = b.send_message(&post).await.unwrap();
    assert_ne!(original.message.id, another.message.id);
    let queued = a.get_inbox(key, 0, false, None, 50).await.unwrap().messages;
    assert_eq!(queued.len(), 2);

    // A private child can report its own progress after the device was acked.
    let url = format!("{}/v1/messages/{}/status", server.url, first.message.id);
    for (revision, stage) in [(1, "queued"), (3, "running"), (2, "needs-input")] {
        let r = reqwest::Client::new()
            .patch(&url)
            .bearer_auth(server.token.as_ref().unwrap())
            .json(&serde_json::json!({"stage":stage,"revision":revision}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 204);
    }
    timeout(Duration::from_secs(3), async {
        while !matches!(b.request_status(&first.message.id,0).await.unwrap().task,
            Some(t) if t.revision==3 && t.stage==hallway::delivery::Stage::Running)
        {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    sleep(Duration::from_millis(10_400)).await;
    let mut receipt_events = 0;
    while let Ok(Some(event)) = events.try_recv() {
        if event.message_id.as_deref() == Some(&first.message.id) {
            receipt_events += 1
        }
    }
    println!("receipt sender_record=acked matching_sender_events={receipt_events}");
    assert!(receipt_events >= 2);
    let local = a.get_endpoint(key).await.unwrap().presence;
    let remote = b.get_endpoint(key).await.unwrap().presence;
    let visible = b
        .list_shared_with_me(None, None, false)
        .await
        .unwrap()
        .len();
    let delivery = b.send_message(&question(Some(cid))).await.unwrap();
    println!(
        "presence local={local:?} remote={remote:?} online_only_rows={visible} send={:?} peer_count={}",
        delivery.target_presence,
        client.get_status().connected_peers.len()
    );
    assert_eq!(local, EndpointPresence::MachineOffline);
    assert_eq!(remote, EndpointPresence::MachineOffline);
    assert_eq!(delivery.target_presence, EndpointPresence::MachineOffline);
    assert_eq!(visible, 0);
    assert_eq!(client.get_status().connected_peers.len(), 1);
    cancel.cancel();
    client.close().await;
    server.close().await;
}

use hallway::relay::{RelayOptions, RunningRelay, start_relay_server};
use serde_json::{Value, json};
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdout, Command};

struct Fixture {
    relay: RunningRelay,
    owner: HallwayClient,
    guest: HallwayClient,
    dir: std::path::PathBuf,
}

impl Fixture {
    async fn start() -> Self {
        let dir = std::env::temp_dir().join(hallway::delivery::operation_id());
        std::fs::create_dir(&dir).unwrap();
        let relay = start_relay_server(RelayOptions {
            host: "127.0.0.1".into(),
            port: 0,
            db_path: None,
            allow_dev_auth: true,
            trust_tailscale_headers: false,
            allowed_users: vec!["guest".into(), "owner".into(), "third".into()],
            rate_limit_per_minute: 500,
        })
        .await
        .unwrap();
        let owner = HallwayClient::new(&relay.url, None, Some("owner".into()));
        let guest = HallwayClient::new(&relay.url, None, Some("guest".into()));
        owner.advertise_endpoint(&endpoint()).await.unwrap();
        Self {
            relay,
            owner,
            guest,
            dir,
        }
    }
    fn cli(&self) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_hallway"));
        cmd.env_clear()
            .env("PATH", &self.dir)
            .env("HOME", &self.dir)
            .env("HALLWAY_STATE_DIR", &self.dir)
            .args(["--url", &self.relay.url, "--dev-user", "guest"])
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped());
        cmd
    }
    async fn hook(&self, client: &str, event: Value) -> String {
        let mut hook = self
            .cli()
            .args(["client-hook", "--client", client])
            .spawn()
            .unwrap();
        hook.stdin
            .take()
            .unwrap()
            .write_all(event.to_string().as_bytes())
            .await
            .unwrap();
        let out = hook.wait_with_output().await.unwrap();
        assert!(out.status.success());
        String::from_utf8(out.stdout).unwrap()
    }
    async fn mcp(&self, client: &str, sid: Option<&str>) -> Mcp {
        let mut cmd = self.cli();
        cmd.args(["mcp", "--client", client]);
        if let Some(sid) = sid {
            cmd.env("CLAUDE_CODE_SESSION_ID", sid).arg("--channel");
        }
        let mut child = cmd.spawn().unwrap();
        let lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut m = Mcp { child, lines };
        m.send(json!({"id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}))
            .await;
        assert_eq!(m.read().await["id"], 1);
        m.send(json!({"method":"notifications/initialized"})).await;
        m
    }
    async fn close(self) {
        self.relay.close().await;
        std::fs::remove_dir_all(self.dir).unwrap();
    }
}

struct Mcp {
    child: Child,
    lines: Lines<BufReader<ChildStdout>>,
}
impl Mcp {
    async fn send(&mut self, mut v: Value) {
        v["jsonrpc"] = json!("2.0");
        self.child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(format!("{v}\n").as_bytes())
            .await
            .unwrap();
    }
    async fn read(&mut self) -> Value {
        let line = timeout(Duration::from_secs(5), self.lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        serde_json::from_str(&line).unwrap()
    }
    async fn call(&mut self, id: i64, name: &str, meta: Value, args: Value) -> Value {
        self.send(json!({"id":id,"method":"tools/call","params":{"name":name,"_meta":meta,"arguments":args}})).await;
        loop {
            let msg = self.read().await;
            if msg["id"] != id {
                continue;
            }
            let res = &msg["result"];
            if res["isError"] == true {
                return res.clone();
            }
            return serde_json::from_str(res["content"][0]["text"].as_str().unwrap()).unwrap();
        }
    }
    async fn submit(&mut self, id: i64, meta: Value, body: &str) -> Value {
        let result = self
            .call(
                id,
                "hallway_send_message",
                meta,
                json!({"to_endpoint":"owner/board","body":body}),
            )
            .await;
        assert!(result["sentMessageId"].is_string(), "{result}");
        result
    }
    async fn stop(mut self) {
        drop(self.child.stdin.take());
        assert!(
            timeout(Duration::from_secs(6), self.child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        )
    }
}

#[tokio::test]
async fn relay_retries_are_atomic_and_status_is_authorized_and_bounded() {
    let f = Fixture::start().await;
    let input = question(None);
    let (a, b) = tokio::join!(
        f.guest.send_message_with_id(&input, "attempt"),
        f.guest.send_message_with_id(&input, "attempt")
    );
    let a = a.unwrap();
    assert_eq!(a.message.id, b.unwrap().message.id);
    assert_eq!(a.conversation.turn_count, 1);
    let other = SendMessageInput {
        body: "intentional change".into(),
        ..input.clone()
    };
    assert_eq!(
        f.guest
            .send_message_with_id(&other, "attempt")
            .await
            .unwrap_err()
            .status,
        409
    );
    let url = format!("{}/v1/messages/{}/status", f.relay.url, a.message.id);
    let report = |user: &str| {
        reqwest::Client::new()
            .patch(&url)
            .header("x-hallway-dev-user", user)
            .json(&json!({"stage":"running","revision":1}))
            .send()
    };
    assert_eq!(report("guest").await.unwrap().status(), 404);
    assert_eq!(report("owner").await.unwrap().status(), 204);
    let third = HallwayClient::new(&f.relay.url, None, Some("third".into()));
    assert_eq!(
        third
            .request_status(&a.message.id, 0)
            .await
            .unwrap_err()
            .status,
        404
    );
    let unrelated = f
        .guest
        .send_message(&question(Some(a.conversation.id.clone())))
        .await
        .unwrap();
    f.owner
        .reply_message(&unrelated.message.id, "unrelated", None)
        .await
        .unwrap();
    for n in 0..7 {
        f.owner
            .reply_message(&a.message.id, &format!("answer {n}"), None)
            .await
            .unwrap();
    }
    let first = f.guest.request_status(&a.message.id, 0).await.unwrap();
    assert_eq!(first.replies.len(), 5);
    assert!(first.more);
    assert_eq!(first.task.unwrap().revision, 1);
    assert!(
        first
            .replies
            .iter()
            .all(|msg| msg.body.starts_with("answer"))
    );
    let last = f
        .guest
        .request_status(&a.message.id, first.replies[4].seq)
        .await
        .unwrap();
    assert_eq!(last.replies.len(), 2);
    assert!(!last.more);
    f.close().await;
}

#[cfg(unix)]
#[tokio::test]
async fn codex_routes_reversed_answers_to_exact_sessions_and_never_passes_bodies_in_argv() {
    use std::os::unix::fs::PermissionsExt;
    let f = Fixture::start().await;
    let codex = f.dir.join("codex");
    std::fs::write(
        &codex,
        r#"#!/bin/sh
case "$*" in
  *a071-000000000002*) while [ ! -e "$HALLWAY_STATE_DIR/first" ]; do /bin/sleep 0.02; done ;;
esac
printf '%s\n' "$*" >> "$HALLWAY_STATE_DIR/queued"
case "$*" in *a071-000000000001*) : > "$HALLWAY_STATE_DIR/first" ;; esac
echo "warning: resume unavailable" >&2
"#,
    )
    .unwrap();
    std::fs::set_permissions(&codex, std::fs::Permissions::from_mode(0o700)).unwrap();
    let sid1 = "01912345-1234-7256-a071-000000000001";
    let sid2 = "01912345-1234-7256-a071-000000000002";
    let mut m = f.mcp("codex", None).await;
    let a = m.submit(2, json!({"threadId":sid1}), "first").await;
    let b = m.submit(3, json!({"threadId":sid2}), "second").await;
    let a = a["sentMessageId"].as_str().unwrap();
    let b = b["sentMessageId"].as_str().unwrap();
    m.stop().await;
    f.owner
        .reply_message(b, "SECRET SECOND", None)
        .await
        .unwrap();
    f.owner
        .reply_message(a, "SECRET FIRST", None)
        .await
        .unwrap();
    let mut m = f.mcp("codex", None).await;
    let log = timeout(Duration::from_secs(5), async {
        loop {
            let log = std::fs::read_to_string(f.dir.join("queued")).unwrap_or_default();
            if log.lines().count() == 2 {
                break log;
            }
            sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();
    assert!(!log.contains("SECRET"));
    let lines = log.lines().collect::<Vec<_>>();
    // The second session's command blocks until the first one progresses.
    assert!(lines[0].contains(sid1) && lines[0].contains(a) && !lines[0].contains(b));
    assert!(lines[1].contains(sid2) && lines[1].contains(b) && !lines[1].contains(a));
    let check = json!({"sent_message_id":a});
    let wrong = m
        .call(
            4,
            "hallway_request_status",
            json!({"threadId":sid2}),
            check.clone(),
        )
        .await;
    assert_eq!(wrong["isError"], true);
    let correct = m
        .call(
            5,
            "hallway_request_status",
            json!({"threadId":sid1}),
            check.clone(),
        )
        .await;
    assert_eq!(correct["replies"][0]["body"], "SECRET FIRST");
    let again = m
        .call(6, "hallway_request_status", json!({"threadId":sid1}), check)
        .await;
    assert_eq!(again["replies"].as_array().unwrap().len(), 0);
    m.stop().await;
    let mut other = f.mcp("codex", None).await;
    other
        .call(
            7,
            "hallway_shared_with_me",
            json!({}),
            json!({"owner":"owner","query":"Fixture"}),
        )
        .await;
    other.stop().await;
    assert_eq!(std::fs::read_to_string(f.dir.join("queued")).unwrap(), log);
    f.close().await;
}

fn post_tool(session: &str, result: &Value) -> Value {
    json!({"session_id":session,"tool_name":"mcp__plugin_hallway_hallway__hallway_send_message",
      "hook_event_name":"PostToolUse","tool_response":{"content":[{"type":"text","text":result.to_string()}]}})
}

fn resume(session: &str) -> Value {
    json!({"session_id":session,"hook_event_name":"SessionStart","source":"resume"})
}

#[tokio::test]
async fn claude_hooks_scope_replies_to_the_origin_and_recheck_access() {
    let f = Fixture::start().await;
    let mut m = f.mcp("claude-code", None).await;
    let a = m.submit(2, json!({}), "one").await;
    let b = m.submit(3, json!({}), "two").await;
    let id = a["sentMessageId"].as_str().unwrap();
    let other = b["sentMessageId"].as_str().unwrap();
    let hook = |e: Value| f.hook("claude-code", e);
    assert!(hook(post_tool("alpha", &a)).await.is_empty());
    assert!(hook(post_tool("beta", &b)).await.is_empty());
    assert!(hook(post_tool("unrelated", &a)).await.is_empty());
    m.stop().await;
    f.owner
        .reply_message(other, "private beta", None)
        .await
        .unwrap();
    f.owner
        .reply_message(id, "private alpha", None)
        .await
        .unwrap();
    assert!(hook(resume("unrelated")).await.is_empty());
    assert!(
        hook(json!({"session_id":"alpha","agent_id":"child","hook_event_name":"UserPromptSubmit"}))
            .await
            .is_empty()
    );
    let alpha = hook(resume("alpha")).await;
    assert!(
        alpha.contains(id) && !alpha.contains("private") && !alpha.contains(other),
        "{alpha}"
    );
    assert!(hook(resume("alpha")).await.is_empty());
    let mut m = f.mcp("claude-code", None).await;
    let result = m
        .call(
            4,
            "hallway_request_status",
            json!({}),
            json!({"sent_message_id":id}),
        )
        .await;
    assert_eq!(result["replies"][0]["body"], "private alpha");
    assert!(!result.to_string().contains("private beta"));
    f.owner
        .update_endpoint(
            "owner/board",
            &hallway::protocol::UpdateEndpointInput {
                allowlist: Some(vec![]),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
    assert!(hook(resume("beta")).await.is_empty());
    let denied = m
        .call(
            5,
            "hallway_request_status",
            json!({}),
            json!({"sent_message_id":other}),
        )
        .await;
    assert!(denied["isError"] == true && !denied.to_string().contains("private beta"));
    m.stop().await;
    f.close().await;
}

#[tokio::test]
async fn channel_push_is_not_an_ack_and_resume_recovers_silently_dropped_notices() {
    let f = Fixture::start().await;
    let mut m = f.mcp("claude-code", Some("room-a")).await;
    let a = m.submit(2, json!({}), "Answer this").await;
    let id = a["sentMessageId"].as_str().unwrap();
    f.hook("claude-code", post_tool("room-a", &a)).await;
    let reply = f
        .owner
        .reply_message(id, "late answer", None)
        .await
        .unwrap();
    let notice = m.read().await;
    assert_eq!(notice["method"], "notifications/claude/channel");
    assert!(notice.to_string().contains(id) && !notice.to_string().contains("late answer"));
    m.stop().await;
    let inbox = f
        .guest
        .get_inbox("guest/_adhoc", 0, false, None, 50)
        .await
        .unwrap();
    assert_eq!(inbox.messages[0].id, reply.message.id);
    sleep(Duration::from_millis(3050)).await;
    let recovered = f.hook("claude-code", resume("room-a")).await;
    assert!(recovered.contains(id), "{recovered}");
    let mut m = f.mcp("claude-code", Some("room-a")).await;
    let check = m
        .call(
            3,
            "hallway_request_status",
            json!({}),
            json!({"sent_message_id":id}),
        )
        .await;
    assert_eq!(check["replies"][0]["body"], "late answer");
    assert!(f.hook("claude-code", resume("room-a")).await.is_empty());
    assert!(
        f.guest
            .get_inbox("guest/_adhoc", 0, false, None, 50)
            .await
            .unwrap()
            .messages
            .is_empty()
    );
    m.stop().await;
    f.close().await;
}

#[tokio::test]
async fn codex_tool_replay_survives_restart_but_a_new_call_is_a_new_task() {
    let f = Fixture::start().await;
    let meta = json!({"threadId":"codex-session-a","callId":"call_one"});
    let mut m = f.mcp("codex", None).await;
    let a = m.submit(2, meta.clone(), "same").await;
    m.stop().await;
    let mut m = f.mcp("codex", None).await;
    let retry = m.submit(3, meta.clone(), "same").await;
    let b = m
        .submit(
            4,
            json!({"threadId":"codex-session-a","callId":"call_two"}),
            "same",
        )
        .await;
    assert_eq!(a["sentMessageId"], retry["sentMessageId"]);
    assert_ne!(a["sentMessageId"], b["sentMessageId"]);
    let inbox = f
        .owner
        .get_inbox("owner/board", 0, false, None, 50)
        .await
        .unwrap();
    assert_eq!(inbox.messages.len(), 2);
    let list = m
        .call(5, "hallway_request_status", meta.clone(), json!({}))
        .await;
    assert_eq!(list["requests"].as_array().unwrap().len(), 2);
    let list = m
        .call(
            6,
            "hallway_request_status",
            json!({"threadId":"codex-session-b"}),
            json!({}),
        )
        .await;
    assert!(list["requests"].as_array().unwrap().is_empty());
    m.stop().await;
    f.close().await;
}

#[tokio::test]
async fn claude_binds_while_disconnected_then_reports_only_actionable_progress() {
    let f = Fixture::start().await;
    let mut m = f.mcp("claude-code", None).await;
    let a = m.submit(2, json!({}), "one").await;
    let id = a["sentMessageId"].as_str().unwrap();
    let mut post = post_tool("alpha", &a);
    post["tool_response"] = json!({"data":[{"type":"text","text":a.to_string()}]});
    let mut hook = Command::new(env!("CARGO_BIN_EXE_hallway"));
    let mut cmd = hook
        .env_clear()
        .env("HOME", &f.dir)
        .env("HALLWAY_STATE_DIR", &f.dir)
        .args([
            "--url",
            "http://127.0.0.1:0",
            "--dev-user",
            "guest",
            "client-hook",
            "--client",
            "claude-code",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    cmd.stdin
        .take()
        .unwrap()
        .write_all(post.to_string().as_bytes())
        .await
        .unwrap();
    assert!(cmd.wait_with_output().await.unwrap().stdout.is_empty());
    m.stop().await;
    let url = format!("{}/v1/messages/{id}/status", f.relay.url);
    let report = |stage: &str, revision: i64| {
        reqwest::Client::new()
            .patch(&url)
            .header("x-hallway-dev-user", "owner")
            .json(&json!({"stage":stage,"revision":revision}))
            .send()
    };
    for (stage, revision) in [("queued", 1), ("running", 2)] {
        assert_eq!(report(stage, revision).await.unwrap().status(), 204);
        assert!(f.hook("claude-code", resume("alpha")).await.is_empty());
    }
    assert_eq!(report("needs-input", 3).await.unwrap().status(), 204);
    assert!(f.hook("claude-code", resume("beta")).await.is_empty());
    assert!(f.hook("claude-code", resume("alpha")).await.contains(id));
    let mut m = f.mcp("claude-code", Some("alpha")).await;
    let result = m
        .call(
            3,
            "hallway_request_status",
            json!({}),
            json!({"sent_message_id":id}),
        )
        .await;
    assert_eq!(result["task"]["stage"], "needs-input");
    assert!(f.hook("claude-code", resume("alpha")).await.is_empty());
    assert_eq!(report("failed", 4).await.unwrap().status(), 204);
    let notice = m.read().await;
    assert_eq!(notice["params"]["meta"]["kind"], "task-update");
    assert_eq!(notice["params"]["meta"]["reply_to"], id);
    m.stop().await;
    f.close().await;
}

#[tokio::test]
async fn simultaneous_resume_and_live_read_return_one_copy() {
    let f = Fixture::start().await;
    let meta = json!({"threadId":"codex-session-a"});
    let mut left = f.mcp("codex", None).await;
    let mut right = f.mcp("codex", None).await;
    let sent = left.submit(2, meta.clone(), "Send the result").await;
    let id = sent["sentMessageId"].as_str().unwrap();
    f.owner.reply_message(id, "only once", None).await.unwrap();
    let query = json!({"sent_message_id":id});
    let (a, b) = tokio::join!(
        left.call(3, "hallway_request_status", meta.clone(), query.clone()),
        right.call(3, "hallway_request_status", meta.clone(), query.clone())
    );
    let replies = [a, b]
        .into_iter()
        .flat_map(|v| v["replies"].as_array().unwrap().clone())
        .collect::<Vec<_>>();
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0]["body"], "only once");
    assert!(f.hook("codex", resume("codex-session-a")).await.is_empty());
    left.stop().await;
    right.stop().await;
    f.close().await;
}

#[tokio::test]
async fn immediate_answer_is_consumed_but_its_followup_returns_on_resume() {
    let f = Fixture::start().await;
    let mut m = f.mcp("claude-code", None).await;
    let answer = async {
        let first = timeout(Duration::from_secs(3), async {
            loop {
                let inbox = f
                    .owner
                    .get_inbox("owner/board", 0, false, None, 5)
                    .await
                    .unwrap();
                if let Some(msg) = inbox.messages.first() {
                    break msg.id.clone();
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        f.owner
            .reply_message(&first, "immediate", None)
            .await
            .unwrap();
        first
    };
    let (result, id) = tokio::join!(
        m.call(
            2,
            "hallway_ask_agent",
            json!({}),
            json!({"to_endpoint":"owner/board","question":"short ask","timeout_seconds":5})
        ),
        answer
    );
    assert_eq!(result["status"], "replied");
    assert_eq!(result["reply"]["body"], "immediate");
    let mut post = post_tool("alpha", &result);
    post["tool_name"] = json!("mcp__plugin_hallway_hallway__hallway_ask_agent");
    assert!(f.hook("claude-code", post).await.is_empty());
    m.stop().await;
    assert!(f.hook("claude-code", resume("alpha")).await.is_empty());
    f.owner.reply_message(&id, "later", None).await.unwrap();
    let notice = f.hook("claude-code", resume("alpha")).await;
    assert!(notice.contains(&id) && !notice.contains("later"));
    let mut m = f.mcp("claude-code", Some("alpha")).await;
    let check = m
        .call(
            3,
            "hallway_request_status",
            json!({}),
            json!({"sent_message_id":id}),
        )
        .await;
    assert_eq!(check["replies"].as_array().unwrap().len(), 1);
    assert_eq!(check["replies"][0]["body"], "later");
    m.stop().await;
    f.close().await;
}

#[tokio::test]
async fn accepted_before_crash_is_recovered_even_after_a_long_absence() {
    let f = Fixture::start().await;
    let session = "codex-recovery";
    let mut m = f.mcp("codex", None).await;
    let sent = m
        .submit(
            2,
            json!({"threadId":session,"callId":"before-crash"}),
            "PRIVATE INPUT",
        )
        .await;
    let id = sent["sentMessageId"].as_str().unwrap();
    m.stop().await;
    let path = f.dir.join("native-replies.db");
    // Restore the exact local state between the daemon's commit and the
    // process learning its message ID. Never submit another task to recover.
    {
        let db = rusqlite::Connection::open(&path).unwrap();
        assert_eq!(
            db.execute(
                "UPDATE routes SET request=NULL,conversation=NULL,after_seq=0,
            created_at=1,hold_until=2 WHERE request=?",
                [id]
            )
            .unwrap(),
            1
        );
    }
    f.owner
        .reply_message(id, "PRIVATE RESULT", None)
        .await
        .unwrap();
    let hook = f.hook("codex", resume(session)).await;
    assert!(hook.contains(id) && !hook.contains("PRIVATE"));
    let mut m = f.mcp("codex", None).await;
    let result = m
        .call(
            3,
            "hallway_request_status",
            json!({"threadId":session}),
            json!({"sent_message_id":id}),
        )
        .await;
    assert_eq!(result["replies"][0]["body"], "PRIVATE RESULT");
    m.stop().await;
    let data = std::fs::read(path).unwrap();
    assert!(!String::from_utf8_lossy(&data).contains("PRIVATE"));
    assert_eq!(
        f.owner
            .get_inbox("owner/board", 0, false, None, 50)
            .await
            .unwrap()
            .messages
            .len(),
        1
    );
    f.close().await;
}
