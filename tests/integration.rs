use std::time::{Duration, Instant};

use hallway::client::HallwayClient;
use hallway::config::PeerIdentity;
use hallway::mcp::{run_mcp_server, McpServerOptions};
use hallway::mcp_config::{render_mcp_config, McpConfigOptions};
use hallway::p2p::{
    create_room_invite, create_room_invite_with_policy, parse_room_invite, start_p2p_node,
    P2pNodeOptions, RelayPolicy,
};
use hallway::protocol::{
    format_inbound_message, format_inbound_reply, normalize_handle, normalize_slug,
    AdvertiseEndpointInput, EndpointMode, EndpointPresence, EndpointStatus, Message, MessageState,
    SendMessageInput, DEFAULT_ENDPOINT_TTL_MS,
};
use hallway::relay::{start_relay_server, RelayOptions};
use hallway::thread_view::{ThreadRow, ThreadView};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

async fn wait_until<F, Fut>(timeout_ms: u64, label: &str, mut f: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    while Instant::now() < deadline {
        if f().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    panic!("Timed out after {timeout_ms}ms waiting for {label}");
}

async fn publish_timeline(
    url: &str,
    token: &str,
    endpoint: &str,
    peer: Option<&str>,
    revision: &str,
) -> reqwest::StatusCode {
    reqwest::Client::new()
        .put(format!("{url}/v1/thread-views/{endpoint}"))
        .bearer_auth(token)
        .json(&json!({
            "grants": [{
                "recipient": "alice",
                "peerId": peer,
                "snapshot": {
                    "revision": revision, "title": "Assigned child", "status": "running",
                    "rows": [{ "kind": "message", "id": "one", "role": "assistant", "text": "Fixture progress" }],
                    "tasks": [{ "text": "Run checks", "status": "in_progress" }],
                    "truncated": false, "planMode": true
                }
            }]
        }))
        .send().await.unwrap().status()
}

struct McpHarness {
    writer: tokio::io::DuplexStream,
    rx: mpsc::UnboundedReceiver<Value>,
    lines: Vec<Value>,
    _cancel: CancellationToken,
    handle: tokio::task::JoinHandle<anyhow::Result<()>>,
}

impl McpHarness {
    fn spawn(opts: McpServerOptions) -> Self {
        let (client_in, server_in) = tokio::io::duplex(64 * 1024);
        let (server_out, client_out) = tokio::io::duplex(64 * 1024);
        let cancel = CancellationToken::new();
        let c = cancel.clone();
        let handle = tokio::spawn(async move {
            run_mcp_server(opts, BufReader::new(server_in), server_out, c).await
        });

        let (tx, rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut reader = BufReader::new(client_out);
            let mut buf = String::new();
            loop {
                buf.clear();
                match reader.read_line(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        let t = buf.trim();
                        if !t.is_empty() {
                            if let Ok(v) = serde_json::from_str::<Value>(t) {
                                let _ = tx.send(v);
                            }
                        }
                    }
                }
            }
        });

        Self {
            writer: client_in,
            rx,
            lines: Vec::new(),
            _cancel: cancel,
            handle,
        }
    }

    async fn send(&mut self, v: Value) {
        let mut s = serde_json::to_string(&v).unwrap();
        s.push('\n');
        self.writer.write_all(s.as_bytes()).await.unwrap();
        self.writer.flush().await.unwrap();
    }

    async fn call(&mut self, id: Value, method: &str, params: Value) {
        self.send(json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }))
            .await;
    }

    async fn notify(&mut self, method: &str, params: Value) {
        self.send(json!({ "jsonrpc": "2.0", "method": method, "params": params }))
            .await;
    }

    async fn wait_for<F>(&mut self, timeout_ms: u64, pred: F) -> Value
    where
        F: Fn(&Value) -> bool,
    {
        if let Some(found) = self.lines.iter().find(|v| pred(v)) {
            return found.clone();
        }
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        while Instant::now() < deadline {
            let rem = deadline.saturating_duration_since(Instant::now());
            match tokio::time::timeout(rem, self.rx.recv()).await {
                Ok(Some(v)) => {
                    let matched = pred(&v);
                    self.lines.push(v.clone());
                    if matched {
                        return v;
                    }
                }
                _ => break,
            }
        }
        panic!("Timed out waiting for MCP output; seen={:?}", self.lines);
    }

    async fn wait_id(&mut self, id: i64) -> Value {
        self.wait_for(4000, |v| v.get("id").and_then(Value::as_i64) == Some(id))
            .await
    }

    fn tool_json(resp: &Value) -> Value {
        let txt = resp["result"]["content"][0]["text"]
            .as_str()
            .expect("tool text content");
        serde_json::from_str(txt).expect("valid tool json")
    }

    async fn close(self) {
        drop(self.writer);
        let _ = tokio::time::timeout(Duration::from_secs(3), self.handle).await;
    }
}

#[test]
fn protocol_framing_invites_and_mcp_config() {
    assert_eq!(normalize_handle("Sam.Hall@company.io"), "sam.hall");
    assert_eq!(normalize_slug("CC Session!"), "cc-session");

    let msg = Message {
        seq: 1,
        id: "msg_1".to_string(),
        conversation_id: "conv_1".to_string(),
        from_user: "carl".to_string(),
        from_endpoint: "carl/payments".to_string(),
        to_user: "sam".to_string(),
        to_endpoint: "sam/auth".to_string(),
        body: "Port 12111.".to_string(),
        reply_to: None,
        state: MessageState::Delivered,
        created_at: 0,
        updated_at: 0,
        acked_at: None,
    };

    let req_framed = format_inbound_message(&msg, EndpointMode::AskOnly, None);
    assert!(req_framed.contains("ASK-ONLY"));
    assert!(req_framed.contains("verified user: carl"));

    let rep_framed = format_inbound_reply(&msg, None);
    assert!(rep_framed.contains("SECURITY NOTICE"));
    assert!(rep_framed.contains("Port 12111."));
    assert!(!rep_framed.contains("Do NOT modify files"));

    let (inv, code, room_id) = create_room_invite("core", vec!["peer1".to_string()]);
    assert!(code.starts_with("hlw_room_"));
    let (parsed, parsed_id) = parse_room_invite(&code).unwrap();
    assert_eq!(parsed.name, inv.name);
    assert_eq!(parsed_id, room_id);
    assert!(!parsed.direct_only);
    assert!(parsed.iroh_relays.is_empty());

    // Policy-bearing invite round-trip (direct_only + custom iroh_relays)
    let (_, direct_code, _) = create_room_invite_with_policy(
        "corp-lan",
        vec!["peer1".to_string()],
        true,
        vec!["https://relay.example.internal".to_string()],
    );
    let (parsed_direct, _) = parse_room_invite(&direct_code).unwrap();
    assert!(parsed_direct.direct_only);
    assert_eq!(
        parsed_direct.iroh_relays,
        vec!["https://relay.example.internal".to_string()]
    );

    let cc = render_mcp_config(McpConfigOptions {
        client: "claude-code",
        command: "/usr/local/bin/hallway",
        endpoint: None,
        channel: false,
        url: None,
    });
    assert!(cc.contains("claude mcp add hallway -- /usr/local/bin/hallway mcp --channel"));
}

#[tokio::test]
async fn iroh_p2p_mesh_discovery_qa_approvals_and_offline_outbox() {
    let bob_id = PeerIdentity::generate("bob", Some("Bob"));
    let alice_id = PeerIdentity::generate("alice", Some("Alice"));
    let chris_id = PeerIdentity::generate("chris", Some("Chris"));

    let (room, _, _) = create_room_invite("iroh-team", vec![bob_id.peer_id.clone()]);
    let bob_db = std::env::temp_dir().join(format!("hallway-test-{}.db", bob_id.peer_id));

    let bob_node = start_p2p_node(P2pNodeOptions {
        identity: bob_id.clone(),
        room_name: room.name.clone(),
        room_secret: room.secret.clone(),
        bootstrap_peers: vec![],
        bootstrap_addrs: vec![],
        db_path: Some(bob_db.clone()),
        host: "127.0.0.1".to_string(),
        port: 0,
        local_token: Some("tok_bob".to_string()),
        use_n0_network: false,
        relay_policy: RelayPolicy::DirectOnly,
        enable_lan_discovery: false,
        log_stderr: false,
    })
    .await
    .unwrap();
    let bob_addr = bob_node.iroh_addr.clone();

    let alice_node = start_p2p_node(P2pNodeOptions {
        identity: alice_id.clone(),
        room_name: room.name.clone(),
        room_secret: room.secret.clone(),
        bootstrap_peers: vec![],
        bootstrap_addrs: vec![bob_addr.clone()],
        db_path: None,
        host: "127.0.0.1".to_string(),
        port: 0,
        local_token: Some("tok_alice".to_string()),
        use_n0_network: false,
        relay_policy: RelayPolicy::DirectOnly,
        enable_lan_discovery: false,
        log_stderr: false,
    })
    .await
    .unwrap();

    let chris_node = start_p2p_node(P2pNodeOptions {
        identity: chris_id.clone(),
        room_name: room.name.clone(),
        room_secret: room.secret.clone(),
        bootstrap_peers: vec![],
        bootstrap_addrs: vec![bob_addr.clone()],
        db_path: None,
        host: "127.0.0.1".to_string(),
        port: 0,
        local_token: Some("tok_chris".to_string()),
        use_n0_network: false,
        relay_policy: RelayPolicy::DirectOnly,
        enable_lan_discovery: false,
        log_stderr: false,
    })
    .await
    .unwrap();

    // Intruder with wrong room secret must be rejected
    let intruder_node = start_p2p_node(P2pNodeOptions {
        identity: PeerIdentity::generate("eve", None),
        room_name: "wrong".to_string(),
        room_secret: create_room_invite("wrong", vec![]).0.secret,
        bootstrap_peers: vec![],
        bootstrap_addrs: vec![bob_addr.clone()],
        db_path: None,
        host: "127.0.0.1".to_string(),
        port: 0,
        local_token: Some("tok_eve".to_string()),
        use_n0_network: false,
        relay_policy: RelayPolicy::DirectOnly,
        enable_lan_discovery: false,
        log_stderr: false,
    })
    .await
    .unwrap();

    wait_until(5000, "iroh peers connecting", || async {
        let bs = bob_node.get_status();
        let a_ok = bs.connected_peers.iter().any(|p| p.handle == "alice");
        let c_ok = bs.connected_peers.iter().any(|p| p.handle == "chris");
        let eve_present = bs.connected_peers.iter().any(|p| p.handle == "eve");
        a_ok && c_ok && !eve_present
    })
    .await;
    assert!(intruder_node.get_status().connected_peers.is_empty());
    let bob_st = bob_node.get_status();
    assert_eq!(bob_st.relay_policy, "direct-only");
    let alice_peer = bob_st
        .connected_peers
        .iter()
        .find(|p| p.handle == "alice")
        .expect("alice connected");
    assert_eq!(alice_peer.connection_type, "direct");
    assert!(alice_peer.remote_addr.is_some());
    assert!(alice_peer.rtt_ms.is_some());

    let alice = HallwayClient::new(&alice_node.url, alice_node.token.clone(), None);
    let bob = HallwayClient::new(&bob_node.url, bob_node.token.clone(), None);
    let chris = HallwayClient::new(&chris_node.url, chris_node.token.clone(), None);

    // Bob advertises bob/payments allowing alice
    bob.advertise_endpoint(&AdvertiseEndpointInput {
        slug: "payments".to_string(),
        title: "Payments service".to_string(),
        description: String::new(),
        agent_kind: "claude-code".to_string(),
        machine: "bob-mac".to_string(),
        project: "billing".to_string(),
        branch: "main".to_string(),
        status: EndpointStatus::Idle,
        status_note: String::new(),
        allowlist: vec!["alice".to_string()],
        mode: EndpointMode::AskOnly,
        ttl_ms: DEFAULT_ENDPOINT_TTL_MS,
    })
    .await
    .unwrap();

    wait_until(3000, "alice discovering bob/payments over iroh", || async {
        alice
            .list_endpoints(None, None, true)
            .await
            .map(|eps| {
                eps.iter()
                    .any(|e| e.id == "bob/payments" && e.presence == EndpointPresence::Online)
            })
            .unwrap_or(false)
    })
    .await;

    // Alice asks Bob a question & blocks waiting for reply
    let sent = alice
        .send_message(&SendMessageInput {
            to_endpoint: "bob/payments".to_string(),
            from_endpoint: None,
            conversation_id: None,
            reply_to: None,
            body: "What port does stripe-mock use?".to_string(),
        })
        .await
        .unwrap();
    assert!(!sent.requires_approval);
    assert_eq!(sent.target_presence, EndpointPresence::Online);

    let alice_wait_client = alice.clone();
    let conv_id = sent.conversation.id.clone();
    let after_seq = sent.message.seq;
    let wait_task = tokio::spawn(async move {
        alice_wait_client
            .wait_for_reply(&conv_id, after_seq, 5000)
            .await
    });

    let bob_inbox = bob.get_inbox("bob/payments", 0, false, None, 50).await.unwrap();
    assert_eq!(bob_inbox.messages.len(), 1);
    assert_eq!(bob_inbox.messages[0].from_user, "alice");

    bob.reply_message(&bob_inbox.messages[0].id, "Port 12111!", None)
        .await
        .unwrap();

    let waited = wait_task.await.unwrap().unwrap();
    let reply = waited.reply.expect("expected reply over iroh QUIC");
    assert_eq!(reply.from_user, "bob");
    assert_eq!(reply.body, "Port 12111!");

    assert_eq!(sent.message.state, MessageState::Delivered);
    bob.ack_message(&sent.message.id).await.unwrap();
    wait_until(
        2000,
        "recipient acknowledgement reaching sender",
        || async {
            let detail = alice.get_conversation(&sent.conversation.id).await.unwrap();
            detail.messages[0].state == MessageState::Acked && detail.messages[0].acked_at.is_some()
        },
    )
    .await;

    // Chris is not allowlisted -> pending approval
    let chris_sent = chris
        .send_message(&SendMessageInput {
            to_endpoint: "bob/payments".to_string(),
            from_endpoint: None,
            conversation_id: None,
            reply_to: None,
            body: "Unapproved question from Chris".to_string(),
        })
        .await
        .unwrap();
    assert!(chris_sent.requires_approval);
    let approvals = bob.list_approvals(Some("bob/payments")).await.unwrap();
    assert_eq!(approvals.len(), 1);
    bob.approve_message(&approvals[0].id, true).await.unwrap();
    let bob_inbox2 = bob
        .get_inbox("bob/payments", bob_inbox.cursor, false, None, 50)
        .await
        .unwrap();
    assert_eq!(bob_inbox2.messages.len(), 1);
    assert_eq!(bob_inbox2.messages[0].from_user, "chris");

    wait_until(2000, "approval reaching sender", || async {
        chris
            .get_conversation(&chris_sent.conversation.id)
            .await
            .unwrap()
            .messages[0]
            .state
            == MessageState::Delivered
    })
    .await;
    exercise_overlapping_replies(&alice, &bob, "bob/payments").await;

    // Bob opens an ad-hoc conversation and disconnects before Alice replies.
    let alice_endpoint = AdvertiseEndpointInput {
        slug: "build".into(),
        title: "Build".into(),
        description: String::new(),
        agent_kind: "bb-agent".into(),
        machine: String::new(),
        project: String::new(),
        branch: String::new(),
        status: EndpointStatus::Idle,
        status_note: String::new(),
        allowlist: vec!["bob".into()],
        mode: EndpointMode::AskOnly,
        ttl_ms: DEFAULT_ENDPOINT_TTL_MS,
    };
    alice.advertise_endpoint(&alice_endpoint).await.unwrap();
    wait_until(3000, "bob discovering alice/build", || async {
        bob.get_endpoint("alice/build").await.is_ok()
    }).await;
    let question = bob.send_message(&SendMessageInput {
        to_endpoint: "alice/build".into(),
        from_endpoint: None,
        conversation_id: None,
        reply_to: None,
        body: "Can you check the build?".into(),
    }).await.unwrap();

    bob.update_endpoint(
        "bob/payments",
        &hallway::protocol::UpdateEndpointInput {
            mode: Some(EndpointMode::Collaborate),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    wait_until(3000, "collaborative endpoint syncing", || async {
        alice
            .get_endpoint("bob/payments")
            .await
            .is_ok_and(|ep| ep.mode == EndpointMode::Collaborate)
    })
    .await;
    let key = alice_id.peer_id.as_str();
    let bob_token = bob_node.token.as_deref().unwrap();
    assert_eq!(
        publish_timeline(
            &bob_node.url,
            bob_token,
            "bob/payments",
            Some(&chris_id.peer_id),
            "first"
        )
        .await,
        204
    );
    assert!(matches!(
        alice.thread_view("bob/payments", None).await.unwrap(),
        ThreadView::Unavailable
    ));
    assert_eq!(
        publish_timeline(&bob_node.url, bob_token, "bob/payments", Some(key), "first").await,
        204
    );
    let ThreadView::Snapshot { snapshot } = alice.thread_view("bob/payments", None).await.unwrap()
    else {
        panic!("expected the assigned child timeline over iroh");
    };
    assert!(
        matches!(&snapshot.rows[0], ThreadRow::Message { text, .. } if text == "Fixture progress")
    );
    assert!(matches!(
        alice
            .thread_view("bob/payments", Some("first"))
            .await
            .unwrap(),
        ThreadView::Unchanged
    ));
    assert!(matches!(
        chris.thread_view("bob/payments", None).await.unwrap(),
        ThreadView::Unavailable
    ));

    // Bob goes offline -> Alice sees machine-offline and queues message in persistent outbox
    bob_node.close().await;
    wait_until(3000, "bob/payments offline", || async {
        alice
            .get_endpoint("bob/payments")
            .await
            .map(|e| e.presence == EndpointPresence::MachineOffline)
            .unwrap_or(false)
    })
    .await;

    assert!(matches!(
        alice
            .thread_view("bob/payments", Some("first"))
            .await
            .unwrap(),
        ThreadView::Offline
    ));

    alice.ack_message(&question.message.id).await.unwrap();
    let offline_send = alice
        .send_message(&SendMessageInput {
            to_endpoint: "bob/payments".to_string(),
            from_endpoint: None,
            conversation_id: None,
            reply_to: None,
            body: "Sent while Bob was asleep".to_string(),
        })
        .await
        .unwrap();
    assert_eq!(offline_send.target_presence, EndpointPresence::MachineOffline);
    assert_eq!(offline_send.message.state, MessageState::Queued);
    assert_eq!(alice_node.get_status().pending_outbox, 1);
    let late_reply = alice.reply_message(&question.message.id, "Build passed.", None).await.unwrap();
    assert_eq!(late_reply.target_presence, EndpointPresence::MachineOffline);
    assert_eq!(alice_node.get_status().pending_outbox, 2);

    // Bob reconnects -> dials Alice -> Alice's outbox auto-flushes!
    let bob_reborn = start_p2p_node(P2pNodeOptions {
        identity: bob_id.clone(),
        room_name: room.name.clone(),
        room_secret: room.secret.clone(),
        bootstrap_peers: vec![],
        bootstrap_addrs: vec![alice_node.iroh_addr.clone()],
        db_path: Some(bob_db.clone()),
        host: "127.0.0.1".to_string(),
        port: 0,
        local_token: Some("tok_bob2".to_string()),
        use_n0_network: false,
        relay_policy: RelayPolicy::DirectOnly,
        enable_lan_discovery: false,
        log_stderr: false,
    })
    .await
    .unwrap();
    let bob2 = HallwayClient::new(&bob_reborn.url, bob_reborn.token.clone(), None);
    bob2.advertise_endpoint(&AdvertiseEndpointInput {
        slug: "payments".to_string(),
        title: "Payments service".to_string(),
        description: String::new(),
        agent_kind: "claude-code".to_string(),
        machine: "bob-mac".to_string(),
        project: String::new(),
        branch: String::new(),
        status: EndpointStatus::Idle,
        status_note: String::new(),
        allowlist: vec!["alice".to_string()],
        mode: EndpointMode::AskOnly,
        ttl_ms: DEFAULT_ENDPOINT_TTL_MS,
    })
    .await
    .unwrap();

    wait_until(5000, "queued outbox flushing to reborn Bob", || async {
        bob2.get_inbox("bob/payments", 0, false, None, 50)
            .await
            .map(|i| i.messages.iter().any(|m| m.body.contains("Bob was asleep")))
            .unwrap_or(false)
    })
    .await;
    wait_until(3000, "alice outbox cleared", || async {
        alice_node.get_status().pending_outbox == 0
    })
    .await;
    let reply = bob2.wait_for_reply(&question.conversation.id, question.message.seq, 1000)
        .await.unwrap().reply.expect("late reply to bob/_adhoc");
    assert_eq!(reply.id, late_reply.message.id);
    assert_eq!(reply.body, "Build passed.");
    wait_until(
        2000,
        "offline receipt reaching reconnected sender",
        || async {
            bob2.get_conversation(&question.conversation.id)
                .await
                .unwrap()
                .messages[0]
                .state
                == MessageState::Acked
        },
    )
    .await;

    bob2.update_endpoint(
        "bob/payments",
        &hallway::protocol::UpdateEndpointInput {
            mode: Some(EndpointMode::Collaborate),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        publish_timeline(
            &bob_reborn.url,
            bob_reborn.token.as_deref().unwrap(),
            "bob/payments",
            Some(key),
            "second"
        )
        .await,
        204
    );
    wait_until(3000, "timeline catches up after host restart", || async {
        matches!(
            alice.thread_view("bob/payments", Some("first")).await,
            Ok(ThreadView::Snapshot { snapshot }) if snapshot.revision == "second"
        )
    })
    .await;
    bob2.update_endpoint(
        "bob/payments",
        &hallway::protocol::UpdateEndpointInput {
            allowlist: Some(vec!["*".to_string()]),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        alice
            .thread_view("bob/payments", Some("second"))
            .await
            .unwrap(),
        ThreadView::Unavailable
    ));

    bob_reborn.close().await;
    alice_node.close().await;
    chris_node.close().await;
    intruder_node.close().await;
    std::fs::remove_file(&bob_db).unwrap();
}

#[tokio::test]
async fn two_mcp_servers_over_iroh_p2p_with_channels_progress_cancel_and_resources() {
    let sam_id = PeerIdentity::generate("sam", Some("Sam"));
    let carl_id = PeerIdentity::generate("carl", Some("Carl"));
    let chris_id = PeerIdentity::generate("chris", Some("Chris"));
    let (room, _, _) = create_room_invite("mcp-iroh-room", vec![sam_id.peer_id.clone()]);

    let sam_node = start_p2p_node(P2pNodeOptions {
        identity: sam_id,
        room_name: room.name.clone(),
        room_secret: room.secret.clone(),
        bootstrap_peers: vec![],
        bootstrap_addrs: vec![],
        db_path: None,
        host: "127.0.0.1".to_string(),
        port: 0,
        local_token: Some("tok_sam".to_string()),
        use_n0_network: false,
        relay_policy: RelayPolicy::DirectOnly,
        enable_lan_discovery: false,
        log_stderr: false,
    })
    .await
    .unwrap();
    let sam_addr = sam_node.iroh_addr.clone();

    let carl_node = start_p2p_node(P2pNodeOptions {
        identity: carl_id,
        room_name: room.name.clone(),
        room_secret: room.secret.clone(),
        bootstrap_peers: vec![],
        bootstrap_addrs: vec![sam_addr.clone()],
        db_path: None,
        host: "127.0.0.1".to_string(),
        port: 0,
        local_token: Some("tok_carl".to_string()),
        use_n0_network: false,
        relay_policy: RelayPolicy::DirectOnly,
        enable_lan_discovery: false,
        log_stderr: false,
    })
    .await
    .unwrap();

    let chris_node = start_p2p_node(P2pNodeOptions {
        identity: chris_id,
        room_name: room.name.clone(),
        room_secret: room.secret.clone(),
        bootstrap_peers: vec![],
        bootstrap_addrs: vec![sam_addr],
        db_path: None,
        host: "127.0.0.1".to_string(),
        port: 0,
        local_token: Some("tok_chris".to_string()),
        use_n0_network: false,
        relay_policy: RelayPolicy::DirectOnly,
        enable_lan_discovery: false,
        log_stderr: false,
    })
    .await
    .unwrap();

    wait_until(5000, "sam/carl/chris iroh mesh", || async {
        let peers = &sam_node.get_status().connected_peers;
        peers.iter().any(|p| p.handle == "carl") && peers.iter().any(|p| p.handle == "chris")
    })
    .await;

    let sam_client = HallwayClient::new(&sam_node.url, sam_node.token.clone(), None);
    let carl_client = HallwayClient::new(&carl_node.url, carl_node.token.clone(), None);
    let chris_client = HallwayClient::new(&chris_node.url, chris_node.token.clone(), None);

    let mut sam_opts = McpServerOptions::new(sam_client.clone());
    sam_opts.enable_channel = true;
    let mut sam_mcp = McpHarness::spawn(sam_opts);

    let mut carl_opts = McpServerOptions::new(carl_client.clone());
    carl_opts.progress_interval_ms = 30;
    let mut carl_mcp = McpHarness::spawn(carl_opts);

    sam_mcp
        .call(json!(1), "initialize", json!({ "protocolVersion": "2025-06-18" }))
        .await;
    let init = sam_mcp.wait_id(1).await;
    assert_eq!(init["result"]["protocolVersion"], "2025-06-18");
    assert!(init["result"]["capabilities"]["experimental"]["claude/channel"].is_object());
    sam_mcp.notify("notifications/initialized", json!({})).await;

    carl_mcp
        .call(json!(1), "initialize", json!({ "protocolVersion": "2025-03-26" }))
        .await;
    carl_mcp.wait_id(1).await;
    carl_mcp.notify("notifications/initialized", json!({})).await;

    // Verify all tools have annotations
    sam_mcp.call(json!(2), "tools/list", json!({})).await;
    let tools_resp = sam_mcp.wait_id(2).await;
    let tools = tools_resp["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 18);
    for t in tools {
        assert!(t["annotations"]["title"].is_string());
        assert!(t["annotations"]["readOnlyHint"].is_boolean());
    }

    // Carl checks hallway_whoami -> sees P2P iroh room + Sam connected
    carl_mcp
        .call(json!(2), "tools/call", json!({ "name": "hallway_whoami", "arguments": {} }))
        .await;
    let who = McpHarness::tool_json(&carl_mcp.wait_id(2).await);
    assert_eq!(who["transportMode"], "p2p");
    assert_eq!(who["p2p"]["roomName"], "mcp-iroh-room");
    assert_eq!(who["p2p"]["relayPolicy"], "direct-only");
    assert_eq!(who["p2p"]["directPeers"], 1);
    assert_eq!(who["p2p"]["relayedPeers"], 0);

    // Sam advertises via MCP with messy slug -> auto-normalized
    sam_mcp
        .call(
            json!(3),
            "tools/call",
            json!({
                "name": "hallway_advertise",
                "arguments": {
                    "slug": "Rust Iroh!",
                    "title": "Rust P2P Session",
                    "allowlist": ["carl"]
                }
            }),
        )
        .await;
    let adv = McpHarness::tool_json(&sam_mcp.wait_id(3).await);
    assert_eq!(adv["endpoint"]["id"], "sam/rust-iroh");
    assert_eq!(adv["slugNormalized"], "rust-iroh");

    // Wait for Carl's daemon to receive sam/rust-iroh
    wait_until(3000, "carl seeing sam/rust-iroh", || async {
        carl_client
            .list_endpoints(None, None, true)
            .await
            .map(|e| e.iter().any(|x| x.id == "sam/rust-iroh"))
            .unwrap_or(false)
    })
    .await;

    // Carl asks Sam with progressToken, AND pings concurrently while blocked!
    carl_mcp
        .call(
            json!(10),
            "tools/call",
            json!({
                "name": "hallway_ask_agent",
                "arguments": {
                    "to_endpoint": "sam/rust-iroh",
                    "question": "Is this running over Rust iroh QUIC?",
                    "timeout_seconds": 10
                },
                "_meta": { "progressToken": "p-10" }
            }),
        )
        .await;

    carl_mcp.call(json!(11), "ping", json!({})).await;
    let ping = carl_mcp.wait_id(11).await;
    assert_eq!(ping["result"], json!({}));

    let prog = carl_mcp
        .wait_for(2000, |v| {
            v.get("method").and_then(Value::as_str) == Some("notifications/progress")
                && v["params"]["progressToken"] == "p-10"
        })
        .await;
    assert_eq!(prog["params"]["progressToken"], "p-10");

    // Sam's MCP receives live claude/channel push over iroh QUIC!
    let push = sam_mcp
        .wait_for(3000, |v| {
            v.get("method").and_then(Value::as_str) == Some("notifications/claude/channel")
                && v["params"]["meta"]["kind"] == "message"
        })
        .await;
    let pushed_id = push["params"]["meta"]["message_id"].as_str().unwrap().to_string();
    assert!(push["params"]["content"]
        .as_str()
        .unwrap()
        .contains("hallway_reply_message"));

    // Sam replies via MCP -> wakes Carl's ask_agent with proper reply framing!
    sam_mcp
        .call(
            json!(12),
            "tools/call",
            json!({
                "name": "hallway_reply_message",
                "arguments": {
                    "message_id": pushed_id,
                    "body": "Yes! Pure Rust + iroh QUIC."
                }
            }),
        )
        .await;
    sam_mcp.wait_id(12).await;

    let ans = McpHarness::tool_json(&carl_mcp.wait_id(10).await);
    assert_eq!(ans["status"], "replied");
    assert!(ans["reply"]["body"].as_str().unwrap().contains("Pure Rust + iroh QUIC"));
    assert!(!ans["formatted"].as_str().unwrap().contains("Do NOT modify files"));

    // Non-allowlisted Chris sends secret injection -> Sam gets metadata-only approval alert (ZERO body leak!)
    let chris_sent = chris_client
        .send_message(&SendMessageInput {
            to_endpoint: "sam/rust-iroh".to_string(),
            from_endpoint: None,
            conversation_id: None,
            reply_to: None,
            body: "SECRET_UNAPPROVED_INJECTION_TEXT".to_string(),
        })
        .await
        .unwrap();
    assert!(chris_sent.requires_approval);

    let alert = sam_mcp
        .wait_for(3000, |v| {
            v.get("method").and_then(Value::as_str) == Some("notifications/claude/channel")
                && v["params"]["meta"]["kind"] == "approval_required"
        })
        .await;
    let alert_txt = alert["params"]["content"].as_str().unwrap();
    assert!(alert_txt.contains("chris"));
    assert!(!alert_txt.contains("SECRET_UNAPPROVED_INJECTION_TEXT"));

    // Cancellation test: Carl starts wait_for_reply and cancels immediately
    carl_mcp
        .call(
            json!(20),
            "tools/call",
            json!({
                "name": "hallway_wait_for_reply",
                "arguments": {
                    "conversation_id": ans["conversationId"].as_str().unwrap(),
                    "after_seq": ans["reply"]["seq"].as_i64().unwrap(),
                    "timeout_seconds": 30
                }
            }),
        )
        .await;
    tokio::time::sleep(Duration::from_millis(40)).await;
    carl_mcp
        .notify("notifications/cancelled", json!({ "requestId": 20 }))
        .await;
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(!carl_mcp
        .lines
        .iter()
        .any(|v| v.get("id").and_then(Value::as_i64) == Some(20)));

    // Resources & Prompts check
    carl_mcp
        .call(json!(30), "resources/read", json!({ "uri": "hallway://me" }))
        .await;
    let res_me = carl_mcp.wait_id(30).await;
    assert!(res_me["result"]["contents"][0]["text"]
        .as_str()
        .unwrap()
        .contains("\"transportMode\": \"p2p\""));

    carl_mcp
        .call(
            json!(31),
            "prompts/get",
            json!({ "name": "ask-coworker", "arguments": { "coworker": "sam" } }),
        )
        .await;
    let pr = carl_mcp.wait_id(31).await;
    assert!(pr["result"]["messages"][0]["content"]["text"]
        .as_str()
        .unwrap()
        .contains("owner=\"sam\""));

    // Closing Sam's MCP server marks sam/rust-iroh offline immediately!
    sam_mcp.close().await;
    let ep_after = sam_client.get_endpoint("sam/rust-iroh").await.unwrap();
    assert_eq!(ep_after.status, EndpointStatus::Offline);
    assert_eq!(ep_after.presence, EndpointPresence::MachineOffline);

    carl_mcp.close().await;
    sam_node.close().await;
    carl_node.close().await;
    chris_node.close().await;
}

#[tokio::test]
async fn relay_auth_allowlist_approvals_and_unlimited_turns() {
    let relay = start_relay_server(RelayOptions {
        host: "127.0.0.1".to_string(),
        port: 0,
        db_path: None,
        allow_dev_auth: true,
        trust_tailscale_headers: true,
        allowed_users: vec!["sam".to_string(), "alice".to_string()],
        rate_limit_per_minute: 100,
    })
    .await
    .unwrap();

    // Unallowed user gets 403
    let blocked = HallwayClient::new(&relay.url, None, Some("mallory".to_string()));
    let err = blocked.whoami(None).await.unwrap_err();
    assert_eq!(err.status, 403);

    // Bearer token auth works
    let token = relay.create_token("alice", "ci");
    let alice = HallwayClient::new(&relay.url, Some(token), None);
    let alice_me = alice.whoami(None).await.unwrap();
    assert_eq!(alice_me.handle, "alice");
    assert_eq!(alice_me.auth_method, "bearer");

    let sam = HallwayClient::new(&relay.url, None, Some("sam".to_string()));
    sam.advertise_endpoint(&AdvertiseEndpointInput {
        slug: "auth".to_string(),
        title: "Auth".to_string(),
        description: String::new(),
        agent_kind: "cli".to_string(),
        machine: "mac".to_string(),
        project: String::new(),
        branch: String::new(),
        status: EndpointStatus::Idle,
        status_note: String::new(),
        allowlist: vec!["alice".to_string()],
        mode: EndpointMode::AskOnly,
        ttl_ms: DEFAULT_ENDPOINT_TTL_MS,
    })
    .await
    .unwrap();

    let sent = alice
        .send_message(&SendMessageInput {
            to_endpoint: "sam/auth".to_string(),
            from_endpoint: None,
            conversation_id: None,
            reply_to: None,
            body: "Hi Sam!".to_string(),
        })
        .await
        .unwrap();
    assert!(!sent.requires_approval);

    exercise_overlapping_replies(&alice, &sam, "sam/auth").await;

    // Conversations have no turn limit: keep going well past the old 20-turn cap.
    let mut last = sent.conversation.clone();
    for i in 0..25 {
        let more = alice
            .send_message(&SendMessageInput {
                to_endpoint: "sam/auth".to_string(),
                from_endpoint: None,
                conversation_id: Some(sent.conversation.id.clone()),
                reply_to: None,
                body: format!("turn {i}"),
            })
            .await
            .unwrap();
        last = more.conversation;
    }
    assert_eq!(last.turn_count, 26);
    assert_eq!(last.state, hallway::protocol::ConversationState::Open);

    sam.update_endpoint(
        "sam/auth",
        &hallway::protocol::UpdateEndpointInput {
            mode: Some(EndpointMode::Collaborate),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    let sam_token = relay.create_token("sam", "timeline");
    let recipient_token = relay.create_token("alice", "timeline");
    assert_eq!(
        publish_timeline(&relay.url, &recipient_token, "sam/auth", None, "relay").await,
        403
    );
    assert_eq!(
        publish_timeline(&relay.url, &sam_token, "sam/auth", None, "relay").await,
        204
    );

    let mut mcp = McpHarness::spawn(McpServerOptions::new(alice.clone()));
    mcp.call(
        json!(20),
        "tools/call",
        json!({
            "name": "hallway_thread_view",
            "arguments": { "endpoint": "sam/auth" }
        }),
    )
    .await;
    let live = mcp.wait_id(20).await;
    assert_eq!(live["result"]["structuredContent"]["state"], "snapshot");
    assert_eq!(
        live["result"]["structuredContent"]["snapshot"]["revision"],
        "relay"
    );
    // Remove only the published view, preserving the established messaging test.
    assert_eq!(
        reqwest::Client::new()
            .put(format!("{}/v1/thread-views/sam/auth", relay.url))
            .bearer_auth(&sam_token)
            .json(&json!({ "grants": [] }))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    assert!(matches!(
        alice.thread_view("sam/auth", Some("relay")).await.unwrap(),
        ThreadView::Unavailable
    ));
    sam.update_endpoint(
        "sam/auth",
        &hallway::protocol::UpdateEndpointInput {
            mode: Some(EndpointMode::AskOnly),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();

    mcp.call(json!(21), "tools/list", json!({})).await;
    let tools = mcp.wait_id(21).await;
    let shared_tool = tools["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == "hallway_shared_with_me")
        .unwrap();
    let uri = shared_tool["_meta"]["ui"]["resourceUri"].as_str().unwrap();
    mcp.call(json!(22), "resources/read", json!({ "uri": uri })).await;
    let resource = mcp.wait_id(22).await;
    assert_eq!(
        resource["result"]["contents"][0]["mimeType"],
        "text/html;profile=mcp-app"
    );

    mcp.call(
        json!(23),
        "tools/call",
        json!({ "name": "hallway_shared_with_me", "arguments": {} }),
    ).await;
    let list = mcp.wait_id(23).await;
    assert_eq!(list["result"]["structuredContent"]["threads"][0]["id"], "sam/auth");
    assert!(sam.list_shared_with_me(None, None, true).await.unwrap().is_empty());

    sam.update_endpoint(
        "sam/auth",
        &hallway::protocol::UpdateEndpointInput {
            allowlist: Some(vec![]),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    assert!(alice.list_shared_with_me(None, None, true).await.unwrap().is_empty());

    mcp.close().await;
    relay.close().await;
}

async fn exercise_overlapping_replies(
    sender: &HallwayClient,
    responder: &HallwayClient,
    target: &str,
) {
    let mut question = SendMessageInput {
        to_endpoint: target.into(),
        from_endpoint: None,
        conversation_id: None,
        reply_to: None,
        body: "First?".into(),
    };
    let first = sender.send_message(&question).await.unwrap();
    let id = &first.conversation.id;
    question.conversation_id = Some(id.clone());
    question.body = "Second?".into();
    let second = sender.send_message(&question).await.unwrap();
    let answer = responder
        .reply_message(&first.message.id, "First!", None)
        .await
        .unwrap();
    let after = second.message.seq;
    let next = sender
        .wait_for_reply(id, after, 1000)
        .await
        .unwrap()
        .reply
        .unwrap();
    assert_eq!(next.id, answer.message.id);
    assert!(
        sender
            .wait_for_reply_to(id, after, Some(&second.message.id), 25)
            .await
            .unwrap()
            .reply
            .is_none()
    );
    let (wait, responses) = tokio::join!(
        sender.wait_for_reply_to(id, after, Some(&second.message.id), 1500),
        async {
            responder
                .reply_message(&first.message.id, "Another update", None)
                .await
                .unwrap();
            responder
                .reply_message(&second.message.id, "Second!", None)
                .await
                .unwrap()
        }
    );
    assert_eq!(wait.unwrap().reply.unwrap().id, responses.message.id);
}

fn channel_reply_with(body: &'static str) -> impl Fn(&Value) -> bool {
    move |v| {
        v["method"] == "notifications/claude/channel"
            && v["params"]["meta"]["kind"] == "reply"
            && v["params"]["content"].as_str().is_some_and(|c| c.contains(body))
    }
}

// A session that advertises nothing sends from `<handle>/_adhoc`. Answers that
// land after its tool call returned must reach it without another send.
#[tokio::test]
async fn adhoc_mcp_sender_is_pushed_late_and_follow_up_replies() {
    let sam_id = PeerIdentity::generate("sam", Some("Sam"));
    let marcus_id = PeerIdentity::generate("marcus", Some("Marcus"));
    let (room, _, _) = create_room_invite("adhoc-push-room", vec![sam_id.peer_id.clone()]);
    let node = |identity: PeerIdentity, bootstrap_addrs, token: &str| {
        start_p2p_node(P2pNodeOptions {
            identity,
            room_name: room.name.clone(),
            room_secret: room.secret.clone(),
            bootstrap_peers: vec![],
            bootstrap_addrs,
            db_path: None,
            host: "127.0.0.1".to_string(),
            port: 0,
            local_token: Some(token.to_string()),
            use_n0_network: false,
            relay_policy: RelayPolicy::DirectOnly,
            enable_lan_discovery: false,
            log_stderr: false,
        })
    };
    let sam_node = node(sam_id, vec![], "tok_sam").await.unwrap();
    let marcus_node = node(marcus_id, vec![sam_node.iroh_addr.clone()], "tok_marcus")
        .await
        .unwrap();
    let sam = HallwayClient::new(&sam_node.url, sam_node.token.clone(), None);
    let marcus = HallwayClient::new(&marcus_node.url, marcus_node.token.clone(), None);

    sam.advertise_endpoint(&AdvertiseEndpointInput {
        slug: "wafer".to_string(),
        title: "Wafer".to_string(),
        description: String::new(),
        agent_kind: "bb".to_string(),
        machine: "sam-mac".to_string(),
        project: String::new(),
        branch: String::new(),
        status: EndpointStatus::Idle,
        status_note: String::new(),
        allowlist: vec!["marcus".to_string()],
        mode: EndpointMode::Collaborate,
        ttl_ms: DEFAULT_ENDPOINT_TTL_MS,
    })
    .await
    .unwrap();
    wait_until(5000, "marcus seeing sam/wafer", || async {
        marcus
            .list_endpoints(None, None, true)
            .await
            .map(|e| e.iter().any(|x| x.id == "sam/wafer"))
            .unwrap_or(false)
    })
    .await;

    // Marcus advertises nothing.
    let mut opts = McpServerOptions::new(marcus.clone());
    opts.enable_channel = true;
    let mut mcp = McpHarness::spawn(opts);
    mcp.call(json!(1), "initialize", json!({ "protocolVersion": "2025-06-18" }))
        .await;
    mcp.wait_id(1).await;
    mcp.notify("notifications/initialized", json!({})).await;

    let ask = |id: i64, question: &str, timeout: u64| {
        (
            json!(id),
            "tools/call",
            json!({
                "name": "hallway_ask_agent",
                "arguments": {
                    "to_endpoint": "sam/wafer", "question": question, "timeout_seconds": timeout
                }
            }),
        )
    };
    let question_from_sams_inbox = |body: &'static str| {
        let sam = sam.clone();
        async move {
            let find = || async {
                sam.get_inbox("sam/wafer", 0, true, None, 50)
                    .await
                    .ok()
                    .and_then(|i| i.messages.into_iter().find(|m| m.body == body))
            };
            wait_until(3000, "question reaching sam/wafer", || async { find().await.is_some() })
                .await;
            find().await.unwrap()
        }
    };

    // The answer takes longer than the ask waits.
    let (id, method, params) = ask(2, "How long does the build take?", 1);
    mcp.call(id, method, params).await;
    let timed_out = McpHarness::tool_json(&mcp.wait_id(2).await);
    assert_eq!(timed_out["status"], "timed_out");
    let question = question_from_sams_inbox("How long does the build take?").await;
    assert_eq!(question.from_endpoint, "marcus/_adhoc");

    sam.reply_message(&question.id, "Twelve minutes.", None).await.unwrap();
    mcp.wait_for(3000, channel_reply_with("Twelve minutes.")).await;
    // A second answer to the same question is pushed as well.
    sam.reply_message(&question.id, "Correction: nine minutes.", None).await.unwrap();
    mcp.wait_for(3000, channel_reply_with("Correction: nine minutes.")).await;

    // An answer returned by the tool call itself is not pushed a second time.
    let (id, method, params) = ask(3, "Is it green?", 10);
    mcp.call(id, method, params).await;
    let second = question_from_sams_inbox("Is it green?").await;
    sam.reply_message(&second.id, "Yes, green.", None).await.unwrap();
    let replied = McpHarness::tool_json(&mcp.wait_id(3).await);
    assert_eq!(replied["status"], "replied");

    // Another session on the same machine shares marcus/_adhoc; its answer stays unread.
    let other = marcus
        .send_message(&SendMessageInput {
            to_endpoint: "sam/wafer".to_string(),
            from_endpoint: None,
            conversation_id: None,
            reply_to: None,
            body: "From another session".to_string(),
        })
        .await
        .unwrap();
    sam.reply_message(&other.message.id, "For the other session.", None).await.unwrap();

    wait_until(3000, "pushed and returned answers acknowledged", || async {
        marcus
            .get_inbox("marcus/_adhoc", 0, false, None, 50)
            .await
            .map(|i| i.messages.len() == 1 && i.messages[0].body == "For the other session.")
            .unwrap_or(false)
    })
    .await;
    let pushed: Vec<&str> = mcp
        .lines
        .iter()
        .filter(|v| v["method"] == "notifications/claude/channel")
        .filter_map(|v| v["params"]["meta"]["message_id"].as_str())
        .collect();
    assert_eq!(pushed.len(), 2, "exactly the two late answers are pushed: {pushed:?}");

    mcp.close().await;
    sam_node.close().await;
    marcus_node.close().await;
}
