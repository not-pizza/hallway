use std::fmt;
use std::time::Duration;

use futures_util::StreamExt;
use reqwest::Method;
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::delivery::{RequestStatus, operation_id};
use crate::protocol::{
    parse_endpoint_id, AdvertiseEndpointInput, AuditEntry, ConversationDetail,
    Endpoint, EndpointStatus, HealthResponse, InboxResponse, Message, P2pStatus, SendMessageInput,
    SendMessageResult, UpdateEndpointInput, UserInfo, WaitReplyResponse, WakeupEvent,
};

#[derive(Debug, Clone)]
pub struct ClientError {
    pub status: u16,
    pub code: String,
    pub message: String,
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for ClientError {}

#[derive(Debug, Clone)]
pub struct HallwayClient {
    pub base_url: String,
    token: Option<String>,
    dev_user: Option<String>,
    http: reqwest::Client,
}

impl HallwayClient {
    pub fn new(base_url: impl Into<String>, token: Option<String>, dev_user: Option<String>) -> Self {
        let base_url = base_url.into().trim_end_matches('/').to_string();
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .build()
            .expect("reqwest client build");
        Self {
            base_url,
            token,
            dev_user,
            http,
        }
    }

    pub fn token(&self) -> Option<&str> {
        self.token.as_deref()
    }

    fn apply_auth(&self, mut req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if let Some(tok) = &self.token {
            req = req.header("authorization", format!("Bearer {tok}"));
        }
        if let Some(dev) = &self.dev_user {
            req = req.header("x-hallway-dev-user", dev);
        }
        req
    }

    async fn request<T: DeserializeOwned, B: Serialize>(
        &self,
        method: Method,
        path: &str,
        body: Option<&B>,
        timeout: Option<Duration>,
    ) -> Result<T, ClientError> {
        if self.base_url.is_empty() {
            return Err(ClientError {
                status: 0,
                code: "not_configured".to_string(),
                message: "Hallway is not configured yet. Run `hallway room create --name my-team` or `hallway room join <invite-code>` (or set HALLWAY_URL for a relay).".to_string(),
            });
        }
        let url = format!("{}{}", self.base_url, path);
        let mut req = self.http.request(method, &url).header("accept", "application/json");
        req = self.apply_auth(req);
        if let Some(b) = body {
            req = req.json(b);
        }
        if let Some(t) = timeout {
            req = req.timeout(t);
        }

        let res = req.send().await.map_err(|e| ClientError {
            status: 0,
            code: "network_error".to_string(),
            message: format!("Could not reach Hallway at {}: {e}", self.base_url),
        })?;

        let status = res.status().as_u16();
        let text = res.text().await.unwrap_or_default();

        if !(200..300).contains(&status) {
            if let Ok(v) = serde_json::from_str::<Value>(&text) {
                if let Some(err) = v.get("error") {
                    return Err(ClientError {
                        status,
                        code: err
                            .get("code")
                            .and_then(Value::as_str)
                            .unwrap_or("http_error")
                            .to_string(),
                        message: err
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or(&text)
                            .to_string(),
                    });
                }
            }
            return Err(ClientError {
                status,
                code: format!("http_{status}"),
                message: if text.is_empty() {
                    format!("HTTP {status}")
                } else {
                    format!("HTTP {status}: {text}")
                },
            });
        }

        serde_json::from_str::<T>(&text).map_err(|e| ClientError {
            status,
            code: "decode_error".to_string(),
            message: format!("Failed to decode response from {path}: {e}"),
        })
    }

    pub async fn health(&self, timeout: Option<Duration>) -> Result<HealthResponse, ClientError> {
        self.request::<HealthResponse, ()>(Method::GET, "/healthz", None, timeout)
            .await
    }

    pub async fn whoami(&self, timeout: Option<Duration>) -> Result<UserInfo, ClientError> {
        self.request::<UserInfo, ()>(Method::GET, "/v1/whoami", None, timeout)
            .await
    }

    pub(crate) async fn delivery_scope(&self) -> Result<(String, String), ClientError> {
        let timeout = Some(Duration::from_secs(3));
        let me: Value = self.request::<_, ()>(Method::GET, "/v1/whoami", None, timeout).await?;
        let handle = me["handle"].as_str().filter(|s| !s.is_empty()).ok_or_else(|| ClientError {
            status: 0, code: "identity_missing".into(), message: "Missing Hallway identity".into()
        })?;
        let scope = if me["authMethod"] == "p2p" {
            match (me["roomId"].as_str(), me["peerId"].as_str()) {
                (Some(room), Some(peer)) => json!(["p2p",room,peer,handle]),
                _ => {
                    let status = self.p2p_status(timeout).await?.ok_or_else(|| ClientError {
                        status: 0, code: "room_missing".into(), message: "Missing Hallway room identity".into()
                    })?;
                    json!(["p2p",status.room_id,status.peer_id,handle])
                }
            }
        } else {
            json!(["relay",self.base_url,handle])
        };
        use sha2::{Sha256, Digest};
        Ok((handle.to_owned(), format!("{:x}",Sha256::digest(scope.to_string()))))
    }

    pub(crate) async fn find_submission(&self, op: &str) -> Result<crate::delivery::SavedSubmission, ClientError> {
        self.request::<_, ()>(Method::GET, &format!("/v1/operations/{}", urlencoding::encode(op)),
            None, Some(Duration::from_secs(3))).await
    }

    pub async fn p2p_status(&self, timeout: Option<Duration>) -> Result<Option<P2pStatus>, ClientError> {
        match self
            .request::<P2pStatus, ()>(Method::GET, "/v1/p2p/status", None, timeout)
            .await
        {
            Ok(s) => Ok(Some(s)),
            Err(e) if e.status == 404 => Ok(None),
            Err(e) => Err(e),
        }
    }

    pub async fn list_endpoints(
        &self,
        owner: Option<&str>,
        q: Option<&str>,
        include_offline: bool,
    ) -> Result<Vec<Endpoint>, ClientError> {
        let mut params: Vec<String> = Vec::new();
        if let Some(o) = owner {
            params.push(format!("owner={}", urlencoding::encode(o)));
        }
        if let Some(query) = q {
            params.push(format!("q={}", urlencoding::encode(query)));
        }
        params.push(format!(
            "include_offline={}",
            if include_offline { "1" } else { "0" }
        ));
        let path = format!("/v1/endpoints?{}", params.join("&"));
        #[derive(serde::Deserialize)]
        struct Resp {
            endpoints: Vec<Endpoint>,
        }
        let r: Resp = self.request::<Resp, ()>(Method::GET, &path, None, None).await?;
        Ok(r.endpoints)
    }

    pub async fn list_shared_with_me(
        &self,
        owner: Option<&str>,
        query: Option<&str>,
        include_offline: bool,
    ) -> Result<Vec<Endpoint>, ClientError> {
        let (me, mut endpoints) = tokio::try_join!(
            self.whoami(None),
            self.list_endpoints(owner, query, include_offline),
        )?;
        endpoints.retain(|endpoint| {
            endpoint.owner != me.handle
                && endpoint
                    .allowlist
                    .iter()
                    .any(|handle| handle == &me.handle || handle == "*")
        });
        Ok(endpoints)
    }

    pub async fn thread_view(
        &self,
        endpoint_id: &str,
        after: Option<&str>,
    ) -> Result<crate::thread_view::ThreadView, ClientError> {
        let (owner, slug) = parse_endpoint_id(endpoint_id).map_err(|message| ClientError {
            status: 400,
            code: "invalid_endpoint".to_string(),
            message,
        })?;
        let mut path = format!(
            "/v1/thread-views/{}/{}",
            urlencoding::encode(owner),
            urlencoding::encode(slug)
        );
        if let Some(after) = after {
            path.push_str(&format!("?after={}", urlencoding::encode(after)));
        }
        match self
            .request::<_, ()>(Method::GET, &path, None, Some(Duration::from_secs(6)))
            .await
        {
            // Older Hallway daemons and relays lack this route.
            Err(error) if error.status == 404 => Ok(crate::thread_view::ThreadView::Unavailable),
            result => result,
        }
    }

    pub async fn get_endpoint(&self, endpoint_id: &str) -> Result<Endpoint, ClientError> {
        let (owner, slug) = parse_endpoint_id(endpoint_id).map_err(|m| ClientError {
            status: 400,
            code: "invalid_endpoint".to_string(),
            message: m,
        })?;
        let path = format!(
            "/v1/endpoints/{}/{}",
            urlencoding::encode(owner),
            urlencoding::encode(slug)
        );
        #[derive(serde::Deserialize)]
        struct Resp {
            endpoint: Endpoint,
        }
        let r: Resp = self.request::<Resp, ()>(Method::GET, &path, None, None).await?;
        Ok(r.endpoint)
    }

    pub async fn advertise_endpoint(
        &self,
        input: &AdvertiseEndpointInput,
    ) -> Result<Endpoint, ClientError> {
        #[derive(serde::Deserialize)]
        struct Resp {
            endpoint: Endpoint,
        }
        let r: Resp = self
            .request(Method::POST, "/v1/endpoints", Some(input), None)
            .await?;
        Ok(r.endpoint)
    }

    pub async fn update_endpoint(
        &self,
        endpoint_id: &str,
        patch: &UpdateEndpointInput,
        timeout: Option<Duration>,
    ) -> Result<Endpoint, ClientError> {
        let (owner, slug) = parse_endpoint_id(endpoint_id).map_err(|m| ClientError {
            status: 400,
            code: "invalid_endpoint".to_string(),
            message: m,
        })?;
        let path = format!(
            "/v1/endpoints/{}/{}",
            urlencoding::encode(owner),
            urlencoding::encode(slug)
        );
        #[derive(serde::Deserialize)]
        struct Resp {
            endpoint: Endpoint,
        }
        let r: Resp = self
            .request(Method::PATCH, &path, Some(patch), timeout)
            .await?;
        Ok(r.endpoint)
    }

    pub async fn heartbeat(
        &self,
        endpoint_id: &str,
        status: Option<EndpointStatus>,
        status_note: Option<String>,
    ) -> Result<Endpoint, ClientError> {
        let patch = UpdateEndpointInput {
            status,
            status_note,
            ..Default::default()
        };
        self.update_endpoint(endpoint_id, &patch, Some(Duration::from_secs(5)))
            .await
    }

    pub async fn unadvertise_endpoint(&self, endpoint_id: &str) -> Result<(), ClientError> {
        let (owner, slug) = parse_endpoint_id(endpoint_id).map_err(|m| ClientError {
            status: 400,
            code: "invalid_endpoint".to_string(),
            message: m,
        })?;
        let path = format!(
            "/v1/endpoints/{}/{}",
            urlencoding::encode(owner),
            urlencoding::encode(slug)
        );
        let _: Value = self
            .request::<Value, ()>(Method::DELETE, &path, None, None)
            .await?;
        Ok(())
    }

    pub async fn send_message(
        &self,
        input: &SendMessageInput,
    ) -> Result<SendMessageResult, ClientError> {
        self.send_message_with_id(input, &operation_id()).await
    }

    pub async fn send_message_with_id(
        &self,
        input: &SendMessageInput,
        key: &str,
    ) -> Result<SendMessageResult, ClientError> {
        self.submit("/v1/messages", serde_json::to_value(input).unwrap(), key).await
    }

    // Only the new API understands PUT. A lost POST response against an
    // older daemon must never turn into a second unkeyed POST.
    async fn submit(&self, path: &str, mut payload: Value, key: &str) -> Result<SendMessageResult, ClientError> {
        if key.is_empty() {
            return Err(ClientError { status: 400, code: "invalid_operation".into(), message: "Missing operation ID".into() });
        }
        payload["operationId"] = Value::String(key.into());
        let timeout = Some(Duration::from_secs(15));
        let first = self.request(Method::POST, path, Some(&payload), timeout).await;
        match first {
            Err(err) if err.status == 0 || err.status >= 500 || err.code == "decode_error" => {
                match self.request(Method::PUT, path, Some(&payload), timeout).await {
                    Err(e) if matches!(e.status, 404 | 405) => Err(err),
                    result => result,
                }
            }
            other => other,
        }
    }

    pub(crate) async fn attention(&self, after: i64) -> Result<Vec<crate::delivery::Attention>, ClientError> {
        let path = format!("/v1/attention?after_seq={}", after.max(0));
        self.request::<_, ()>(Method::GET, &path, None, Some(Duration::from_secs(3))).await
    }

    pub async fn request_status(&self, id: &str, after: i64) -> Result<RequestStatus, ClientError> {
        let path = format!("/v1/messages/{}/status?after_seq={}", urlencoding::encode(id), after.max(0));
        self.request::<_, ()>(Method::GET, &path, None, Some(Duration::from_secs(8))).await
    }

    pub async fn reply_message(
        &self,
        message_id: &str,
        body: &str,
        from_endpoint: Option<&str>,
    ) -> Result<SendMessageResult, ClientError> {
        let path = format!("/v1/messages/{}/reply", urlencoding::encode(message_id));
        let mut payload = json!({ "body": body });
        if let Some(ep) = from_endpoint {
            payload["fromEndpoint"] = Value::String(ep.to_string());
        }
        self.submit(&path, payload, &operation_id()).await
    }

    pub async fn get_inbox(
        &self,
        endpoint_id: &str,
        after_seq: i64,
        include_acked: bool,
        wait_ms: Option<u64>,
        limit: u32,
    ) -> Result<InboxResponse, ClientError> {
        let (owner, slug) = parse_endpoint_id(endpoint_id).map_err(|m| ClientError {
            status: 400,
            code: "invalid_endpoint".to_string(),
            message: m,
        })?;
        let mut params = vec![format!("after_seq={after_seq}"), format!("limit={limit}")];
        if include_acked {
            params.push("include_acked=1".to_string());
        }
        if let Some(w) = wait_ms {
            if w > 0 {
                params.push(format!("wait_ms={w}"));
            }
        }
        let path = format!(
            "/v1/inbox/{}/{}?{}",
            urlencoding::encode(owner),
            urlencoding::encode(slug),
            params.join("&")
        );
        let timeout = wait_ms.map(|w| Duration::from_millis(w + 10_000));
        self.request::<InboxResponse, ()>(Method::GET, &path, None, timeout)
            .await
    }

    pub async fn ack_message(&self, message_id: &str) -> Result<Message, ClientError> {
        let path = format!("/v1/messages/{}/ack", urlencoding::encode(message_id));
        #[derive(serde::Deserialize)]
        struct Resp {
            message: Message,
        }
        let r: Resp = self
            .request(Method::POST, &path, Some(&json!({})), None)
            .await?;
        Ok(r.message)
    }

    pub async fn list_approvals(&self, endpoint_id: Option<&str>) -> Result<Vec<Message>, ClientError> {
        let path = match endpoint_id {
            Some(ep) => format!("/v1/approvals?endpoint={}", urlencoding::encode(ep)),
            None => "/v1/approvals".to_string(),
        };
        #[derive(serde::Deserialize)]
        struct Resp {
            messages: Vec<Message>,
        }
        let r: Resp = self.request::<Resp, ()>(Method::GET, &path, None, None).await?;
        Ok(r.messages)
    }

    pub async fn approve_message(
        &self,
        message_id: &str,
        add_to_allowlist: bool,
    ) -> Result<Message, ClientError> {
        let path = format!("/v1/messages/{}/approve", urlencoding::encode(message_id));
        #[derive(serde::Deserialize)]
        struct Resp {
            message: Message,
        }
        let r: Resp = self
            .request(
                Method::POST,
                &path,
                Some(&json!({ "addToAllowlist": add_to_allowlist })),
                None,
            )
            .await?;
        Ok(r.message)
    }

    pub async fn reject_message(&self, message_id: &str) -> Result<Message, ClientError> {
        let path = format!("/v1/messages/{}/reject", urlencoding::encode(message_id));
        #[derive(serde::Deserialize)]
        struct Resp {
            message: Message,
        }
        let r: Resp = self
            .request(Method::POST, &path, Some(&json!({})), None)
            .await?;
        Ok(r.message)
    }

    pub async fn get_conversation(&self, conversation_id: &str) -> Result<ConversationDetail, ClientError> {
        let path = format!("/v1/conversations/{}", urlencoding::encode(conversation_id));
        self.request::<ConversationDetail, ()>(Method::GET, &path, None, None)
            .await
    }

    pub async fn wait_for_reply(
        &self,
        conversation_id: &str,
        after_seq: i64,
        timeout_ms: u64,
    ) -> Result<WaitReplyResponse, ClientError> {
        self.wait_for_reply_to(conversation_id, after_seq, None, timeout_ms)
            .await
    }

    /// Keep the unfiltered wait available for callers following a whole conversation.
    pub async fn wait_for_reply_to(
        &self,
        conversation_id: &str,
        mut after_seq: i64,
        reply_to: Option<&str>,
        timeout_ms: u64,
    ) -> Result<WaitReplyResponse, ClientError> {
        let start = std::time::Instant::now();
        let filter = reply_to
            .map(|id| format!("&reply_to={}", urlencoding::encode(id)))
            .unwrap_or_default();
        loop {
            let remaining = timeout_ms.saturating_sub(start.elapsed().as_millis() as u64);
            let path = format!(
                "/v1/conversations/{}/wait?after_seq={after_seq}&timeout_ms={remaining}{filter}",
                urlencoding::encode(conversation_id)
            );
            let mut result = self
                .request::<WaitReplyResponse, ()>(
                    Method::GET,
                    &path,
                    None,
                    Some(Duration::from_millis(remaining.saturating_add(10_000))),
                )
                .await?;
            // Older daemons ignore the filter. Skip unrelated replies locally without
            // consuming them or extending this call's deadline.
            let Some(reply) = &result.reply else {
                return Ok(result);
            };
            if reply_to.is_none() || reply.reply_to.as_deref() == reply_to {
                return Ok(result);
            }
            if reply.seq <= after_seq || start.elapsed().as_millis() > timeout_ms as u128 {
                result.reply = None;
                return Ok(result);
            }
            after_seq = reply.seq;
        }
    }

    pub async fn list_audit(&self, limit: u32) -> Result<Vec<AuditEntry>, ClientError> {
        let path = format!("/v1/audit?limit={limit}");
        #[derive(serde::Deserialize)]
        struct Resp {
            entries: Vec<AuditEntry>,
        }
        let r: Resp = self.request::<Resp, ()>(Method::GET, &path, None, None).await?;
        Ok(r.entries)
    }

    /// Subscribe to lightweight SSE wakeup events with automatic reconnect.
    /// Sends `None` on each (re)connect and `Some(event)` on each SSE frame.
    pub fn subscribe_events(
        &self,
        endpoint_id: Option<String>,
        cancel: CancellationToken,
    ) -> mpsc::UnboundedReceiver<Option<WakeupEvent>> {
        let (tx, rx) = mpsc::unbounded_channel();
        let client = self.clone();

        tokio::spawn(async move {
            let mut backoff_ms = 500u64;
            let url = match &endpoint_id {
                Some(ep) => format!(
                    "{}/v1/events?endpoint={}",
                    client.base_url,
                    urlencoding::encode(ep)
                ),
                None => format!("{}/v1/events", client.base_url),
            };

            while !cancel.is_cancelled() {
                let req = client
                    .apply_auth(client.http.get(&url).header("accept", "text/event-stream"));

                let res = tokio::select! {
                    _ = cancel.cancelled() => break,
                    r = req.send() => r,
                };

                if let Ok(resp) = res {
                    if resp.status().is_success() {
                        backoff_ms = 500;
                        let _ = tx.send(None);
                        let mut stream = resp.bytes_stream();
                        let mut buf = String::new();

                        loop {
                            let next = tokio::select! {
                                _ = cancel.cancelled() => break,
                                chunk = stream.next() => chunk,
                            };
                            let Some(Ok(bytes)) = next else {
                                break;
                            };
                            buf.push_str(&String::from_utf8_lossy(&bytes));
                            while let Some(idx) = buf.find("\n\n") {
                                let frame = buf[..idx].to_string();
                                buf.drain(..idx + 2);
                                let mut data_lines = Vec::new();
                                for line in frame.lines() {
                                    if let Some(rest) = line.strip_prefix("data:") {
                                        data_lines.push(rest.trim_start());
                                    }
                                }
                                if !data_lines.is_empty() {
                                    let joined = data_lines.join("\n");
                                    if let Ok(evt) = serde_json::from_str::<WakeupEvent>(&joined) {
                                        let _ = tx.send(Some(evt));
                                    }
                                }
                            }
                        }
                    }
                }

                if cancel.is_cancelled() {
                    break;
                }
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                }
                backoff_ms = (backoff_ms * 2).min(15_000);
            }
        });

        rx
    }
}
