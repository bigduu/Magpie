use super::*;
use crate::config::BambooConfig;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use tokio_tungstenite::tungstenite::Message;
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, Request, ResponseTemplate,
};

#[tokio::test]
async fn one_chat_per_im_turn_delivers_early_partial_and_handed_off_answers_once() {
    let http = MockServer::start().await;
    let inputs = Arc::new(Mutex::new(Vec::<String>::new()));
    let requests = inputs.clone();
    Mock::given(method("POST")).and(path("/api/v1/chat"))
        .respond_with(move |request: &Request| {
            let body: Value = request.body_json().unwrap();
            let id = body["message_id"].as_str().unwrap();
            assert_eq!(request.headers["Idempotency-Key"], id);
            assert_eq!(body["execution"]["no_human_approver"], false);
            let mut requests = requests.lock().unwrap();
            if requests.is_empty() {
                assert!(body.get("session_id").is_none());
            } else {
                assert_eq!(body["session_id"], "im-session");
            }
            assert!(!requests.iter().any(|known| known == id));
            requests.push(id.to_owned());
            if requests.len() == 3 {
                return ResponseTemplate::new(200).set_body_json(json!({
                    "session_id":"im-session", "message_id":id, "ingress_seq":3, "status":"completed",
                    "stream_url":"/api/v1/events/im-session"
                }));
            }
            ResponseTemplate::new(202).set_body_json(json!({
                "session_id":"im-session", "message_id":id, "run_id":format!("run-{}",requests.len()),
                "stream_url":"/api/v1/events/im-session", "status":"started"
            }))
        }).expect(3).mount(&http).await;
    let requests = inputs.clone();
    let successor_ready = Arc::new(AtomicBool::new(false));
    let ready = successor_ready.clone();
    Mock::given(method("GET")).and(path("/api/v1/sessions/im-session/history"))
        .respond_with(move |request: &Request| {
            let cursor = request.url.query_pairs().find(|(k, _)| k == "since_message_id").unwrap().1;
            let index = requests.lock().unwrap().iter().position(|id| id == &cursor).unwrap() + 1;
            if index == 3 && !ready.load(Ordering::SeqCst) {
                // The owner handed off this input after producing the previous
                // terminal. Even an assistant row can still be an incomplete
                // checkpoint until the submitted turn's final is confirmed.
                return ResponseTemplate::new(200).set_body_json(json!({
                    "session_id":"im-session", "is_delta":true, "messages":[
                        {"role":"assistant","content":"incomplete checkpoint"}
                    ]
                }));
            }
            ResponseTemplate::new(200).set_body_json(json!({
                "session_id":"im-session", "is_delta":true, "messages":[
                    {"role":"assistant", "phase":"final_answer","content":format!("complete answer {index}")}
                ]
            }))
        }).expect(4..).mount(&http).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (delivery_done, done) = tokio::sync::oneshot::channel::<()>();
    let ws_task = tokio::spawn(async move {
        let (peer, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(peer).await.unwrap();
        let mut observed = 0;
        while let Some(frame) = ws.next().await {
            let raw = frame.unwrap().into_text().unwrap();
            let frame: Value = serde_json::from_str(&raw).unwrap();
            if frame["type"] != "subscribe" {
                continue;
            }
            observed += 1;
            assert_eq!(inputs.lock().unwrap().len(), observed.min(3));
            assert_eq!(frame["ch"], "agent.im-session");
            if observed == 4 {
                // The successor has already ended and its final is visible
                // in history. This live subscription receives no new event.
                successor_ready.store(true, Ordering::SeqCst);
                let _ = done.await;
                break;
            }
            // The first answer completed before subscription. The second
            // subscription only sees the last token of its answer.
            if observed == 2 {
                ws.send(Message::Text(json!({"ch":"agent.im-session","seq":2,"event":{"type":"token","content":"suffix only"}}).to_string())).await.unwrap();
            }
            ws.send(Message::Text(json!({"ch":"agent.im-session","seq":3,"control":{"type":"terminal","reason":"complete"}}).to_string())).await.unwrap();
        }
    });
    let config = BambooConfig {
        base_url: http.uri(),
        device_id: "im-test".into(),
        token: "test-token".into(),
    };
    let endpoint = BambooEndpoint::new(
        BambooClient::new(&config).unwrap(),
        BambooStream::connect(BambooConfig {
            base_url: format!("http://{address}"),
            ..config
        }),
    );
    let bridge = ConnectBridge::new(Arc::new(endpoint), None);
    let platform = FakePlatform::new("fake");
    let ctx = ReplyCtx(Value::Null);
    for _ in 0..3 {
        tokio::time::timeout(
            Duration::from_secs(5),
            bridge.run_prompt("key", platform.clone(), &ctx, "same question"),
        )
        .await
        .unwrap();
    }
    let _ = delivery_done.send(());
    tokio::time::timeout(Duration::from_secs(5), ws_task)
        .await
        .expect("three turns subscribed, including the queued handoff")
        .unwrap();
    assert_eq!(
        platform.sent_texts().await,
        [
            "complete answer 1",
            "complete answer 2",
            "complete answer 3"
        ]
    );
    let observed = http.received_requests().await.unwrap();
    assert_eq!(
        observed
            .iter()
            .filter(|r| r.method == reqwest::Method::POST)
            .count(),
        3
    );
}

#[tokio::test]
async fn queued_turn_waits_for_its_own_answer_after_a_previous_run_ends() {
    use crate::bamboo::types::AgentEvent;

    let api = FakeBambooApi::new();
    let platform = FakePlatform::new("fake");
    let turn = SubmittedTurn {
        api: api.as_ref(),
        session_id: "queued",
        message_id: "new-input",
    };
    let (tx, rx) = mpsc::channel(8);
    tx.send(StreamEvent::Agent(AgentEvent::Token {
        content: "previous answer".into(),
    }))
    .await
    .unwrap();
    tx.send(StreamEvent::Terminal {
        reason: "complete".into(),
    })
    .await
    .unwrap();
    let watch = TurnEvents::watch(rx, turn, true);
    let render = render::render_events(platform.clone(), ReplyCtx(Value::Null), watch, None);
    let finish = async {
        wait_until(|| async { api.channels.lock().await.contains_key("queued") }).await;
        api.saved_answers
            .lock()
            .await
            .insert("new-input".into(), "own answer".into());
        api.sender_for("queued")
            .await
            .send(StreamEvent::Agent(AgentEvent::Complete { usage: usage() }))
            .await
            .unwrap();
    };
    tokio::join!(render, finish);
    assert_eq!(platform.sent_texts().await, ["own answer"]);
}
