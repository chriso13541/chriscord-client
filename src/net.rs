use futures_util::{SinkExt, StreamExt};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

use crate::types::*;

// ── HTTP helpers ──────────────────────────────────────────────────────────────

fn http() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .expect("reqwest client")
}

fn base(domain: &str) -> String {
    // Accept bare domain/IP or one that already has http://
    if domain.starts_with("http://") || domain.starts_with("https://") {
        domain.trim_end_matches('/').to_string()
    } else {
        format!("http://{}", domain.trim_end_matches('/'))
    }
}

/// GET /api/info — no auth required.
pub async fn fetch_server_info(domain: &str) -> Result<ServerInfo, String> {
    http()
        .get(format!("{}/api/info", base(domain)))
        .send()
        .await
        .map_err(|e| e.to_string())?
        .json::<ServerInfo>()
        .await
        .map_err(|e| e.to_string())
}

/// POST /api/join — returns (session_token, confirmed_username).
pub async fn join(
    domain:     &str,
    username:   &str,
    server_key: &str,
) -> Result<(String, String), String> {
    let body = serde_json::json!({
        "username":   username,
        "server_key": if server_key.is_empty() { None } else { Some(server_key) },
    });

    let resp = http()
        .post(format!("{}/api/join", base(domain)))
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("Network error: {}", e))?;

    if !resp.status().is_success() {
        let v: serde_json::Value = resp.json().await.unwrap_or_default();
        return Err(v["error"].as_str().unwrap_or("Unknown error").to_string());
    }

    let v: serde_json::Value = resp.json().await.map_err(|e| e.to_string())?;
    let token    = v["token"].as_str().ok_or("Missing token")?.to_string();
    let username = v["username"].as_str().ok_or("Missing username")?.to_string();
    Ok((token, username))
}

/// GET /api/rooms
pub async fn fetch_rooms(domain: &str, token: &str) -> Result<Vec<Room>, String> {
    http()
        .get(format!("{}/api/rooms", base(domain)))
        .header("X-Session-Token", token)
        .send()
        .await
        .map_err(|e| e.to_string())?
        .json()
        .await
        .map_err(|e| e.to_string())
}

/// GET /api/rooms/:id/boards
pub async fn fetch_boards(domain: &str, token: &str, room_id: &str) -> Result<Vec<Board>, String> {
    http()
        .get(format!("{}/api/rooms/{}/boards", base(domain), room_id))
        .header("X-Session-Token", token)
        .send()
        .await
        .map_err(|e| e.to_string())?
        .json()
        .await
        .map_err(|e| e.to_string())
}

// ── WebSocket background task ─────────────────────────────────────────────────
//
// Spawned once per server connection. Communicates with the UI thread via:
//   cmd_rx   — receives NetCmd from UI (subscribe, send, disconnect)
//   event_tx — sends NetEvent to UI  (message, history, error, …)

pub async fn run_ws(
    domain:   String,
    token:    String,
    mut cmd_rx:  mpsc::UnboundedReceiver<NetCmd>,
    event_tx: std::sync::mpsc::Sender<NetEvent>,
) {
    let ws_url = {
        let b = base(&domain);
        // ws:// or wss:// to match http:// or https://
        let b = if b.starts_with("https://") {
            b.replacen("https://", "wss://", 1)
        } else {
            b.replacen("http://", "ws://", 1)
        };
        format!("{}/ws?token={}", b, token)
    };

    let ws_stream = match tokio_tungstenite::connect_async(&ws_url).await {
        Ok((s, _)) => s,
        Err(e) => {
            event_tx.send(NetEvent::Error(format!("WS connect failed: {}", e))).ok();
            return;
        }
    };

    let (mut sink, mut stream) = ws_stream.split();

    // Keep a reference to the HTTP domain+token for board fetches
    let domain_clone = domain.clone();
    let token_clone  = token.clone();

    loop {
        tokio::select! {
            // ── Inbound from server ──────────────────────────────────────
            msg = stream.next() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) {
                            match v["type"].as_str() {
                                Some("message") => {
                                    if let Ok(m) = serde_json::from_value::<ChatMessage>(v["data"].clone()) {
                                        event_tx.send(NetEvent::Message(m)).ok();
                                    }
                                }
                                Some("history") => {
                                    if let Ok(msgs) = serde_json::from_value::<Vec<ChatMessage>>(v["messages"].clone()) {
                                        event_tx.send(NetEvent::History(msgs)).ok();
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                    None | Some(Ok(Message::Close(_))) => {
                        event_tx.send(NetEvent::Disconnected).ok();
                        break;
                    }
                    Some(Err(e)) => {
                        event_tx.send(NetEvent::Error(e.to_string())).ok();
                        break;
                    }
                    _ => {}
                }
            }

            // ── Commands from UI ─────────────────────────────────────────
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(NetCmd::SubscribeBoard(board_id)) => {
                        let msg = serde_json::json!({ "type": "subscribe", "board_id": board_id });
                        if sink.send(Message::Text(msg.to_string())).await.is_err() { break; }
                    }
                    Some(NetCmd::SendMessage { board_id, content }) => {
                        let msg = serde_json::json!({
                            "type":     "message",
                            "board_id": board_id,
                            "content":  content,
                        });
                        if sink.send(Message::Text(msg.to_string())).await.is_err() { break; }
                    }
                    Some(NetCmd::FetchBoards(room_id)) => {
                        // Do the HTTP fetch in a spawned task so we don't block the WS loop
                        let d  = domain_clone.clone();
                        let t  = token_clone.clone();
                        let tx = event_tx.clone();
                        tokio::spawn(async move {
                            match fetch_boards(&d, &t, &room_id).await {
                                Ok(boards) => { tx.send(NetEvent::Boards(boards)).ok(); }
                                Err(e)     => { tx.send(NetEvent::Error(e)).ok(); }
                            }
                        });
                    }
                    Some(NetCmd::Disconnect) | None => {
                        let _ = sink.send(Message::Close(None)).await;
                        break;
                    }
                }
            }
        }
    }
}
