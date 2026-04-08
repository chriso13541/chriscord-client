use serde::{Deserialize, Serialize};

/// A homelab server entry saved locally.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SavedServer {
    pub domain:        String,
    pub server_key:    String,
    pub display_name:  String,  // fetched from server after first connect
    pub last_username: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct ServerInfo {
    pub name:         String,
    pub requires_key: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Room {
    pub id:         String,
    pub name:       String,
    pub is_private: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Board {
    pub id:      String,
    pub room_id: String,
    pub name:    String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChatMessage {
    pub id:         String,
    pub board_id:   String,
    pub username:   String,
    pub content:    String,
    pub created_at: String,
}

// ── WebSocket protocol ────────────────────────────────────────────────────────

/// Events flowing from the network layer → UI thread.
pub enum NetEvent {
    Boards(Vec<Board>),
    History(Vec<ChatMessage>),
    Message(ChatMessage),
    Error(String),
    Disconnected,
}

/// Commands flowing from the UI thread → network layer.
pub enum NetCmd {
    SubscribeBoard(String),          // board_id
    SendMessage { board_id: String, content: String },
    FetchBoards(String),             // room_id
    Disconnect,
}
