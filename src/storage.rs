use crate::types::SavedServer;
use std::path::PathBuf;

fn path() -> PathBuf {
    // Store next to the binary in the current working directory.
    // For a polished release you'd use dirs::config_dir() instead.
    PathBuf::from("chriscord_servers.json")
}

pub fn load() -> Vec<SavedServer> {
    std::fs::read_to_string(path())
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}

pub fn save(servers: &[SavedServer]) {
    if let Ok(json) = serde_json::to_string_pretty(servers) {
        let _ = std::fs::write(path(), json);
    }
}

/// Update the display name and last username for a server entry.
pub fn update_server(servers: &mut Vec<SavedServer>, domain: &str, name: &str, username: &str) {
    if let Some(s) = servers.iter_mut().find(|s| s.domain == domain) {
        s.display_name  = name.to_string();
        s.last_username = username.to_string();
    }
    save(servers);
}
