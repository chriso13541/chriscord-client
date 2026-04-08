use egui::*;
use tokio::{runtime::Handle, sync::mpsc};

use crate::{net, storage, types::*};

// ── Screen state machine ──────────────────────────────────────────────────────

enum Screen {
    ServerList,
    AddServer(AddServerForm),
    Connecting(String), // status message
    Chat(ChatSession),
}

// ── Add-server form ───────────────────────────────────────────────────────────

struct AddServerForm {
    domain:     String,
    server_key: String,
    username:   String,
    error:      String,
}

impl Default for AddServerForm {
    fn default() -> Self {
        Self {
            domain:     String::new(),
            server_key: String::new(),
            username:   String::new(),
            error:      String::new(),
        }
    }
}

impl AddServerForm {
    fn prefill(domain: &str, server_key: &str, username: &str) -> Self {
        Self {
            domain:     domain.to_string(),
            server_key: server_key.to_string(),
            username:   username.to_string(),
            error:      String::new(),
        }
    }
}

// ── Active chat session ───────────────────────────────────────────────────────

struct ChatSession {
    username: String,
    server_name: String,

    rooms:    Vec<Room>,
    boards:   Vec<Board>,
    messages: Vec<ChatMessage>,

    selected_room:  Option<String>,
    selected_board: Option<String>,
    expanded_rooms: std::collections::HashSet<String>,

    input: String,

    cmd_tx:   mpsc::UnboundedSender<NetCmd>,
    event_rx: std::sync::mpsc::Receiver<NetEvent>,

    status:          String,
    loading_boards:  bool,
}

impl ChatSession {
    fn send_cmd(&self, cmd: NetCmd) {
        let _ = self.cmd_tx.send(cmd);
    }
}

// ── Async result passing ──────────────────────────────────────────────────────

enum Pending {
    Connected {
        domain:      String,
        username:    String,
        server_name: String,
        rooms:       Vec<Room>,
        cmd_tx:      mpsc::UnboundedSender<NetCmd>,
        event_rx:    std::sync::mpsc::Receiver<NetEvent>,
    },
    Err(String),
}

// ── App ───────────────────────────────────────────────────────────────────────

pub struct App {
    screen:  Screen,
    servers: Vec<SavedServer>,
    handle:  Handle,
    pending: Option<std::sync::mpsc::Receiver<Pending>>,
}

impl App {
    pub fn new(_cc: &eframe::CreationContext<'_>, handle: Handle) -> Self {
        Self {
            screen:  Screen::ServerList,
            servers: storage::load(),
            handle,
            pending: None,
        }
    }

    // Spawn an async task and pipe its result back through a std channel.
    fn spawn_pending<F>(&mut self, fut: F)
    where
        F: std::future::Future<Output = Pending> + Send + 'static,
    {
        let (tx, rx) = std::sync::mpsc::channel();
        self.pending = Some(rx);
        self.handle.spawn(async move {
            tx.send(fut.await).ok();
        });
    }

    fn begin_connect(&mut self, domain: String, server_key: String, username: String) {
        self.screen = Screen::Connecting(format!("Connecting to {}…", domain));

        self.spawn_pending(async move {
            // 1. Fetch server info (name, key required?)
            let server_name = net::fetch_server_info(&domain)
                .await
                .map(|i| i.name)
                .unwrap_or_else(|_| domain.clone());

            // 2. Join — get session token
            let (token, username) =
                match net::join(&domain, &username, &server_key).await {
                    Ok(r)  => r,
                    Err(e) => return Pending::Err(e),
                };

            // 3. Fetch initial room list
            let rooms = match net::fetch_rooms(&domain, &token).await {
                Ok(r)  => r,
                Err(e) => return Pending::Err(e),
            };

            // 4. Start WebSocket task
            let (cmd_tx, cmd_rx)  = mpsc::unbounded_channel();
            let (ev_tx,  ev_rx)   = std::sync::mpsc::channel();

            let d2 = domain.clone();
            let t2 = token.clone();
            tokio::spawn(net::run_ws(d2, t2, cmd_rx, ev_tx));

            Pending::Connected { domain, username, server_name, rooms, cmd_tx, event_rx: ev_rx }
        });
    }
}

// ── eframe::App ───────────────────────────────────────────────────────────────

impl eframe::App for App {
    fn update(&mut self, ctx: &Context, _frame: &mut eframe::Frame) {
        // ── Poll async connect result ────────────────────────────────────────
        if let Some(rx) = &self.pending {
            if let Ok(result) = rx.try_recv() {
                self.pending = None;
                match result {
                    Pending::Connected { domain, username, server_name, rooms, cmd_tx, event_rx } => {
                        // Update saved server display name
                        storage::update_server(&mut self.servers, &domain, &server_name, &username);

                        self.screen = Screen::Chat(ChatSession {
                            username,
                            server_name,
                            rooms,
                            boards:         vec![],
                            messages:       vec![],
                            selected_room:  None,
                            selected_board: None,
                            expanded_rooms: Default::default(),
                            input:          String::new(),
                            cmd_tx,
                            event_rx,
                            status:         "Connected".to_string(),
                            loading_boards: false,
                        });
                    }
                    Pending::Err(e) => {
                        let mut form = AddServerForm::default();
                        form.error = e;
                        self.screen = Screen::AddServer(form);
                    }
                }
            }
        }

        // ── Poll WebSocket events ────────────────────────────────────────────
        if let Screen::Chat(ref mut session) = self.screen {
            loop {
                match session.event_rx.try_recv() {
                    Ok(NetEvent::Message(m)) => {
                        if session.selected_board.as_deref() == Some(&m.board_id) {
                            session.messages.push(m);
                        }
                    }
                    Ok(NetEvent::History(msgs)) => {
                        session.messages = msgs;
                    }
                    Ok(NetEvent::Boards(boards)) => {
                        // Merge — keep boards from other rooms, replace for this room
                        if let Some(first) = boards.first() {
                            let rid = first.room_id.clone();
                            session.boards.retain(|b| b.room_id != rid);
                            session.boards.extend(boards);
                        }
                        session.loading_boards = false;
                    }
                    Ok(NetEvent::Error(e))    => { session.status = format!("Error: {}", e); }
                    Ok(NetEvent::Disconnected) => { session.status = "Disconnected".to_string(); }
                    Err(_) => break,
                }
            }
        }

        // Repaint at ~10 fps so real-time messages feel instant
        ctx.request_repaint_after(std::time::Duration::from_millis(100));

        // ── Render ───────────────────────────────────────────────────────────
        match self.screen {
            Screen::ServerList    => self.ui_server_list(ctx),
            Screen::AddServer(_)  => self.ui_add_server(ctx),
            Screen::Connecting(_) => self.ui_connecting(ctx),
            Screen::Chat(_)       => self.ui_chat(ctx),
        }
    }
}

// ── Screen renderers ──────────────────────────────────────────────────────────

impl App {
    fn ui_server_list(&mut self, ctx: &Context) {
        CentralPanel::default().show(ctx, |ui| {
            ui.add_space(30.0);
            ui.vertical_centered(|ui| {
                ui.heading(RichText::new("🎮  CHRISCORD").size(28.0).color(Color32::from_rgb(114, 137, 218)));
                ui.add_space(6.0);
                ui.label(RichText::new("Self-hosted chat — your homelab, your rules.").weak());
                ui.add_space(24.0);
            });

            let mut action: Option<usize> = None; // index to connect
            let mut remove: Option<usize> = None;

            for (i, server) in self.servers.iter().enumerate() {
                egui::Frame::none()
                    .stroke(ui.visuals().widgets.noninteractive.bg_stroke)
                    .rounding(8.0)
                    .inner_margin(Margin::same(12.0))
                    .show(ui, |ui| {
                        ui.horizontal(|ui| {
                            ui.vertical(|ui| {
                                ui.label(RichText::new(&server.display_name).strong().size(15.0));
                                ui.label(RichText::new(&server.domain).weak().size(12.0));
                                if !server.last_username.is_empty() {
                                    ui.label(RichText::new(format!("as @{}", server.last_username)).weak().size(11.0));
                                }
                            });
                            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                if ui.small_button("✕").clicked() { remove = Some(i); }
                                ui.add_space(4.0);
                                if ui.button("Connect →").clicked() { action = Some(i); }
                            });
                        });
                    });
                ui.add_space(6.0);
            }

            if let Some(i) = remove {
                self.servers.remove(i);
                storage::save(&self.servers);
            }

            if let Some(i) = action {
                let s = &self.servers[i];
                let (d, sk, u) = (s.domain.clone(), s.server_key.clone(), s.last_username.clone());
                if u.is_empty() {
                    // Never connected before — go to add-server form with domain pre-filled
                    self.screen = Screen::AddServer(AddServerForm::prefill(&d, &sk, ""));
                } else {
                    self.begin_connect(d, sk, u);
                }
            }

            ui.add_space(12.0);
            if ui.button("➕  Add Server").clicked() {
                self.screen = Screen::AddServer(AddServerForm::default());
            }

            if self.servers.is_empty() {
                ui.add_space(20.0);
                ui.label(RichText::new("No servers yet. Add one above!").weak().italics());
            }
        });
    }

    fn ui_add_server(&mut self, ctx: &Context) {
        let mut go_back   = false;
        let mut save_and_connect: Option<(String, String, String)> = None;

        CentralPanel::default().show(ctx, |ui| {
            ui.add_space(30.0);
            ui.vertical_centered(|ui| {
                ui.heading("Add a Server");
                ui.add_space(20.0);
            });

            if let Screen::AddServer(ref mut form) = self.screen {
                Grid::new("add_grid")
                    .num_columns(2)
                    .spacing([12.0, 10.0])
                    .show(ui, |ui| {
                        ui.label("Domain / IP:");
                        let r = ui.add(TextEdit::singleline(&mut form.domain)
                            .hint_text("chris-domain1.com or 192.168.1.10:7070")
                            .desired_width(280.0));
                        if r.gained_focus() && form.domain.is_empty() {}
                        ui.end_row();

                        ui.label("Join Key:");
                        ui.add(TextEdit::singleline(&mut form.server_key)
                            .hint_text("Leave blank if server is open")
                            .desired_width(280.0));
                        ui.end_row();

                        ui.label("Username:");
                        ui.add(TextEdit::singleline(&mut form.username)
                            .hint_text("How you appear in chat")
                            .desired_width(280.0));
                        ui.end_row();
                    });

                ui.add_space(10.0);

                if !form.error.is_empty() {
                    ui.colored_label(Color32::from_rgb(240, 71, 71), format!("✗  {}", form.error));
                    ui.add_space(6.0);
                }

                ui.horizontal(|ui| {
                    let connect_ready =
                        !form.domain.is_empty() && !form.username.is_empty();

                    let btn = ui.add_enabled(connect_ready, Button::new("Connect"));
                    if btn.clicked() {
                        save_and_connect = Some((
                            form.domain.trim().to_string(),
                            form.server_key.trim().to_string(),
                            form.username.trim().to_string(),
                        ));
                    }

                    if ui.button("Cancel").clicked() {
                        go_back = true;
                    }
                });

                ui.add_space(12.0);
                ui.label(RichText::new("The domain is the address of a friend's homelab.\nThe join key is optional — the server owner sets it.").weak().size(11.0));
            }
        });

        if go_back {
            self.screen = Screen::ServerList;
        }

        if let Some((domain, key, username)) = save_and_connect {
            // Save/update the server entry
            if !self.servers.iter().any(|s| s.domain == domain) {
                self.servers.push(SavedServer {
                    domain:        domain.clone(),
                    server_key:    key.clone(),
                    display_name:  domain.clone(),
                    last_username: username.clone(),
                });
                storage::save(&self.servers);
            }
            self.begin_connect(domain, key, username);
        }
    }

    fn ui_connecting(&mut self, ctx: &Context) {
        CentralPanel::default().show(ctx, |ui| {
            ui.centered_and_justified(|ui| {
                if let Screen::Connecting(ref msg) = self.screen {
                    ui.spinner();
                    ui.add_space(10.0);
                    ui.label(msg);
                }
            });
        });
    }

    fn ui_chat(&mut self, ctx: &Context) {
        // Collect all actions here so we never have two mutable borrows of self.screen
        let mut select_room:  Option<String> = None;
        let mut toggle_room:  Option<String> = None;
        let mut select_board: Option<String> = None;
        let mut do_send:      Option<(String, String)> = None;
        let mut go_back = false;

        // ── Top bar ──────────────────────────────────────────────────────────
        {
            let (sname, uname, status) = if let Screen::Chat(ref s) = self.screen {
                (s.server_name.clone(), s.username.clone(), s.status.clone())
            } else {
                Default::default()
            };

            TopBottomPanel::top("topbar")
                .exact_height(36.0)
                .show(ctx, |ui| {
                    ui.horizontal_centered(|ui| {
                        if ui.small_button("← Servers").clicked() { go_back = true; }
                        ui.separator();
                        ui.label(RichText::new(&sname).strong());
                        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                            ui.label(RichText::new(format!("@{}", uname)).weak().size(11.0));
                            ui.separator();
                            let color = if status.contains("Connected") {
                                Color32::from_rgb(67, 181, 129)
                            } else {
                                Color32::from_rgb(240, 71, 71)
                            };
                            ui.label(RichText::new(&status).color(color).size(11.0));
                        });
                    });
                });
        }

        // ── Bottom input ─────────────────────────────────────────────────────
        {
            let board_name = if let Screen::Chat(ref s) = self.screen {
                s.selected_board.as_ref()
                    .and_then(|bid| s.boards.iter().find(|b| &b.id == bid))
                    .map(|b| format!("Message  #{}", b.name))
                    .unwrap_or_else(|| "Select a board to chat".to_string())
            } else {
                String::new()
            };

            let has_board = if let Screen::Chat(ref s) = self.screen {
                s.selected_board.is_some()
            } else {
                false
            };

            TopBottomPanel::bottom("input_bar")
                .exact_height(50.0)
                .show(ctx, |ui| {
                    ui.horizontal_centered(|ui| {
                        ui.add_space(8.0);
                        if let Screen::Chat(ref mut s) = self.screen {
                            let text_edit = TextEdit::singleline(&mut s.input)
                                .hint_text(&board_name)
                                .desired_width(ui.available_width() - 70.0);
                            let resp = ui.add_enabled(has_board, text_edit);

                            let enter = resp.lost_focus()
                                && ui.input(|i| i.key_pressed(Key::Enter))
                                && has_board;

                            if ui.add_enabled(
                                has_board && !s.input.trim().is_empty(),
                                Button::new("Send"),
                            ).clicked() || enter {
                                if !s.input.trim().is_empty() {
                                    if let Some(ref bid) = s.selected_board.clone() {
                                        do_send = Some((bid.clone(), s.input.trim().to_string()));
                                        s.input.clear();
                                        resp.request_focus();
                                    }
                                }
                            }
                        }
                        ui.add_space(8.0);
                    });
                });
        }

        // ── Left sidebar — rooms → boards tree ───────────────────────────────
        SidePanel::left("sidebar")
            .min_width(170.0)
            .max_width(240.0)
            .show(ctx, |ui| {
                ui.add_space(6.0);
                ui.label(RichText::new("ROOMS").weak().size(10.0));
                ui.add_space(4.0);

                if let Screen::Chat(ref s) = self.screen {
                    let rooms          = s.rooms.clone();
                    let boards         = s.boards.clone();
                    let selected_board = s.selected_board.clone();
                    let expanded       = s.expanded_rooms.clone();

                    ScrollArea::vertical().show(ui, |ui| {
                        for room in &rooms {
                            let is_expanded = expanded.contains(&room.id);
                            let arrow = if is_expanded { "▼ " } else { "▶ " };
                            let label = format!("{}{}", arrow, room.name);

                            let header = ui.add(
                                Button::new(RichText::new(label).strong())
                                    .frame(false)
                                    .min_size(Vec2::new(ui.available_width(), 22.0)),
                            );
                            if header.clicked() {
                                toggle_room = Some(room.id.clone());
                                select_room = Some(room.id.clone());
                            }

                            if is_expanded {
                                let room_boards: Vec<_> = boards.iter()
                                    .filter(|b| b.room_id == room.id)
                                    .collect();

                                if room_boards.is_empty() && s.loading_boards {
                                    ui.indent("boards_indent", |ui| {
                                        ui.spinner();
                                    });
                                } else if room_boards.is_empty() {
                                    ui.indent("boards_indent", |ui| {
                                        ui.label(RichText::new("No boards").weak().size(11.0));
                                    });
                                } else {
                                    ui.indent("boards_indent", |ui| {
                                        for board in room_boards {
                                            let is_sel = selected_board.as_deref() == Some(&board.id);
                                            let txt = RichText::new(format!("# {}", board.name)).size(13.0);
                                            if ui.selectable_label(is_sel, txt).clicked() {
                                                select_board = Some(board.id.clone());
                                            }
                                        }
                                    });
                                }
                                ui.add_space(4.0);
                            }
                        }
                    });
                }
            });

        // ── Central panel — message list ─────────────────────────────────────
        CentralPanel::default().show(ctx, |ui| {
            if let Screen::Chat(ref s) = self.screen {
                if s.selected_board.is_none() {
                    ui.centered_and_justified(|ui| {
                        if s.rooms.is_empty() {
                            ui.label("No rooms on this server yet.\nThe owner can create them via the admin UI.");
                        } else {
                            ui.label("← Pick a board to start chatting.");
                        }
                    });
                } else {
                    let messages = s.messages.clone();
                    ScrollArea::vertical()
                        .stick_to_bottom(true)
                        .auto_shrink([false; 2])
                        .show(ui, |ui| {
                            ui.add_space(8.0);
                            for msg in &messages {
                                // Username + timestamp header
                                ui.horizontal(|ui| {
                                    ui.label(
                                        RichText::new(&msg.username)
                                            .color(Color32::from_rgb(114, 137, 218))
                                            .strong(),
                                    );
                                    ui.label(
                                        RichText::new(format_time(&msg.created_at))
                                            .weak()
                                            .size(10.0),
                                    );
                                });
                                // Message body
                                ui.label(&msg.content);
                                ui.add_space(6.0);
                            }
                            ui.add_space(4.0);
                        });
                }
            }
        });

        // ── Apply deferred actions ────────────────────────────────────────────

        if go_back {
            if let Screen::Chat(ref s) = self.screen {
                s.send_cmd(NetCmd::Disconnect);
            }
            self.screen = Screen::ServerList;
            return;
        }

        if let Some(ref rid) = toggle_room {
            if let Screen::Chat(ref mut s) = self.screen {
                if s.expanded_rooms.contains(rid) {
                    s.expanded_rooms.remove(rid);
                } else {
                    s.expanded_rooms.insert(rid.clone());
                }
            }
        }

        if let Some(room_id) = select_room {
            if let Screen::Chat(ref mut s) = self.screen {
                let already_loaded = s.boards.iter().any(|b| b.room_id == room_id);
                if !already_loaded && !s.loading_boards {
                    s.loading_boards = true;
                    s.send_cmd(NetCmd::FetchBoards(room_id.clone()));
                }
                s.selected_room = Some(room_id);
            }
        }

        if let Some(board_id) = select_board {
            if let Screen::Chat(ref mut s) = self.screen {
                if s.selected_board.as_deref() != Some(&board_id) {
                    s.selected_board = Some(board_id.clone());
                    s.messages.clear();
                    s.send_cmd(NetCmd::SubscribeBoard(board_id));
                }
            }
        }

        if let Some((board_id, content)) = do_send {
            if let Screen::Chat(ref s) = self.screen {
                s.send_cmd(NetCmd::SendMessage { board_id, content });
            }
        }
    }
}

// ── Helpers ───────────────────────────────────────────────────────────────────

fn format_time(ts: &str) -> String {
    use chrono::{DateTime, Local, Timelike};
    DateTime::parse_from_rfc3339(ts)
        .map(|dt| {
            let local: DateTime<Local> = dt.into();
            format!("  {:02}:{:02}", local.hour(), local.minute())
        })
        .unwrap_or_default()
}
