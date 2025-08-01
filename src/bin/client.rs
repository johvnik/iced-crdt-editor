//! client.rs  –  Iced (main) + Loro 1.5.x + WS sync + background refresh
//! Build deps (for reference):
//!   cargo add iced --git https://github.com/iced-rs/iced --branch main --features=pure,tokio
//!   cargo add loro@^1.5 tokio_tungstenite futures-util tokio --features=rt-multi-thread,macros

use std::borrow::Cow;

use futures_util::{SinkExt, StreamExt};
use iced::{
    Element, Subscription, Task, time,
    widget::{container, text_editor},
};
use loro::{ExportMode, LoroDoc, VersionVector};
use tokio::{
    spawn,
    sync::mpsc::{self, UnboundedReceiver, UnboundedSender},
};
use tokio_tungstenite::connect_async;

/* ───── network events pumped from the socket task ─────────────────────── */

#[derive(Debug, Clone)]
enum NetEvt {
    Remote(Vec<u8>),
    Ack,
    Connected,
    Disconnected,
}

/* ───── messages handled by the Iced update loop ───────────────────────── */

#[derive(Debug, Clone)]
enum Msg {
    Edit(text_editor::Action),
    Tick, // heartbeat to repaint unfocused window
}

/* ───── connection state just for the title bar / UI --------------------- */

#[derive(Debug, Default)]
enum ConnectionState {
    #[default]
    Offline,
    Connecting,
    Online,
    Synced,
}

/* ───── application model ──────────────────────────────────────────────── */

#[derive(Debug)]
struct Model {
    content: text_editor::Content,
    doc: LoroDoc,
    since: VersionVector,
    conn: ConnectionState,

    to_socket: UnboundedSender<Vec<u8>>,
    from_socket: UnboundedReceiver<NetEvt>,
}

impl Model {
    /* ----- constructor --------------------------------------------------- */
    fn new() -> (Self, Task<Msg>) {
        let doc = {
            let d = LoroDoc::new();
            d.get_text("content");
            d.commit();
            d
        };

        let (to_sock_tx, to_sock_rx) = mpsc::unbounded_channel::<Vec<u8>>();
        let (net_tx, net_rx) = mpsc::unbounded_channel::<NetEvt>();

        spawn(socket_loop(
            "ws://127.0.0.1:9001".into(),
            to_sock_rx,
            net_tx,
        ));

        (
            Self {
                content: text_editor::Content::new(),
                doc,
                since: VersionVector::default(),
                conn: ConnectionState::Connecting,
                to_socket: to_sock_tx,
                from_socket: net_rx,
            },
            Task::none(),
        )
    }

    /* ----- drain NetEvt queue & refresh UI ------------------------------ */
    fn drain_queue(&mut self) {
        while let Ok(evt) = self.from_socket.try_recv() {
            match evt {
                NetEvt::Remote(bin) => {
                    if self.doc.import(&bin).is_ok() {
                        let new_text = self.doc.get_text("content").to_string();
                        self.content = text_editor::Content::with_text(&new_text);
                    }
                }
                NetEvt::Ack => self.conn = ConnectionState::Synced,
                NetEvt::Connected => self.conn = ConnectionState::Online,
                NetEvt::Disconnected => self.conn = ConnectionState::Offline,
            }
        }
    }

    /* ----- update -------------------------------------------------------- */
    fn update(s: &mut Self, msg: Msg) -> Task<Msg> {
        if let Msg::Edit(action) = msg {
            let before = s.content.text();
            s.content.perform(action);
            let after = s.content.text();

            if before != after {
                let txt = s.doc.get_text("content");
                txt.delete(0, before.len()).unwrap();
                txt.insert(0, &after).unwrap();
                s.doc.commit();

                if let Ok(diff) = s.doc.export(ExportMode::Updates {
                    from: Cow::Borrowed(&s.since), // <- wrap the vv in Cow
                }) {
                    if !diff.is_empty() {
                        let _ = s.to_socket.send(diff); // fire-and-forget
                        s.since = s.doc.oplog_vv(); // advance frontier
                    }
                }
            }
        }

        s.drain_queue(); // keep in-sync even when unfocused
        Task::none()
    }

    /* ----- view ---------------------------------------------------------- */
    fn view(s: &Self) -> Element<Msg> {
        container(text_editor(&s.content).on_action(Msg::Edit))
            .padding(10)
            .into()
    }

    /* ----- heartbeat every 30 ms → Msg::Tick ---------------------------- */
    fn subscription(_s: &Self) -> Subscription<Msg> {
        time::every(std::time::Duration::from_millis(30)).map(|_| Msg::Tick)
    }
}

/* ───── socket task: WebSocket ←→ Tokio mpsc ----------------------------- */

async fn socket_loop(
    url: String,
    mut from_model: UnboundedReceiver<Vec<u8>>,
    to_model: UnboundedSender<NetEvt>,
) {
    let Ok((ws, _)) = connect_async(url).await else {
        let _ = to_model.send(NetEvt::Disconnected);
        return;
    };
    let _ = to_model.send(NetEvt::Connected);

    let (mut sink, mut source) = ws.split();

    loop {
        tokio::select! {
            Some(bytes) = from_model.recv() => {
                if sink.send(bytes.into()).await.is_err() { break; }
            }
            Some(Ok(msg)) = source.next() => {
                if msg.is_binary() {
                    let bin = msg.into_data().to_vec();
                    let _ = to_model.send(NetEvt::Remote(bin));
                } else if msg.is_text() && msg.to_text().unwrap_or_default().contains("\"ack\"") {
                    let _ = to_model.send(NetEvt::Ack);
                }
            }
            else => break,
        }
    }
    let _ = to_model.send(NetEvt::Disconnected);
}

/* ───── iced entry-point with subscription wired-in ---------------------- */

fn main() -> iced::Result {
    iced::application(Model::new, Model::update, Model::view)
        .subscription(Model::subscription)
        .run()
}
