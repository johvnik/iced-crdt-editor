//! client.rs  –  Iced main-branch + Loro 1.5.x + simple WS sync
//! cargo add iced --git https://github.com/iced-rs/iced --branch main --features=pure,tokio
//! cargo add loro@^1.5 tokio_tungstenite futures-util uuid tokio --features=rt-multi-thread,macros

use futures_util::{SinkExt, StreamExt};
use iced::{
    Element, Task,
    widget::{container, text_editor},
};
use loro::{LoroDoc, VersionVector};
use tokio::{
    spawn,
    sync::mpsc::{self, UnboundedReceiver, UnboundedSender},
};
use tokio_tungstenite::connect_async;
use uuid::Uuid;

/* ─── messages ──────────────────────────────────────────────────────────── */

#[derive(Debug, Clone)]
enum NetEvt {
    Remote(Vec<u8>),
    Ack,
    Connected,
    Disconnected,
}

#[derive(Debug, Clone)]
enum Msg {
    Edit(text_editor::Action),
    Net(NetEvt),
}

/* ─── UI-only status enum ───────────────────────────────────────────────── */

#[derive(Debug, Default)]
enum ConnectionState {
    #[default]
    Offline,
    Connecting,
    Online,
    Synced,
}

/* ─── application model ─────────────────────────────────────────────────── */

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
    /* -- constructor ------------------------------------------------------ */
    fn new() -> (Self, Task<Msg>) {
        /* Loro document with a root `content` text */
        let doc = {
            let d = LoroDoc::new();
            d.get_text("content");
            d.commit();
            d
        };

        /* channels to the WS task */
        let (to_sock_tx, to_sock_rx) = mpsc::unbounded_channel::<Vec<u8>>();
        let (net_tx, net_rx) = mpsc::unbounded_channel::<NetEvt>();

        /* spawn the socket loop on Tokio */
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

    /* -- update ----------------------------------------------------------- */
    fn update(s: &mut Self, msg: Msg) -> Task<Msg> {
        /* helper to apply a remote update and refresh the widget */
        let mut apply_remote = |bytes: Vec<u8>| {
            if s.doc.import(&bytes).is_ok() {
                let new_text = s.doc.get_text("content").to_string();
                s.content = text_editor::Content::with_text(&new_text);
            }
        };

        match msg {
            /* local keystroke */
            Msg::Edit(action) => {
                let before = s.content.text();
                s.content.perform(action);
                let after = s.content.text();

                if before != after {
                    let txt = s.doc.get_text("content");
                    txt.delete(0, before.len()).unwrap();
                    txt.insert(0, &after).unwrap();
                    s.doc.commit();

                    let diff = s.doc.export_from(&s.since); // Vec<u8>
                    if !diff.is_empty() {
                        let _ = s.to_socket.send(diff);
                        s.since = s.doc.oplog_vv(); // new API
                    }
                }
            }

            /* network-side messages */
            Msg::Net(net) => match net {
                NetEvt::Remote(bin) => apply_remote(bin),
                NetEvt::Ack => s.conn = ConnectionState::Synced,
                NetEvt::Connected => s.conn = ConnectionState::Online,
                NetEvt::Disconnected => s.conn = ConnectionState::Offline,
            },
        }

        /* pull any already-queued NetEvts without blocking */
        let mut pending = Vec::new();
        while let Ok(evt) = s.from_socket.try_recv() {
            pending.push(evt);
        }
        for evt in pending {
            Model::update(s, Msg::Net(evt));
        }

        Task::none()
    }

    /* -- view ------------------------------------------------------------- */
    fn view(s: &Self) -> Element<Msg> {
        container(text_editor(&s.content).on_action(Msg::Edit))
            .padding(10)
            .into()
    }
}

/* ─── minimal socket task ───────────────────────────────────────────────── */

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
                if sink.send(bytes.into()).await.is_err() {
                    break;
                }
            }
            Some(Ok(msg)) = source.next() => {
                if msg.is_binary() {
                    let bin = msg.into_data().to_vec();
                    let _   = to_model.send(NetEvt::Remote(bin));
                } else if msg.is_text() && msg.to_text().unwrap_or_default().contains("\"ack\"") {
                    let _ = to_model.send(NetEvt::Ack);
                }
            }
            else => break,
        }
    }

    let _ = to_model.send(NetEvt::Disconnected);
}

/* ─── iced entry-point (Tokio is pulled in by the socket task) ──────────── */

fn main() -> iced::Result {
    iced::application(Model::new, Model::update, Model::view).run()
}
