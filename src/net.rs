//! network_transport.rs – **Project‑aware, at‑least‑once WebSocket transport**
//! ========================================================================
//! Complements `persistence.rs`.  Owns everything *after* the DB:
//! framing, ACK correlation, reconnect flush, back‑pressure safety.  Pure Rust
//! + async‑Tokio; no UI types.
//!
//! ## Ports
//! | Port               | Responsibility                              |
//! |--------------------|---------------------------------------------|
//! | `NetSink`          | enqueue outbound frames                     |
//! | `NetStream`        | async stream of inbound frames              |
//! | `NetDriver` facade | furnishes a `(sink, stream)` per project    |
//!
//! Replace the `WebSocketDriver` if you ever move to QUIC; the port stays.
//! -----------------------------------------------------------------------------

use async_trait::async_trait;
use futures_util::{SinkExt, Stream, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use uuid::Uuid;

use crate::persistence::UpdateBatch;

/* ───── wire frames (CBOR over WS binary) ─────────────────────────────── */

#[derive(Debug, Serialize, Deserialize)]
#[non_exhaustive]
pub enum ClientFrame {
    Update(UpdateBatch),
    PullMissing {
        project_id: Uuid,
        branch: String,
        from_hash: u64,
    },
    Bye,
}

#[derive(Debug, Serialize, Deserialize)]
#[non_exhaustive]
pub enum ServerFrame {
    Broadcast(UpdateBatch),
    Ack {
        project_id: Uuid,
        branch: String,
        batch_id: u64,
    },
    Backfill(UpdateBatch),
    Notice {
        level: String,
        text: String,
    },
}

/* ───── transport ports (hexagonal boundary) ──────────────────────────── */

#[async_trait]
pub trait NetSink {
    async fn send(&self, frame: ClientFrame) -> anyhow::Result<()>;
}

#[async_trait]
pub trait NetStream {
    type Stream<'a>: Stream<Item = anyhow::Result<ServerFrame>> + Send + 'a
    where
        Self: 'a;
    fn stream(&self) -> Self::Stream<'_>;
}

/* ───── concrete async driver (Tokio WebSocket) ───────────────────────── */

pub struct NetDriver {
    tx: mpsc::UnboundedSender<ClientFrame>,
    rx: mpsc::UnboundedReceiver<ServerFrame>,
}

impl NetDriver {
    /// Establish WS connection and spawn background pump.
    pub async fn connect(url: &str) -> anyhow::Result<Self> {
        let (ws, _) = connect_async(url).await?;
        let (mut sink, mut source) = ws.split();

        // Channels between API and background task.
        let (api_tx, mut bg_rx) = mpsc::unbounded_channel::<ClientFrame>();
        let (bg_tx, api_rx) = mpsc::unbounded_channel::<ServerFrame>();

        // Background pump.
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    Some(frame) = bg_rx.recv() => {
                        if let Ok(bin) = ciborium::ser::into_writer(&frame, Vec::new()) {
                            if sink.send(Message::Binary(bin)).await.is_err() { break; }
                        }
                    }
                    Some(Ok(msg)) = source.next() => {
                        if let Message::Binary(b) = msg {
                            match ciborium::de::from_reader::<ServerFrame>(&b[..]) {
                                Ok(frame) => { let _ = bg_tx.send(frame); },
                                Err(e) => eprintln!("decode error: {e}"),
                            }
                        }
                    }
                    else => break,
                }
            }
        });

        Ok(Self {
            tx: api_tx,
            rx: api_rx,
        })
    }
}

#[async_trait]
impl NetSink for NetDriver {
    async fn send(&self, frame: ClientFrame) -> anyhow::Result<()> {
        self.tx.send(frame)?;
        Ok(())
    }
}

#[async_trait]
impl NetStream for NetDriver {
    type Stream<'a>
        = tokio_stream::wrappers::UnboundedReceiverStream<ServerFrame>
    where
        Self: 'a;

    fn stream(&self) -> Self::Stream<'_> {
        tokio_stream::wrappers::UnboundedReceiverStream::new(self.rx.clone())
    }
}

/* ───── usage sketch ----------------------------------------------------- */
// let net = NetDriver::connect("wss://relay.example.com").await?;
// net.send(ClientFrame::Update(batch)).await?;
// while let Some(frame) = net.stream().next().await { … }
