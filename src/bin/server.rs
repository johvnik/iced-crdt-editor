use futures_util::{SinkExt, StreamExt};
// use serde::{Deserialize, Serialize};
use tokio::{
    net::{TcpListener, TcpStream},
    select,
    sync::broadcast,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use uuid::Uuid;

const CHANNEL_CAPACITY: usize = 256;
const BIND_ADDR: &str = "127.0.0.1:9001";

/// Internal relay envelope
#[derive(Clone)]
struct RelayMsg {
    sender: Uuid,
    payload: Message, // always Binary
}

#[tokio::main]
async fn main() -> tokio::io::Result<()> {
    let listener = TcpListener::bind(BIND_ADDR).await?;
    println!("⚡ WebSocket relay on ws://{BIND_ADDR}");

    let (tx, _) = broadcast::channel::<RelayMsg>(CHANNEL_CAPACITY);

    loop {
        let (stream, _) = listener.accept().await?;
        let peer_id = Uuid::new_v4();
        let tx_clone = tx.clone();
        let mut rx = tx.subscribe();

        tokio::spawn(async move {
            if let Err(e) = handle_conn(peer_id, stream, tx_clone, &mut rx).await {
                eprintln!("client {peer_id} error: {e}");
            }
        });
    }
}

async fn handle_conn(
    me: Uuid,
    stream: TcpStream,
    tx: broadcast::Sender<RelayMsg>,
    rx: &mut broadcast::Receiver<RelayMsg>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let ws = accept_async(stream).await?;
    let (mut sink, mut source) = ws.split();

    loop {
        select! {
            // inbound from *this* client
            incoming = source.next() => match incoming {
                Some(Ok(msg)) if msg.is_binary() => {
                    // fan-out to others
                    let _ = tx.send(RelayMsg{ sender: me, payload: msg });
                    // ack back to sender
                    sink.send(Message::Text(r#"{"type":"ack"}"#.into())).await?;
                }
                Some(Ok(_)) => {}                // ignore pings/pongs
                Some(Err(e)) => return Err(Box::new(e)),
                None => break,
            },

            // outbound from *other* clients
            Ok(relay) = rx.recv() => {
                if relay.sender != me {
                    sink.send(relay.payload.clone()).await?;
                }
            }
        }
    }
    Ok(())
}
