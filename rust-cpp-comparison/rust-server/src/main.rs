use std::{
    collections::{HashMap, HashSet},
    env,
    error::Error,
    sync::{Arc, Mutex},
};

use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::mpsc,
};

#[derive(Default)]
struct BrokerState {
    clients: HashMap<u64, mpsc::UnboundedSender<String>>,
    topics: HashMap<String, HashSet<u64>>,
}

#[derive(Default)]
struct Broker {
    state: Mutex<BrokerState>,
}

impl Broker {
    fn add_client(&self, client_id: u64, sender: mpsc::UnboundedSender<String>) {
        self.state.lock().expect("broker mutex poisoned")
            .clients.insert(client_id, sender);
    }

    fn subscribe(&self, client_id: u64, topic: &str) {
        let mut state = self.state.lock().expect("broker mutex poisoned");
        state.topics.entry(topic.to_owned()).or_default().insert(client_id);
    }

    fn unsubscribe(&self, client_id: u64, topic: &str) {
        let mut state = self.state.lock().expect("broker mutex poisoned");
        if let Some(subscribers) = state.topics.get_mut(topic) {
            subscribers.remove(&client_id);
            if subscribers.is_empty() {
                state.topics.remove(topic);
            }
        }
    }

    fn publish(&self, topic: &str, message: &str) {
        // Clone the senders while holding the lock, then release it before any await.
        let senders: Vec<mpsc::UnboundedSender<String>> = {
            let state = self.state.lock().expect("broker mutex poisoned");
            state.topics.get(topic)
                .map(|ids| ids.iter()
                    .filter_map(|id| state.clients.get(id).cloned())
                    .collect())
                .unwrap_or_default()
        };

        let outgoing = format!("MESSAGE {topic} {message}\n");
        for sender in senders {
            if sender.send(outgoing.clone()).is_err() {
                eprintln!("A client disconnected while a message was being queued.");
            }
        }
    }

    fn remove_client(&self, client_id: u64) {
        let mut state = self.state.lock().expect("broker mutex poisoned");
        state.clients.remove(&client_id);

        state.topics.retain(|_, subscribers| {
            subscribers.remove(&client_id);
            !subscribers.is_empty()
        });
    }

    fn client_count(&self) -> usize {
        self.state.lock().expect("broker mutex poisoned").clients.len()
    }
}

async fn handle_client(
    stream: TcpStream,
    client_id: u64,
    broker: Arc<Broker>,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    stream.set_nodelay(true)?;   //dodato
    let (reader, mut writer) = stream.into_split();
    let mut lines = BufReader::new(reader).lines();

    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    broker.add_client(client_id, tx);

    // A dedicated writer task serializes outgoing messages for this connection.
    let writer_task = tokio::spawn(async move {
        while let Some(message) = rx.recv().await {
            if writer.write_all(message.as_bytes()).await.is_err() {
                break;
            }
        }
    });

    println!("Client {client_id} connected. Active clients: {}", broker.client_count());

    loop {  //izmenjeno
        let line = match lines.next_line().await {
            Ok(Some(line)) => line,
            Ok(None) => break,
            Err(e) => { eprintln!("Client {client_id} read error: {e}"); break; }
        };
        let line = line.trim_end_matches('\r');
        let mut parts = line.splitn(3, ' ');
        let command = parts.next().unwrap_or("");
        let topic = parts.next().unwrap_or("");

        match command {
            "SUBSCRIBE" if !topic.is_empty() && parts.next().is_none() => {
                broker.subscribe(client_id, topic);
                // Acknowledgements are useful for interactive clients and tests.
                // They are not part of the message-broadcast count.
                // Send through the same queue to preserve write ordering.
                // The sender is obtained from the broker's client registry.
                let ack = format!("OK SUBSCRIBE {topic}\n");
                let sender = {
                    let state = broker.state.lock().expect("broker mutex poisoned");
                    state.clients.get(&client_id).cloned()
                };
                if let Some(sender) = sender {
                    let _ = sender.send(ack);
                }
            }
            "UNSUBSCRIBE" if !topic.is_empty() && parts.next().is_none() => {
                broker.unsubscribe(client_id, topic);
                let ack = format!("OK UNSUBSCRIBE {topic}\n");
                let sender = {
                    let state = broker.state.lock().expect("broker mutex poisoned");
                    state.clients.get(&client_id).cloned()
                };
                if let Some(sender) = sender {
                    let _ = sender.send(ack);
                }
            }
            "PUBLISH" if !topic.is_empty() => {
                let message = parts.next().unwrap_or("");
                broker.publish(topic, message);
                let ack = format!("OK PUBLISH {topic}\n");
                let sender = {
                    let state = broker.state.lock().expect("broker mutex poisoned");
                    state.clients.get(&client_id).cloned()
                };
                if let Some(sender) = sender {
                    let _ = sender.send(ack);
                }
            }
            _ => {
                let error = format!("ERROR Invalid command\n");
                let sender = {
                    let state = broker.state.lock().expect("broker mutex poisoned");
                    state.clients.get(&client_id).cloned()
                };
                if let Some(sender) = sender {
                    let _ = sender.send(error);
                }
            }
        }
    }

    broker.remove_client(client_id);
    writer_task.abort();

    println!("Client {client_id} disconnected. Active clients: {}", broker.client_count());
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 8)]
async fn main() -> Result<(), Box<dyn Error>> {
    let port: u16 = env::args().nth(1)
        .unwrap_or_else(|| "5555".to_string())
        .parse()?;

    let address = format!("0.0.0.0:{port}");
    let listener = TcpListener::bind(&address).await?;
    let broker = Arc::new(Broker::default());
    let next_client_id = Arc::new(std::sync::atomic::AtomicU64::new(1));

    println!("Rust/Tokio message server listening on {address}");
    println!("Worker threads: 8");

    loop {
        let (stream, peer) = listener.accept().await?;
        let client_id = next_client_id.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let broker = Arc::clone(&broker);

        tokio::spawn(async move {
            if let Err(error) = handle_client(stream, client_id, broker).await {
                eprintln!("Client {peer} error: {error}");
            }
        });
    }
}
