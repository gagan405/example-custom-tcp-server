use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, Duration};
use tokio::sync::mpsc;
use crate::util::timestamp;

const MAX_DELAY_SECONDS: u32 = 3600;

#[derive(Debug)]
enum Message {
    Delay(u32),
    Data(Vec<u8>),
    Eof,
}

async fn producer(mut reader: tokio::net::tcp::OwnedReadHalf, tx: mpsc::Sender<Message>, client_addr: std::net::SocketAddr) {
    // Read 4-byte delay first
    let mut delay_bytes = [0u8; 4];
    match reader.read_exact(&mut delay_bytes).await {
        Ok(_) => {
            let delay = u32::from_be_bytes(delay_bytes);
            if delay > MAX_DELAY_SECONDS {
                eprintln!("{} Client {} sent invalid delay: {}s", timestamp(), client_addr, delay);
                return;
            }
            println!("{} [Producer] Read delay: {}s", timestamp(), delay);
            tx.send(Message::Delay(delay)).await.ok();
        }
        Err(e) => {
            eprintln!("{} [Producer] Error reading delay: {}", timestamp(), e);
            return;
        }
    }

    // Read data chunks until EOF
    let mut buf = vec![0u8; 8192];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) => {
                println!("{} [Producer] EOF received", timestamp());
                tx.send(Message::Eof).await.ok();
                break;
            }
            Ok(n) => {
                let chunk = buf[..n].to_vec();
                println!("{} [Producer] Read {} bytes: {:?}", timestamp(), n, String::from_utf8_lossy(&chunk));
                if tx.send(Message::Data(chunk)).await.is_err() {
                    eprintln!("{} [Producer] Consumer dropped", timestamp());
                    break;
                }
            }
            Err(e) => {
                eprintln!("{} [Producer] Read error: {}", timestamp(), e);
                break;
            }
        }
    }
}

async fn consumer(mut writer: tokio::net::tcp::OwnedWriteHalf, mut rx: mpsc::Receiver<Message>, client_addr: std::net::SocketAddr) {
    // Wait for delay message first
    let delay = match rx.recv().await {
        Some(Message::Delay(d)) => d,
        other => {
            eprintln!("{} [Consumer] Expected delay, got {:?}", timestamp(), other);
            return;
        }
    };

    println!("{} [Consumer] Waiting {}s before echoing...", timestamp(), delay);
    sleep(Duration::from_secs(delay as u64)).await;
    println!("{} [Consumer] Delay passed, now echoing", timestamp());

    // Echo all data as it arrives
    while let Some(msg) = rx.recv().await {
        match msg {
            Message::Data(chunk) => {
                println!("{} [Consumer] Echoing {} bytes: {:?}",
                         timestamp(), chunk.len(), String::from_utf8_lossy(&chunk));
                if let Err(e) = writer.write_all(&chunk).await {
                    eprintln!("{} [Consumer] Write error: {}", timestamp(), e);
                    break;
                }
                if let Err(e) = writer.flush().await {
                    eprintln!("{} [Consumer] Flush error: {}", timestamp(), e);
                    break;
                }
            }
            Message::Eof => {
                println!("{} [Consumer] EOF, closing connection", timestamp());
                break;
            }
            Message::Delay(_) => {
                eprintln!("{} [Consumer] Unexpected delay message", timestamp());
                break;
            }
        }
    }

    println!("{} [Consumer] Done with client {}", timestamp(), client_addr);
}

async fn handle_client(stream: TcpStream, client_addr: std::net::SocketAddr) -> std::io::Result<()> {
    let (reader, writer) = stream.into_split();

    // Create channel for producer-consumer communication
    let (tx, rx) = mpsc::channel(100);

    // Spawn producer task (reads from socket, sends to channel)
    let producer_handle = tokio::spawn(async move {
        producer(reader, tx, client_addr).await;
    });

    // Spawn consumer task (receives from channel, writes to socket)
    let consumer_handle = tokio::spawn(async move {
        consumer(writer, rx, client_addr).await;
    });

    // Wait for both tasks to complete
    let _ = tokio::join!(producer_handle, consumer_handle);

    Ok(())
}

pub async fn run(addr: &str) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    println!("{} Server listening on {}", timestamp(), addr);

    loop {
        let (socket, addr) = listener.accept().await?;
        println!("{} New connection from {}", timestamp(), addr);

        tokio::spawn(async move {
            if let Err(e) = handle_client(socket, addr).await {
                eprintln!("{} Error with client {}: {}", timestamp(), addr, e);
            }
        });
    }
}