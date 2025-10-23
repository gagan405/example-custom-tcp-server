use tokio::io::{AsyncReadExt, AsyncBufReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, Duration};
use std::sync::Arc;
use tokio::sync::Mutex;
use crate::util::timestamp;

const MAX_DELAY_SECONDS: u32 = 3600; // 1 hour
const MAX_PAYLOAD_SIZE: usize = 10 * 1024 * 1024; // 10MB

async fn handle_client(stream: TcpStream, client_addr: std::net::SocketAddr) -> std::io::Result<()> {
    let (reader, writer) = stream.into_split();
    let writer = Arc::new(Mutex::new(writer));
    let mut reader = tokio::io::BufReader::new(reader);

    loop {
        // Read 4-byte delay
        let mut delay_bytes = [0u8; 4];
        match reader.read_exact(&mut delay_bytes).await {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                println!("{} Client {} disconnected", timestamp(), client_addr);
                break;
            }
            Err(e) => {
                eprintln!("{} Error reading delay from {}: {}", timestamp(), client_addr, e);
                return Err(e);
            }
        }
        let delay = u32::from_be_bytes(delay_bytes);

        // Validate delay
        if delay > MAX_DELAY_SECONDS {
            eprintln!("{} Client {} sent invalid delay: {}s (max: {}s)",
                      timestamp(), client_addr, delay, MAX_DELAY_SECONDS);
            break;
        }

        // Read payload until delimiter
        let mut payload = Vec::new();
        match reader.read_until(b'\n', &mut payload).await {
            Ok(0) => {
                println!("{} Client {} disconnected", timestamp(), client_addr);
                break;
            }
            Ok(n) => {
                if n > MAX_PAYLOAD_SIZE {
                    eprintln!("{} Client {} sent payload too large: {} bytes",
                              timestamp(), client_addr, n);
                    break;
                }
            }
            Err(e) => {
                eprintln!("{} Error reading payload from {}: {}", timestamp(), client_addr, e);
                return Err(e);
            }
        }

        // Remove trailing newline
        if payload.last() == Some(&b'\n') {
            payload.pop();
        }

        if payload.is_empty() {
            eprintln!("{} Client {} sent empty payload", timestamp(), client_addr);
            continue;
        }

        println!("{} Payload received: {:?}", timestamp(), String::from_utf8_lossy(&payload));

        // Spawn task to handle delay and response
        let writer_clone = Arc::clone(&writer);
        tokio::spawn(async move {
            sleep(Duration::from_secs(delay as u64)).await;

            let mut writer_guard = writer_clone.lock().await;
            if let Err(e) = writer_guard.write_all(&payload).await {
                eprintln!("{} Failed to send reply: {}", timestamp(), e);
                return;
            }
            if let Err(e) = writer_guard.write_all(b"\n").await {
                eprintln!("{} Failed to send newline: {}", timestamp(), e);
                return;
            }
            if let Err(e) = writer_guard.flush().await {
                eprintln!("{} Failed to flush: {}", timestamp(), e);
                return;
            }
            println!("{} Reply sent for {:?}", timestamp(), String::from_utf8_lossy(&payload));
        });
    }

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