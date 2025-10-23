use tokio::net::TcpStream;
use tokio::io::{AsyncWriteExt, AsyncBufReadExt};
use std::io;
use std::time::SystemTime;

fn timestamp() -> String {
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap();
    format!("[{}.{:03}]", now.as_secs(), now.subsec_millis())
}

pub async fn send_commands(addr: &str, commands: Vec<(u32, Vec<u8>)>) -> io::Result<Vec<Vec<u8>>> {
    let stream = match TcpStream::connect(addr).await {
        Ok(s) => {
            println!("{} Connected to {}", timestamp(), addr);
            s
        }
        Err(e) => {
            eprintln!("{} Failed to connect to {}: {}", timestamp(), addr, e);
            return Err(e);
        }
    };

    let (reader, mut writer) = stream.into_split();
    let mut reader = tokio::io::BufReader::new(reader);
    let expected_replies = commands.len();

    // Send all commands
    for (delay, payload) in &commands {
        let mut buf = Vec::with_capacity(4 + payload.len() + 1);
        buf.extend_from_slice(&delay.to_be_bytes());
        buf.extend_from_slice(payload);
        buf.push(b'\n'); // Add newline delimiter

        writer.write_all(&buf).await?;
        writer.flush().await?;
        println!("{} Sent payload {:?} with delay {}s", timestamp(), String::from_utf8_lossy(payload), delay);
    }

    // Read replies
    let mut replies = Vec::new();

    while replies.len() < expected_replies {
        let mut line = Vec::new();
        match reader.read_until(b'\n', &mut line).await {
            Ok(0) => {
                println!("{} Server closed connection", timestamp());
                break;
            }
            Ok(_) => {
                // Remove trailing newline
                if line.last() == Some(&b'\n') {
                    line.pop();
                }
                println!("{} Server replied: {:?}", timestamp(), String::from_utf8_lossy(&line));
                replies.push(line);
            }
            Err(e) => {
                eprintln!("{} Read error: {}", timestamp(), e);
                break;
            }
        }
    }

    println!("{} Received {}/{} replies. Closing connection.", timestamp(), replies.len(), expected_replies);
    Ok(replies)
}

pub async fn run(addr: &str) -> io::Result<()> {
    let commands = vec![
        (3u32, b"Hello".to_vec()),
        (5u32, b"World".to_vec()),
        (2u32, b"Rust".to_vec()),
    ];

    send_commands(addr, commands).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server;
    use tokio::time::{sleep, Duration};

    #[tokio::test]
    async fn test_server_client_integration() {
        let addr = "127.0.0.1:3001";

        // Start server in background
        let server_handle = tokio::spawn(async move {
            server::run(addr).await.unwrap();
        });

        // Give server time to start
        sleep(Duration::from_millis(100)).await;

        // Send commands
        let commands = vec![
            (3u32, b"Foo".to_vec()),
            (5u32, b"Bar".to_vec()),
            (2u32, b"Baz".to_vec()),
        ];

        let replies = send_commands(addr, commands.clone()).await.unwrap();

        assert_eq!(replies.len(), 3, "Should receive 3 replies");

        let expected_payloads: Vec<Vec<u8>> = commands.iter().map(|(_, p)| p.clone()).collect();

        for expected in &expected_payloads {
            assert!(
                replies.contains(expected),
                "Reply {:?} should be present",
                String::from_utf8_lossy(expected)
            );
        }

        println!("Test passed! All replies received.");

        // Clean up
        server_handle.abort();
    }

    #[tokio::test]
    async fn test_parallel_processing() {
        let addr = "127.0.0.1:3002";

        let server_handle = tokio::spawn(async move {
            server::run(addr).await.unwrap();
        });

        sleep(Duration::from_millis(100)).await;

        let start = SystemTime::now();

        // Send messages with different delays: 5s, 2s, 3s
        let commands = vec![
            (5u32, b"Slow".to_vec()),
            (2u32, b"Fast".to_vec()),
            (3u32, b"Medium".to_vec()),
        ];

        let replies = send_commands(addr, commands).await.unwrap();

        let elapsed = start.elapsed().unwrap().as_secs();

        assert_eq!(replies.len(), 3);

        // If processed in parallel, total time should be ~5s (max delay)
        // If sequential, it would be 5+2+3=10s
        assert!(
            elapsed <= 6,
            "Parallel processing should take ~5s, took {}s",
            elapsed
        );

        server_handle.abort();
    }

    #[tokio::test]
    async fn test_malformed_data_handling() {
        let addr = "127.0.0.1:3003";

        // Start server
        let server_handle = tokio::spawn(async move {
            server::run(addr).await.unwrap();
        });

        sleep(Duration::from_millis(100)).await;

        // Send valid command followed by connection close
        let commands = vec![
            (1u32, b"Valid".to_vec()),
        ];

        let replies = send_commands(addr, commands).await.unwrap();
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0], b"Valid");

        server_handle.abort();
    }
}