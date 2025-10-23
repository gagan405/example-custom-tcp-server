use tokio::net::TcpStream;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::{sleep, Duration};
use std::io;
use crate::util::timestamp;

pub async fn run(addr: &str) -> io::Result<()> {
    let mut stream = match TcpStream::connect(addr).await {
        Ok(s) => {
            println!("{} Connected to {}", timestamp(), addr);
            s
        }
        Err(e) => {
            eprintln!("{} Failed to connect to {}: {}", timestamp(), addr, e);
            return Err(e);
        }
    };

    // Send delay
    let delay = 2u32;
    stream.write_all(&delay.to_be_bytes()).await?;
    stream.flush().await?;
    println!("{} Sent delay: {}s", timestamp(), delay);

    // Spawn a task to read responses
    let (mut read_half, mut write_half) = stream.into_split();
    let reader_task = tokio::spawn(async move {
        let mut buf = vec![0u8; 8192];
        loop {
            match read_half.read(&mut buf).await {
                Ok(0) => {
                    println!("{} Server closed connection", timestamp());
                    break;
                }
                Ok(n) => {
                    println!("{} Received: {:?}", timestamp(), String::from_utf8_lossy(&buf[..n]));
                }
                Err(e) => {
                    eprintln!("{} Read error: {}", timestamp(), e);
                    break;
                }
            }
        }
    });

    // Send data in chunks with delays
    println!("{} Sending 'Hello' immediately...", timestamp());
    write_half.write_all(b"Hello").await?;
    write_half.flush().await?;

    println!("{} Waiting 3 seconds before sending ' World'...", timestamp());
    sleep(Duration::from_secs(3)).await;

    println!("{} Sending ' World'...", timestamp());
    write_half.write_all(b" World").await?;
    write_half.flush().await?;

    println!("{} Waiting 1 second before sending '!'...", timestamp());
    sleep(Duration::from_secs(1)).await;

    println!("{} Sending '!'...", timestamp());
    write_half.write_all(b"!").await?;
    write_half.flush().await?;

    // Wait a bit for final responses
    sleep(Duration::from_secs(1)).await;

    // Close connection
    drop(write_half);
    reader_task.await.ok();

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::SystemTime;
    use super::*;
    use crate::server;

    #[tokio::test]
    async fn test_streaming_behavior() {
        let addr = "127.0.0.1:5004";

        let server_handle = tokio::spawn(async move {
            server::run(addr).await.unwrap();
        });

        sleep(Duration::from_millis(100)).await;

        let start = SystemTime::now();

        let stream = TcpStream::connect(addr).await.unwrap();

        let (mut read_half, mut write_half) = stream.into_split();
        
        let reader_handle = tokio::spawn(async move {
            let mut responses = Vec::new();
            let mut buf = vec![0u8; 1024];

            while responses.len() < 2 {
                match read_half.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(n) => {
                        let data = buf[..n].to_vec();
                        let time = start.elapsed().unwrap().as_secs_f64();
                        println!("{} Received {:?} at t={:.1}s",
                                 timestamp(), String::from_utf8_lossy(&data), time);
                        responses.push((data, time));
                    }
                    Err(e) => {
                        eprintln!("{} Read error: {}", timestamp(), e);
                        break;
                    }
                }
            }
            responses
        });

        // Send 1 second delay
        write_half.write_all(&1u32.to_be_bytes()).await.unwrap();
        write_half.flush().await.unwrap();
        println!("{} Sent 1s delay at t={:.1}s", timestamp(), start.elapsed().unwrap().as_secs_f64());

        // Send "Hello" immediately
        write_half.write_all(b"Hello").await.unwrap();
        write_half.flush().await.unwrap();
        println!("{} Sent 'Hello' at t={:.1}s", timestamp(), start.elapsed().unwrap().as_secs_f64());

        // Wait 2 seconds, then send " World"
        sleep(Duration::from_secs(2)).await;
        write_half.write_all(b" World").await.unwrap();
        write_half.flush().await.unwrap();
        println!("{} Sent ' World' at t={:.1}s", timestamp(), start.elapsed().unwrap().as_secs_f64());

        // Get responses from reader task
        let responses = reader_handle.await.unwrap();

        assert_eq!(responses.len(), 2, "Should receive 2 responses");

        // First response: "Hello" at ~1s
        let (first_data, first_time) = &responses[0];
        assert_eq!(first_data, b"Hello");
        assert!(*first_time >= 0.9 && *first_time <= 1.5,
                "First response should arrive ~1s, got {:.1}s", first_time);

        // Second response: " World" at ~2s (immediately after sending)
        let (second_data, second_time) = &responses[1];
        assert_eq!(second_data, b" World");
        assert!(*second_time >= 1.9 && *second_time <= 2.5,
                "Second response should arrive ~2s, got {:.1}s", second_time);

        println!("Streaming test passed!");

        server_handle.abort();
    }
}