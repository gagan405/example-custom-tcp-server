mod server;
mod client;
mod util;

use std::env;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args: Vec<String> = env::args().collect();

    if args.len() < 2 {
        eprintln!("Usage: {} <server|client>", args[0]);
        std::process::exit(1);
    }

    match args[1].as_str() {
        "server" => {
            println!("Running in server mode...");
            server::run("127.0.0.1:3000").await
        }
        "client" => {
            println!("Running in client mode...");
            client::run("127.0.0.1:3000").await
        }
        _ => {
            eprintln!("Invalid mode. Use 'server' or 'client'");
            std::process::exit(1);
        }
    }
}