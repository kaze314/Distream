use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::sync::mpsc::Receiver;
use crate::media_server::media_data::StreamBite;

// 7 TS packets
const DATAGRAM: usize = 1316;
const BURST: usize = 16;
const MIN_SPREAD: Duration = Duration::from_millis(50);
const MAX_SPREAD: Duration = Duration::from_secs(2);

const BACKLOG_SLACK: usize = 3;

pub async fn playout_loop(mut bites: Receiver<Arc<StreamBite>>, target: String) {
    let socket = match UdpSocket::bind("0.0.0.0:0").await {
        Ok(s) => s,
        Err(e) => {
            println!("[play] could not open a socket: {e}");
            return;
        }
    };

    if let Err(e) = socket.connect(&target).await {
        println!("[play] {target} is not a usable address: {e}");
        return;
    }

    let port = target.split(':').next_back().unwrap_or("1234");
    println!("[play] streaming to udp://{target} - open udp://@:{port} in a player");

    let mut last: Option<Instant> = None;

    while let Some(bite) = bites.recv().await {
        let spread = last
            .map(|t| t.elapsed())
            .unwrap_or(MIN_SPREAD)
            .clamp(MIN_SPREAD, MAX_SPREAD);

        last = Some(Instant::now());


        let spread = if bites.len() > BACKLOG_SLACK { spread / 2 } else { spread };

        let datagrams = bite.chunks(DATAGRAM).len();
        let started = Instant::now();

        for (n, chunk) in bite.chunks(DATAGRAM).enumerate() {

            let _ = socket.send(chunk).await;

            if n % BURST != BURST - 1 {
                continue;
            }

            let due = spread.mul_f64((n + 1) as f64 / datagrams as f64);
            let elapsed = started.elapsed();
            if elapsed < due {
                tokio::time::sleep(due - elapsed).await;
            }
        }
    }

    println!("[play] nothing left to send");
}
