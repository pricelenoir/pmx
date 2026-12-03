//! Feed client: connect to `pmx serve`'s Unix socket, forward parsed messages,
//! reconnect forever. The server resends full state on every connect.

use std::path::PathBuf;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::UnixStream;
use tokio::sync::mpsc::Sender;

use crate::proto::{self, Msg};

#[derive(Debug)]
pub enum NetEvent {
    Up,
    Down(String),
    Msg(Msg),
    /// A line that didn't parse: skipped, not a reason to reconnect (the resent state would hold it again).
    Bad(String),
}

pub async fn run(path: PathBuf, tx: Sender<NetEvent>) {
    loop {
        let reason = match UnixStream::connect(&path).await {
            Ok(stream) => {
                if tx.send(NetEvent::Up).await.is_err() {
                    return;
                }
                let mut lines = BufReader::new(stream).lines();
                loop {
                    match lines.next_line().await {
                        Ok(Some(line)) => match proto::parse(&line) {
                            Ok(msg) => {
                                if tx.send(NetEvent::Msg(msg)).await.is_err() {
                                    return;
                                }
                            }
                            Err(e) => {
                                if tx.send(NetEvent::Bad(e.to_string())).await.is_err() {
                                    return;
                                }
                            }
                        },
                        Ok(None) => break "server closed".to_string(),
                        Err(e) => break e.to_string(),
                    }
                }
            }
            Err(e) => e.to_string(),
        };
        if tx.send(NetEvent::Down(reason)).await.is_err() {
            return;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn a_bad_line_is_skipped_not_a_reconnect() {
        let path = std::env::temp_dir().join(format!("pmx-net-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        tokio::spawn(run(path.clone(), tx));
        let (mut conn, _) = listener.accept().await.unwrap();
        conn.write_all(
            b"{\"t\":\"forecast\",\"model\":\"m\",\"ticker\":\"T\",\"p\":null,\"ts_ms\":1,\"data_ts_ms\":1}\n",
        )
        .await
        .unwrap();
        conn.write_all(b"{\"t\":\"synced\"}\n").await.unwrap();
        assert!(matches!(rx.recv().await, Some(NetEvent::Up)));
        assert!(matches!(rx.recv().await, Some(NetEvent::Bad(_))));
        assert!(matches!(rx.recv().await, Some(NetEvent::Msg(_))), "the connection carried on");
        let _ = std::fs::remove_file(&path);
    }
}
