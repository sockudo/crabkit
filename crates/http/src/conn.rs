//! A pending HTTP response can move to a room shard before the upgrade is
//! committed. Only the accepting control worker drives the HTTP connection.

use axum::response::{IntoResponse, Response as HttpResponse};
use hyper_util::rt::TokioIo;
use std::io;
use tokio::{
    net::TcpStream,
    sync::{mpsc, oneshot},
};

use crate::Response;

pub struct Conn {
    reply: Option<oneshot::Sender<HttpResponse>>,
    upgrade: hyper::upgrade::OnUpgrade,
    // Keep the accepting shard's admission permit through the whole session.
    _permit: mpsc::Sender<()>,
}

impl Conn {
    pub fn new(
        upgrade: hyper::upgrade::OnUpgrade,
        permit: mpsc::Sender<()>,
    ) -> (Self, oneshot::Receiver<HttpResponse>) {
        let (reply, rx) = oneshot::channel();
        (Self { reply: Some(reply), upgrade, _permit: permit }, rx)
    }

    pub fn respond(mut self, response: Response) {
        if let Some(tx) = self.reply.take() {
            let _ = tx.send(response.into_response());
        }
    }

    pub async fn upgrade(&mut self, response: Response) -> io::Result<(TcpStream, Vec<u8>)> {
        let tx = self.reply.take().ok_or_else(|| io::Error::other("upgrade already answered"))?;
        tx.send(response.into_response()).map_err(|_| io::Error::other("client disconnected"))?;
        let upgraded = (&mut self.upgrade).await.map_err(io::Error::other)?;
        let parts =
            upgraded.downcast::<TokioIo<TcpStream>>().map_err(|_| io::Error::other("unexpected HTTP transport"))?;
        // Register with this shard's reactor. Keep frames pipelined with the request.
        let stream = TcpStream::from_std(parts.io.into_inner().into_std()?)?;
        Ok((stream, parts.read_buf.to_vec()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Request, ws};
    use std::{convert::Infallible, time::Duration};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    // Exercise the HTTP codec and the upgrade boundary with real wire bytes.
    async fn exchange(bytes: &[u8]) -> Vec<u8> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let service = hyper::service::service_fn(|mut req: hyper::Request<hyper::body::Incoming>| async move {
            let upgrade = hyper::upgrade::on(&mut req);
            let request = req.map(axum::body::Body::new);
            let response = match Request::read(request, 4, Duration::from_millis(100)).await {
                Err(r) => r.into_response(),
                Ok(req) if req.is_websocket_upgrade() => {
                    let Some(response) = ws::handshake_response(&req) else {
                        return Ok::<_, Infallible>(Response::new(400).into_response());
                    };
                    let (mut conn, reply) = Conn::new(upgrade, mpsc::channel(1).0);
                    tokio::spawn(async move {
                        let (mut stream, mut bytes) = conn.upgrade(response).await.unwrap();
                        let n = bytes.len();
                        bytes.resize(6, 0);
                        stream.read_exact(&mut bytes[n..]).await.unwrap();
                        stream.write_all(&bytes).await.unwrap();
                    });
                    reply.await.unwrap()
                }
                Ok(req) => Response::new(200).body(req.body).into_response(),
            };
            Ok(response)
        });
        let task = tokio::spawn(
            hyper::server::conn::http1::Builder::new()
                .keep_alive(false)
                .serve_connection(TokioIo::new(server), service)
                .with_upgrades(),
        );
        client.write_all(bytes).await.unwrap();
        let mut result = Vec::new();
        tokio::time::timeout(Duration::from_secs(3), client.read_to_end(&mut result)).await.unwrap().unwrap();
        task.await.unwrap().unwrap();
        result
    }

    #[tokio::test]
    async fn enforce_body_limit_and_deadline() {
        let chunked = "POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n";
        assert!(exchange(format!("{chunked}4\r\ndata\r\n0\r\n\r\n").as_bytes()).await.ends_with(b"data"));
        assert!(
            exchange(format!("{chunked}3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n").as_bytes()).await.starts_with(b"HTTP/1.1 413")
        );
        assert!(exchange(b"POST / HTTP/1.1\r\nContent-Length: 5\r\n\r\n").await.starts_with(b"HTTP/1.1 413"));
        assert!(exchange(b"POST / HTTP/1.1\r\nContent-Length: 4\r\n\r\na").await.starts_with(b"HTTP/1.1 408"));
    }

    #[tokio::test]
    async fn preserve_upgrade_read_ahead_and_reject_bad_keys() {
        let offer = "GET /rtc HTTP/1.1\r\nConnection: keep-alive, Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\n";
        let key = "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n";
        let mut input = format!("{offer}{key}\r\n").into_bytes();
        input.extend_from_slice(b"\x81\x80mask");
        let response = exchange(&input).await;
        assert!(response.starts_with(b"HTTP/1.1 101"));
        assert!(response.ends_with(b"\r\n\r\n\x81\x80mask"));
        for bad in ["Sec-WebSocket-Key: YQ==\r\n".to_owned(), key.repeat(2)] {
            assert!(exchange(format!("{offer}{bad}\r\n").as_bytes()).await.starts_with(b"HTTP/1.1 400"));
        }
    }
}
