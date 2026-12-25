//! Upgrade validation and Tokio WebSocket framing.

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use tokio::net::TcpStream;

use crate::{Request, Response};

/// Validate the RFC 6455 offer before admitting a participant.
pub fn handshake_response(req: &Request) -> Option<Response> {
    let key = req.header("sec-websocket-key")?;
    if req.method != crate::Method::Get
        || !req.is_websocket_upgrade()
        || !req.header("connection")?.split(',').any(|v| v.trim().eq_ignore_ascii_case("upgrade"))
        || req.header("sec-websocket-version") != Some("13")
        || B64.decode_slice(key, &mut [0; 24]) != Ok(16)
        || req.headers.iter().filter(|(k, _)| k == "sec-websocket-key").count() != 1
    {
        return None;
    }
    Some(
        Response::new(101)
            .header("connection", "Upgrade")
            .header("upgrade", "websocket")
            .header("sec-websocket-accept", sockudo_ws::handshake::generate_accept_key(key)),
    )
}

/// Upgrade an accepted request's socket into a split sockudo-ws stream.
///
/// `leftover` are bytes read past the HTTP head (a client may pipeline its first
/// frame). The writer half is driven by a background Tokio task, so reads and
/// writes proceed concurrently.
pub fn into_split(stream: TcpStream, leftover: Vec<u8>, max_message: usize) -> (WsReader, WsWriter) {
    let config = sockudo_ws::Config::builder().max_message_size(max_message).max_frame_size(max_message).build();
    let leftover = (!leftover.is_empty()).then(|| bytes::Bytes::from(leftover));
    sockudo_ws::WebSocketStream::from_raw_with_leftover(stream, sockudo_ws::Role::Server, config, leftover).split()
}

pub type WsReader = sockudo_ws::SplitReader<TcpStream>;
pub type WsWriter = sockudo_ws::SplitWriter<TcpStream>;
pub use sockudo_ws::Message;

#[cfg(test)]
mod tests {

    #[test]
    fn rfc_accept_key() {
        assert_eq!(
            sockudo_ws::handshake::generate_accept_key("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );
    }
}
