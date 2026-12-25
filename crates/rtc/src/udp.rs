//! Shard-local UDP media socket.
//!
//! Receive runs on Tokio. Transmit is synchronous and
//! batched: everything str0m produced while processing one input burst is
//! flushed with a single `sendmmsg(2)` on the non-blocking socket — the
//! cheapest way to emit many small datagrams (no per-packet SQE/CQE, no
//! awaiting). A full socket buffer (EAGAIN) drops the remainder, which RTP and
//! DTLS/SCTP retransmission tolerate by design.

use std::io;
use std::net::{SocketAddr, UdpSocket};
use std::os::fd::AsRawFd;

use socket2::{Domain, Protocol, Socket, Type};

/// Bind a UDP socket suitable for media: non-blocking, large buffers.
pub fn bind_media_socket(addr: SocketAddr, reuse_port: bool) -> io::Result<UdpSocket> {
    let sock = Socket::new(Domain::for_address(addr), Type::DGRAM, Some(Protocol::UDP))?;
    if addr.is_ipv6() {
        sock.set_only_v6(false).ok();
    }
    if reuse_port {
        sock.set_reuse_port(true)?;
    }
    // generous buffers smooth bursts (keyframes, fan-out)
    let _ = sock.set_recv_buffer_size(8 << 20);
    let _ = sock.set_send_buffer_size(8 << 20);
    sock.set_nonblocking(true)?;
    sock.bind(&addr.into())?;
    Ok(sock.into())
}

/// Outgoing datagram batch flushed with `sendmmsg`.
pub struct TxBatch {
    socket: UdpSocket,
    dests: Vec<socket2::SockAddr>,
    bufs: Vec<Vec<u8>>,
    /// recycled buffers handed back to str0m-free paths
    /// datagrams dropped because the socket buffer was full
    pub dropped: u64,
    /// datagrams with no route (ICE checks of pairs that cannot work)
    pub unroutable: u64,
    pub sent_packets: u64,
    pub sent_bytes: u64,
}

const BATCH: usize = 64;

impl TxBatch {
    pub fn new(socket: UdpSocket) -> Self {
        Self {
            socket,
            dests: Vec::with_capacity(BATCH),
            bufs: Vec::with_capacity(BATCH),
            dropped: 0,
            unroutable: 0,
            sent_packets: 0,
            sent_bytes: 0,
        }
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    #[inline]
    pub fn push(&mut self, dest: SocketAddr, data: Vec<u8>) {
        self.dests.push(dest.into());
        self.bufs.push(data);
        if self.bufs.len() >= BATCH {
            self.flush();
        }
    }

    pub fn is_empty(&self) -> bool {
        self.bufs.is_empty()
    }

    /// Send everything queued.
    pub fn flush(&mut self) {
        let mut start = 0;
        while start < self.bufs.len() {
            match sendmmsg(&self.socket, &self.dests[start..], &self.bufs[start..]) {
                Ok(0) => break,
                Ok(n) => {
                    self.sent_packets += n as u64;
                    self.sent_bytes += self.bufs[start..start + n].iter().map(|b| b.len() as u64).sum::<u64>();
                    start += n;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => {
                    if e.kind() != io::ErrorKind::WouldBlock {
                        // EINVAL/ENETUNREACH: ICE probing a pair that can't route
                        // (e.g. loopback socket → public candidate); expected
                        tracing::trace!("sendmmsg to {:?}: {e}", self.dests[start].as_socket());
                        // skip the offending datagram (e.g. EHOSTUNREACH) and continue
                        start += 1;
                        self.unroutable += 1;
                        continue;
                    }
                    self.dropped += (self.bufs.len() - start) as u64;
                    break;
                }
            }
        }
        self.dests.clear();
        self.bufs.clear();
    }
}

#[cfg(target_os = "linux")]
fn sendmmsg(sock: &UdpSocket, dests: &[socket2::SockAddr], bufs: &[Vec<u8>]) -> io::Result<usize> {
    let n = bufs.len().min(BATCH);
    let mut iovs: [libc::iovec; BATCH] =
        [libc::iovec { iov_base: std::ptr::null_mut(), iov_len: 0 }; BATCH];
    // SAFETY: mmsghdr is a plain C struct; zero is a valid initial state.
    let mut msgs: [libc::mmsghdr; BATCH] = unsafe { std::mem::zeroed() };
    for i in 0..n {
        iovs[i] = libc::iovec { iov_base: bufs[i].as_ptr() as *mut _, iov_len: bufs[i].len() };
        let hdr = &mut msgs[i].msg_hdr;
        hdr.msg_name = dests[i].as_ptr() as *mut _;
        hdr.msg_namelen = dests[i].len();
        hdr.msg_iov = &mut iovs[i];
        hdr.msg_iovlen = 1;
    }
    // SAFETY: all pointers reference live stack arrays / caller buffers for the call duration.
    let r = unsafe { libc::sendmmsg(sock.as_raw_fd(), msgs.as_mut_ptr(), n as _, libc::MSG_DONTWAIT as _) };
    if r < 0 { Err(io::Error::last_os_error()) } else { Ok(r as usize) }
}

#[cfg(not(target_os = "linux"))]
fn sendmmsg(sock: &UdpSocket, dests: &[socket2::SockAddr], bufs: &[Vec<u8>]) -> io::Result<usize> {
    sock.send_to(&bufs[0], dests[0].as_socket().unwrap()).map(|_| 1)
}

/// Extract the local (server) ufrag from a STUN binding request's USERNAME
/// (`"<server-ufrag>:<client-ufrag>"`). Returns `None` for non-STUN data.
pub fn stun_server_ufrag(pkt: &[u8]) -> Option<&str> {
    // STUN: top two bits 0, magic cookie at 4..8
    if pkt.len() < 20 || pkt[0] & 0xC0 != 0 || pkt[4..8] != [0x21, 0x12, 0xA4, 0x42] {
        return None;
    }
    let len = u16::from_be_bytes([pkt[2], pkt[3]]) as usize;
    let body = pkt.get(20..20 + len)?;
    let mut i = 0;
    while i + 4 <= body.len() {
        let typ = u16::from_be_bytes([body[i], body[i + 1]]);
        let alen = u16::from_be_bytes([body[i + 2], body[i + 3]]) as usize;
        let val = body.get(i + 4..i + 4 + alen)?;
        if typ == 0x0006 {
            let s = std::str::from_utf8(val).ok()?;
            return Some(s.split(':').next().unwrap_or(s));
        }
        i += 4 + alen.div_ceil(4) * 4;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stun_username() {
        let user = b"srvU:cliU";
        let mut p = vec![0x00, 0x01, 0, 0, 0x21, 0x12, 0xA4, 0x42];
        p.extend_from_slice(&[0u8; 12]);
        let mut attr = vec![0x00, 0x06, 0, user.len() as u8];
        attr.extend_from_slice(user);
        attr.resize(attr.len().div_ceil(4) * 4, 0);
        p[3] = attr.len() as u8;
        p.extend_from_slice(&attr);
        assert_eq!(stun_server_ufrag(&p), Some("srvU"));
        assert_eq!(stun_server_ufrag(&[0x80; 40]), None);
    }

    #[test]
    fn batch_sends() {
        let rx = UdpSocket::bind("127.0.0.1:0").unwrap();
        let tx = bind_media_socket("127.0.0.1:0".parse().unwrap(), false).unwrap();
        let mut b = TxBatch::new(tx);
        for i in 0..100u8 {
            b.push(rx.local_addr().unwrap(), vec![i; 10]);
        }
        b.flush();
        assert_eq!(b.sent_packets, 100);
        let mut buf = [0u8; 64];
        let (n, _) = rx.recv_from(&mut buf).unwrap();
        assert_eq!(n, 10);
    }
}
