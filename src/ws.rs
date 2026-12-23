//! A WebSocket client (RFC 6455) that offers permessage-deflate (RFC 7692). From 2026-12-14 22:00 (Beijing) Predict refuses a
//! handshake that does not offer the compression — HTTP 400, which no retry mends —, and tungstenite reads no compressed
//! frame: hence this.
//!
//! - It opens over crate::http::connect (TCP_NODELAY, TLS), offering "permessage-deflate; client_max_window_bits" when asked
//!   to; the server's 101 is checked (Upgrade, Connection, Sec-WebSocket-Accept) and the extension it agreed to kept
//!   (`agreed`, in its own words).
//! - It reads the server's frames: a message gathered from its fragments and inflated when its first frame says it was
//!   compressed (RSV1) — one inflater for the connection's life, the server's window carried from message to message (a
//!   message that ends the server's stream, BFINAL, starts a fresh one) —, a text checked to be UTF-8, a ping answered with
//!   a pong at once; nothing over MAX_MESSAGE is taken, packed or unpacked.
//! - It writes text, pings and a close, masked and never compressed (a message may always go out as it is: RFC 7692 6).
//!
//! recv() may be dropped at any await (tokio::select!): what was read stays in the connection, and a pong owed goes out with
//! the next read or write — nothing is lost or written twice. A write that fails (or takes over SEND_S) is told by that write
//! and every one after it; a read goes on regardless — what came is still the server's.
use crate::http::{Stream, Url, http, user_agent};
use base64::Engine;
use flate2::{Decompress, FlushDecompress, Status};
use sha1::{Digest, Sha1};
use std::future::poll_fn;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};

/// The largest message taken: as it came, and once inflated.
pub const MAX_MESSAGE: usize = 4 << 20;
/// What the handshake offers when it is to compress.
pub const OFFER: &str = "permessage-deflate; client_max_window_bits";
/// How an error of a handshake the server refused begins (its answer was no 101: retrying soon will not mend it).
pub const REFUSED: &str = "握手被拒";
/// The end of each compressed message's data (RFC 7692 7.2.2): taken off by the sender, put back here.
const TAIL: [u8; 4] = [0x00, 0x00, 0xff, 0xff];
const GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const CHUNK: usize = 32 << 10;
const OPEN_S: u64 = 15;
/// A write given this long (s): a server that takes nothing in is a connection gone.
pub const SEND_S: u64 = 10;

/// A message from the server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Msg {
    Text(String),
    Binary(Vec<u8>),
    /// (answered already)
    Ping(Vec<u8>),
    Pong(Vec<u8>),
    /// the server closes: its code (None: it stated none) and its words
    Close(Option<u16>, String),
}

/// What came compressed: how many messages, their bytes as they came and once inflated.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Packed {
    pub messages: u64,
    pub wire: u64,
    pub inflated: u64,
}

/// A frame's head: FIN, RSV1 (compressed), the opcode; where its payload begins and its length.
struct Head {
    fin: bool,
    rsv1: bool,
    op: u8,
    at: usize,
    len: usize,
}

/// A message whose fragments are still coming.
struct Gather {
    text: bool,
    packed: bool,
    data: Vec<u8>,
}

pub struct Ws<S = Stream> {
    io: S,
    /// bytes read and not yet taken, from rpos
    rbuf: Vec<u8>,
    rpos: usize,
    chunk: Box<[u8]>,
    /// bytes to write, from wpos; written but not flushed
    wbuf: Vec<u8>,
    wpos: usize,
    unflushed: bool,
    /// why writing failed: nothing more goes out
    broken: Option<String>,
    gather: Option<Gather>,
    inflater: Option<Decompress>,
    /// the extension the server agreed to, in its words ("": none — every message comes as it is)
    pub agreed: String,
    pub packed: Packed,
    ended: bool,
}

/// A connection to ``url`` (ws:// or wss://), ``headers`` sent beside the handshake's own; offering permessage-deflate when
/// ``deflate``. 15 s to open.
pub async fn connect(url: &str, headers: &[(String, String)], deflate: bool) -> Result<Ws, String> {
    let parsed = Url::parse(url).map_err(|e| e.msg)?;
    let opening = async {
        let timeout = Duration::from_secs(OPEN_S);
        let (io, _) = crate::http::connect(parsed.https, &parsed.host, parsed.port, timeout, http().tls())
            .await
            .map_err(|e| e.to_string())?;
        handshake(io, &parsed, headers, deflate).await
    };
    tokio::time::timeout(Duration::from_secs(OPEN_S), opening)
        .await
        .map_err(|_| "timed out during opening handshake".to_string())?
}

/// The opening handshake over ``io`` (connected to ``url``'s host): the request, the server's 101 checked, the extension it
/// agreed to taken. What came after the answer's head is the frames' start.
pub async fn handshake<S: AsyncRead + AsyncWrite + Unpin>(
    mut io: S,
    url: &Url,
    headers: &[(String, String)],
    deflate: bool,
) -> Result<Ws<S>, String> {
    let key = base64::engine::general_purpose::STANDARD.encode(random_bytes::<16>());
    let host = if url.port == if url.https { 443 } else { 80 } { url.host.clone() } else { format!("{}:{}", url.host, url.port) };
    let mut ask = format!(
        "GET {} HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n\
         Sec-WebSocket-Version: 13\r\nUser-Agent: {}\r\n",
        url.path,
        user_agent()
    );
    if deflate {
        ask.push_str(&format!("Sec-WebSocket-Extensions: {OFFER}\r\n"));
    }
    for (name, value) in headers {
        // (the value is never said: it may be a key)
        if name.is_empty()
            || !name.bytes().all(|b| b.is_ascii_graphic() && b != b':')
            || value.bytes().any(|b| b < b' ' && b != b'\t')
        {
            return Err(format!("请求头 {} 不合规", name.escape_debug()));
        }
        ask.push_str(&format!("{name}: {value}\r\n"));
    }
    ask.push_str("\r\n");
    io.write_all(ask.as_bytes()).await.map_err(|e| e.to_string())?;
    io.flush().await.map_err(|e| e.to_string())?;
    // the answer's head (what follows it is the frames')
    let mut got: Vec<u8> = Vec::with_capacity(1024);
    let mut chunk = [0u8; 4096];
    let end = loop {
        let from = got.len().saturating_sub(3);
        let n = io.read(&mut chunk).await.map_err(|e| e.to_string())?;
        if n == 0 {
            return Err("握手时连接被关了".into());
        }
        got.extend_from_slice(&chunk[..n]);
        if let Some(i) = got[from..].windows(4).position(|w| w == b"\r\n\r\n") {
            break from + i + 4;
        }
        if got.len() > 16 << 10 {
            return Err("握手的应答头太长".into());
        }
    };
    let mut slots = [httparse::EMPTY_HEADER; 64];
    let mut answer = httparse::Response::new(&mut slots);
    if !matches!(answer.parse(&got[..end]), Ok(httparse::Status::Complete(_))) {
        return Err("握手的应答看不懂".into());
    }
    let code = answer.code.unwrap_or(0);
    if code != 101 {
        let words: String = answer.reason.unwrap_or("").chars().take(80).collect();
        return Err(format!("{REFUSED}：HTTP {code}{}", if words.is_empty() { String::new() } else { format!(" {words}") }));
    }
    let values = |name: &str| -> Vec<String> {
        answer
            .headers
            .iter()
            .filter(|h| h.name.eq_ignore_ascii_case(name))
            .map(|h| String::from_utf8_lossy(h.value).trim().to_string())
            .collect()
    };
    if !values("upgrade").iter().any(|v| v.eq_ignore_ascii_case("websocket")) {
        return Err("握手的应答没有 Upgrade: websocket".into());
    }
    if !values("connection").iter().any(|v| v.split(',').any(|t| t.trim().eq_ignore_ascii_case("upgrade"))) {
        return Err("握手的应答没有 Connection: Upgrade".into());
    }
    if values("sec-websocket-accept").first().map(String::as_str) != Some(accept_of(&key).as_str()) {
        return Err("握手的应答 Sec-WebSocket-Accept 不对".into());
    }
    let agreed = agreed_of(&values("sec-websocket-extensions"), deflate)?;
    Ok(Ws::over(io, agreed, got[end..].to_vec()))
}

/// The server's Sec-WebSocket-Accept for a handshake's key (RFC 6455 4.2.2).
pub fn accept_of(key: &str) -> String {
    base64::engine::general_purpose::STANDARD.encode(Sha1::digest(format!("{key}{GUID}").as_bytes()).as_slice())
}

/// The extension the server agreed to, from its Sec-WebSocket-Extensions ("": none). Only permessage-deflate, offered, and
/// once: anything else was never offered and fails the handshake (RFC 6455 9.1). Of its parameters only the window sizes
/// are looked at (8–15 bits, or none stated): an inflater with a 32 KiB window reads any of them, and the others ask
/// nothing of a side that sends nothing compressed.
fn agreed_of(values: &[String], offered: bool) -> Result<String, String> {
    let mut agreed = String::new();
    for ext in values.iter().flat_map(|v| v.split(',')).map(str::trim).filter(|e| !e.is_empty()) {
        let mut parts = ext.split(';').map(str::trim);
        let name = parts.next().unwrap_or("");
        if !name.eq_ignore_ascii_case("permessage-deflate") || !offered || !agreed.is_empty() {
            return Err(format!("握手的应答里有没要的扩展：{}", ext.chars().take(120).collect::<String>()));
        }
        for p in parts {
            let (k, v) = p.split_once('=').map(|(k, v)| (k.trim(), v.trim().trim_matches('"'))).unwrap_or((p, ""));
            let bits = k.eq_ignore_ascii_case("server_max_window_bits") || k.eq_ignore_ascii_case("client_max_window_bits");
            if bits && !v.is_empty() && !matches!(v.parse::<u8>(), Ok(8..=15)) {
                return Err(format!("握手的应答里压缩参数不对：{}", p.chars().take(60).collect::<String>()));
            }
        }
        agreed = ext.to_string();
    }
    Ok(agreed)
}

impl<S: AsyncRead + AsyncWrite + Unpin> Ws<S> {
    /// A connection over ``io`` whose handshake is done: ``agreed`` the extension ("": none), ``read`` what came after the
    /// handshake's answer.
    pub fn over(io: S, agreed: String, read: Vec<u8>) -> Ws<S> {
        Ws {
            io,
            rbuf: read,
            rpos: 0,
            chunk: vec![0; CHUNK].into_boxed_slice(),
            wbuf: Vec::new(),
            wpos: 0,
            unflushed: false,
            broken: None,
            gather: None,
            inflater: (!agreed.is_empty()).then(|| Decompress::new(false)),
            agreed,
            packed: Packed::default(),
            ended: false,
        }
    }

    /// The next message (None: the connection ended). A ping is answered here.
    pub async fn recv(&mut self) -> Option<Result<Msg, String>> {
        poll_fn(|cx| self.poll_recv(cx)).await
    }

    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Msg, String>>> {
        loop {
            match self.message() {
                Ok(Some(msg)) => return Poll::Ready(Some(Ok(msg))),
                Ok(None) => {}
                Err(e) => return Poll::Ready(Some(Err(e))),
            }
            if self.ended {
                return Poll::Ready(None);
            }
            // (a pong owed goes out as the socket takes it: a write that waits holds no read up, and one that fails is told
            // by the next write)
            let _ = self.poll_out(cx);
            let mut got = ReadBuf::new(&mut self.chunk[..]);
            match Pin::new(&mut self.io).poll_read(cx, &mut got) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Some(Err(e.to_string()))),
                Poll::Ready(Ok(())) if got.filled().is_empty() => self.ended = true,
                Poll::Ready(Ok(())) => {
                    if self.rpos == self.rbuf.len() {
                        self.rbuf.clear();
                        self.rpos = 0;
                        if self.rbuf.capacity() > 1 << 20 {
                            self.rbuf.shrink_to(CHUNK);
                        }
                    } else if self.rpos >= CHUNK {
                        self.rbuf.drain(..self.rpos);
                        self.rpos = 0;
                    }
                    self.rbuf.extend_from_slice(got.filled());
                }
            }
        }
    }

    /// The next whole message in what was read (None: more is needed); the control frames between a message's fragments
    /// taken as they come.
    fn message(&mut self) -> Result<Option<Msg>, String> {
        loop {
            let Some(Head { fin, rsv1, op, at, len }) = head_of(&self.rbuf[self.rpos..])? else { return Ok(None) };
            let body = self.rpos + at..self.rpos + at + len;
            self.rpos = body.end;
            if op >= 0x8 {
                if !fin || rsv1 || len > 125 {
                    return Err(format!("控制帧不合规（opcode {op}）"));
                }
                let data = self.rbuf[body].to_vec();
                return match op {
                    0x8 => {
                        let code = (data.len() >= 2).then(|| u16::from_be_bytes([data[0], data[1]]));
                        let words = String::from_utf8_lossy(data.get(2..).unwrap_or_default()).into_owned();
                        Ok(Some(Msg::Close(code, words)))
                    }
                    0x9 => {
                        self.frame_out(0xA, &data);
                        Ok(Some(Msg::Ping(data)))
                    }
                    0xA => Ok(Some(Msg::Pong(data))),
                    _ => Err(format!("不认识的帧（opcode {op}）")),
                };
            }
            match (op, self.gather.is_some()) {
                (0x1 | 0x2, false) => {
                    if rsv1 && self.inflater.is_none() {
                        return Err("没协商压缩，却来了压缩的帧".into());
                    }
                    if fin {
                        return finish(&mut self.inflater, &mut self.packed, op == 0x1, rsv1, &self.rbuf[body]).map(Some);
                    }
                    self.gather = Some(Gather { text: op == 0x1, packed: rsv1, data: self.rbuf[body].to_vec() });
                }
                (0x0, true) => {
                    if rsv1 {
                        return Err("消息的后续分片不该带压缩标志".into());
                    }
                    let Some(g) = self.gather.as_mut() else { return Err("消息的后续分片前面没有开头".into()) };
                    if g.data.len() + len > MAX_MESSAGE {
                        return Err(format!("消息太大（超过 {} 字节）", MAX_MESSAGE));
                    }
                    g.data.extend_from_slice(&self.rbuf[body]);
                    if fin {
                        let Some(g) = self.gather.take() else { return Err("消息的后续分片前面没有开头".into()) };
                        return finish(&mut self.inflater, &mut self.packed, g.text, g.packed, &g.data).map(Some);
                    }
                }
                (0x0, false) => return Err("消息的后续分片前面没有开头".into()),
                (0x1 | 0x2, true) => return Err("上一条消息的分片还没完，又开始了一条".into()),
                _ => return Err(format!("不认识的帧（opcode {op}）")),
            }
        }
    }

    /// A frame to the server, masked (RFC 6455 5.3), put after what is still to go out.
    fn frame_out(&mut self, op: u8, data: &[u8]) {
        if self.broken.is_some() {
            return;
        }
        let mask: [u8; 4] = random_bytes();
        self.wbuf.push(0x80 | op);
        match data.len() {
            n if n < 126 => self.wbuf.push(0x80 | n as u8),
            n if n <= 0xffff => {
                self.wbuf.push(0x80 | 126);
                self.wbuf.extend_from_slice(&(n as u16).to_be_bytes());
            }
            n => {
                self.wbuf.push(0x80 | 127);
                self.wbuf.extend_from_slice(&(n as u64).to_be_bytes());
            }
        }
        self.wbuf.extend_from_slice(&mask);
        let from = self.wbuf.len();
        self.wbuf.extend_from_slice(data);
        for (i, b) in self.wbuf[from..].iter_mut().enumerate() {
            *b ^= mask[i & 3];
        }
    }

    /// What is to go out, written as far as the socket takes it (each part taken marked off at once: a write dropped
    /// halfway is carried on by the next) and flushed.
    fn poll_out(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), String>> {
        if let Some(e) = &self.broken {
            return Poll::Ready(Err(e.clone()));
        }
        while self.wpos < self.wbuf.len() {
            match Pin::new(&mut self.io).poll_write(cx, &self.wbuf[self.wpos..]) {
                Poll::Ready(Ok(0)) => return Poll::Ready(Err(self.break_off("连接写不进去了".into()))),
                Poll::Ready(Ok(n)) => {
                    self.wpos += n;
                    self.unflushed = true;
                }
                Poll::Ready(Err(e)) => return Poll::Ready(Err(self.break_off(e.to_string()))),
                Poll::Pending => return Poll::Pending,
            }
        }
        self.wbuf.clear();
        self.wpos = 0;
        if self.unflushed {
            match Pin::new(&mut self.io).poll_flush(cx) {
                Poll::Ready(Ok(())) => self.unflushed = false,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(self.break_off(e.to_string()))),
                Poll::Pending => return Poll::Pending,
            }
        }
        Poll::Ready(Ok(()))
    }

    /// Writing has failed: nothing more goes out (a frame half written would leave the rest misread). The error, as said.
    fn break_off(&mut self, why: String) -> String {
        self.broken = Some(why.clone());
        self.wbuf.clear();
        self.wpos = 0;
        why
    }

    async fn out(&mut self) -> Result<(), String> {
        match tokio::time::timeout(Duration::from_secs(SEND_S), poll_fn(|cx| self.poll_out(cx))).await {
            Ok(done) => done,
            Err(_) => Err(self.break_off(format!("写超时（{SEND_S} 秒）"))),
        }
    }

    pub async fn send_text(&mut self, text: &str) -> Result<(), String> {
        self.frame_out(0x1, text.as_bytes());
        self.out().await
    }

    #[cfg(test)]
    pub async fn send_binary(&mut self, data: &[u8]) -> Result<(), String> {
        self.frame_out(0x2, data);
        self.out().await
    }

    pub async fn ping(&mut self) -> Result<(), String> {
        self.frame_out(0x9, &[]);
        self.out().await
    }

    /// A close (1000) sent and the connection shut.
    pub async fn close(&mut self) -> Result<(), String> {
        self.frame_out(0x8, &1000u16.to_be_bytes());
        self.out().await?;
        poll_fn(|cx| Pin::new(&mut self.io).poll_shutdown(cx)).await.map_err(|e| e.to_string())
    }
}

/// The head of the frame at the start of ``b`` — None while more is needed. A server's frame is never masked, and its RSV2
/// and RSV3 are never set (nothing that uses them was agreed).
fn head_of(b: &[u8]) -> Result<Option<Head>, String> {
    if b.len() < 2 {
        return Ok(None);
    }
    if b[0] & 0x30 != 0 {
        return Err("帧的保留位（RSV2/RSV3）不是 0".into());
    }
    if b[1] & 0x80 != 0 {
        return Err("服务器发来的帧带了掩码".into());
    }
    let (len, at) = match b[1] & 0x7f {
        126 if b.len() < 4 => return Ok(None),
        126 => (u64::from(u16::from_be_bytes([b[2], b[3]])), 4),
        127 if b.len() < 10 => return Ok(None),
        127 => (u64::from_be_bytes([b[2], b[3], b[4], b[5], b[6], b[7], b[8], b[9]]), 10),
        n => (u64::from(n), 2),
    };
    if len > MAX_MESSAGE as u64 {
        return Err(format!("帧太大（{len} 字节）"));
    }
    let len = len as usize;
    if b.len() < at + len {
        return Ok(None);
    }
    Ok(Some(Head { fin: b[0] & 0x80 != 0, rsv1: b[0] & 0x40 != 0, op: b[0] & 0x0f, at, len }))
}

/// A whole message: inflated when ``packed`` (counted), a text checked to be UTF-8.
fn finish(inflater: &mut Option<Decompress>, count: &mut Packed, text: bool, packed: bool, data: &[u8]) -> Result<Msg, String> {
    let bytes = if packed {
        let Some(d) = inflater.as_mut() else { return Err("没协商压缩，却来了压缩的帧".into()) };
        let (out, ended) = inflate(d, data, MAX_MESSAGE)?;
        if ended {
            // (the server ended its stream with this message: the next one starts a new one)
            d.reset(false);
        }
        count.messages += 1;
        count.wire += data.len() as u64;
        count.inflated += out.len() as u64;
        out
    } else {
        data.to_vec()
    };
    if text {
        String::from_utf8(bytes).map(Msg::Text).map_err(|_| "文本消息不是合法的 UTF-8".to_string())
    } else {
        Ok(Msg::Binary(bytes))
    }
}

/// A compressed message's data inflated, the four bytes the sender took off put back (RFC 7692 7.2.2): (what it held,
/// whether it ended the server's stream). Never more than ``limit`` bytes.
fn inflate(d: &mut Decompress, data: &[u8], limit: usize) -> Result<(Vec<u8>, bool), String> {
    let too_big = || format!("解压后的消息太大（超过 {limit} 字节）");
    // (the data and the tail in one piece: a book is inflated in one call)
    let mut input: Vec<u8> = Vec::with_capacity(data.len() + TAIL.len());
    input.extend_from_slice(data);
    input.extend_from_slice(&TAIL);
    let mut rest = &input[..];
    let mut out: Vec<u8> = Vec::with_capacity(data.len().saturating_mul(8).clamp(4096, limit + 1));
    loop {
        if out.len() == out.capacity() {
            // (room for one byte past the limit at the most: a message that reaches it is too big)
            let room = (limit + 1).saturating_sub(out.len());
            if room == 0 {
                return Err(too_big());
            }
            out.reserve(out.len().max(1024).min(room));
        }
        let (was_in, was_out) = (d.total_in(), d.total_out());
        let status = d.decompress_vec(rest, &mut out, FlushDecompress::Sync).map_err(|e| format!("解压失败：{e}"))?;
        let used = (d.total_in() - was_in) as usize;
        let made = d.total_out() - was_out;
        rest = &rest[used.min(rest.len())..];
        if out.len() > limit {
            return Err(too_big());
        }
        if status == Status::StreamEnd {
            return Ok((out, true));
        }
        if out.len() < out.capacity() {
            // (room to spare: all there was to come out has)
            if rest.is_empty() {
                return Ok((out, false));
            }
            if used == 0 && made == 0 {
                return Err("解压失败：数据读不下去".into());
            }
        }
    }
}

/// Bytes no one can foresee, for the handshake's key and each frame's mask (RFC 6455 4.1, 5.3): SipHash under the keys std
/// draws from the OS for a RandomState, over a count and the clock.
fn random_bytes<const N: usize>() -> [u8; N] {
    use std::hash::{BuildHasher, Hasher};
    use std::sync::atomic::{AtomicU64, Ordering};
    static DRAWN: AtomicU64 = AtomicU64::new(0);
    let mut out = [0u8; N];
    for part in out.chunks_mut(8) {
        let mut h = std::collections::hash_map::RandomState::new().build_hasher();
        h.write_u64(DRAWN.fetch_add(1, Ordering::Relaxed));
        h.write_u128(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0));
        part.copy_from_slice(&h.finish().to_le_bytes()[..part.len()]);
    }
    out
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use flate2::{Compress, Compression, FlushCompress};
    use tokio::io::DuplexStream;

    pub fn block_on<F: std::future::Future>(f: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(f)
    }

    /// A server's frame: unmasked.
    pub fn frame(fin: bool, rsv1: bool, op: u8, data: &[u8]) -> Vec<u8> {
        let mut f = vec![(if fin { 0x80 } else { 0 }) | (if rsv1 { 0x40 } else { 0 }) | op];
        match data.len() {
            n if n < 126 => f.push(n as u8),
            n if n <= 0xffff => {
                f.push(126);
                f.extend_from_slice(&(n as u16).to_be_bytes());
            }
            n => {
                f.push(127);
                f.extend_from_slice(&(n as u64).to_be_bytes());
            }
        }
        f.extend_from_slice(data);
        f
    }

    /// A server's compressor (one window for the connection's life): each message deflated and flushed, the tail taken off.
    pub struct Deflater(Compress);

    impl Deflater {
        pub fn new() -> Deflater {
            Deflater(Compress::new(Compression::default(), false))
        }

        pub fn pack(&mut self, text: &[u8]) -> Vec<u8> {
            let mut out = Vec::with_capacity(text.len() + 1024);
            let mut input = text;
            loop {
                let was = self.0.total_in();
                self.0.compress_vec(input, &mut out, FlushCompress::Sync).unwrap();
                input = &input[(self.0.total_in() - was) as usize..];
                if input.is_empty() && out.len() < out.capacity() {
                    break;
                }
                out.reserve(out.capacity().max(1024));
            }
            assert!(out.ends_with(&TAIL), "{out:?}");
            out.truncate(out.len() - 4);
            out
        }
    }

    /// A connection whose server end is the second: ``agreed`` the extension.
    fn pair(agreed: &str) -> (Ws<DuplexStream>, DuplexStream) {
        let (client, server) = tokio::io::duplex(8 << 20);
        (Ws::over(client, agreed.to_string(), vec![]), server)
    }

    /// The messages in ``bytes`` as the client reads them, the server's end closed after them.
    fn read_all(agreed: &str, bytes: &[u8]) -> Vec<Result<Msg, String>> {
        block_on(async {
            let (mut ws, mut server) = pair(agreed);
            server.write_all(bytes).await.unwrap();
            drop(server);
            let mut got = vec![];
            while let Some(m) = ws.recv().await {
                let failed = m.is_err();
                got.push(m);
                if failed {
                    break;
                }
            }
            got
        })
    }

    fn text(s: &str) -> Result<Msg, String> {
        Ok(Msg::Text(s.to_string()))
    }

    const DEFLATE: &str = "permessage-deflate";

    #[test]
    fn the_rfc_7692_examples() {
        // 7.2.3.1: one compressed block; and the same in two fragments
        assert_eq!(read_all(DEFLATE, &[0xc1, 0x07, 0xf2, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00]), vec![text("Hello")]);
        assert_eq!(read_all(DEFLATE, &[0x41, 0x03, 0xf2, 0x48, 0xcd, 0x80, 0x04, 0xc9, 0xc9, 0x07, 0x00]), vec![text("Hello")]);
        // 7.2.3.2: the window shared — the second "Hello" points back into the first
        let two = [0xc1, 0x07, 0xf2, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00, 0xc1, 0x05, 0xf2, 0x00, 0x11, 0x00, 0x00];
        assert_eq!(read_all(DEFLATE, &two), vec![text("Hello"), text("Hello")]);
        // 7.2.3.3: a block with no compression
        let stored = [0xc1, 0x0b, 0x00, 0x05, 0x00, 0xfa, 0xff, 0x48, 0x65, 0x6c, 0x6c, 0x6f, 0x00];
        assert_eq!(read_all(DEFLATE, &stored), vec![text("Hello")]);
        // 7.2.3.4: a block with BFINAL set — the stream ends, the next message starts a fresh one
        let last = [0xc1, 0x08, 0xf3, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00, 0x00];
        assert_eq!(read_all(DEFLATE, &[&last[..], &last[..]].concat()), vec![text("Hello"), text("Hello")]);
        // 7.2.3.5: two blocks in one message
        let blocks = [0xc1, 0x0d, 0xf2, 0x48, 0x05, 0x00, 0x00, 0x00, 0xff, 0xff, 0xca, 0xc9, 0xc9, 0x07, 0x00];
        assert_eq!(read_all(DEFLATE, &blocks), vec![text("Hello")]);
        // a message that comes as it is, on a connection that agreed to compress
        assert_eq!(read_all(DEFLATE, &frame(true, false, 0x1, b"Hello")), vec![text("Hello")]);
    }

    #[test]
    fn books_compressed_with_the_window_carried_over_as_predict_sends_them() {
        let mut deflater = Deflater::new();
        let mut wire = vec![];
        let mut sent = vec![];
        for k in 0..200 {
            let book = format!(
                r#"{{"type":"M","topic":"predictOrderbook/7","data":{{"version":1,"updateTimestampMs":{},"asks":[[0.{},{}]],"bids":[]}}}}"#,
                1_765_000_000_000i64 + k * 37,
                50 + k % 40,
                k * 7 % 300
            );
            // (the small ones as they are — a server compresses from some size on —, a few in fragments)
            if k % 9 == 0 {
                wire.extend(frame(true, false, 0x1, book.as_bytes()));
            } else if k % 13 == 0 {
                let packed = deflater.pack(book.as_bytes());
                let (a, b) = packed.split_at(packed.len() / 2);
                wire.extend(frame(false, true, 0x1, a));
                wire.extend(frame(true, false, 0x9, b"hb")); // (a ping between the fragments)
                wire.extend(frame(false, false, 0x0, &b[..b.len() / 2]));
                wire.extend(frame(true, false, 0x0, &b[b.len() / 2..]));
            } else {
                wire.extend(frame(true, true, 0x1, &deflater.pack(book.as_bytes())));
            }
            sent.push(book);
        }
        let got: Vec<String> = read_all(DEFLATE, &wire)
            .into_iter()
            .filter_map(|m| match m.unwrap() {
                Msg::Text(t) => Some(t),
                Msg::Ping(p) => {
                    assert_eq!(p, b"hb");
                    None
                }
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(got, sent);
        // a book big enough for a 16-bit and a 64-bit length
        let big = "x".repeat(70_000);
        let mut d = Deflater::new();
        let wire = [frame(true, false, 0x1, big.as_bytes()), frame(true, true, 0x1, &d.pack(big.as_bytes()))].concat();
        assert_eq!(read_all(DEFLATE, &wire), vec![text(&big), text(&big)]);
        assert_eq!(read_all("", &frame(true, false, 0x1, &[b'y'; 300])), vec![text(&"y".repeat(300))]);
    }

    #[test]
    fn what_is_counted_of_the_compressed_messages() {
        block_on(async {
            let (mut ws, mut server) = pair(DEFLATE);
            let mut d = Deflater::new();
            let book = r#"{"asks":[[0.55,10],[0.56,10],[0.57,10],[0.58,10]],"bids":[]}"#.repeat(8);
            let packed = d.pack(book.as_bytes());
            server.write_all(&frame(true, true, 0x1, &packed)).await.unwrap();
            server.write_all(&frame(true, false, 0x1, b"plain")).await.unwrap();
            assert_eq!(ws.recv().await, Some(text(&book)));
            assert_eq!(ws.recv().await, Some(text("plain")));
            assert_eq!(ws.packed, Packed { messages: 1, wire: packed.len() as u64, inflated: book.len() as u64 });
            assert!(packed.len() * 4 < book.len());
        });
    }

    #[test]
    fn a_frame_that_breaks_the_rules_ends_the_connection() {
        let fails = |agreed: &str, bytes: &[u8], why: &str| {
            let got = read_all(agreed, bytes);
            assert!(matches!(got.last(), Some(Err(e)) if e.contains(why)), "{why}: {got:?}");
        };
        fails("", &frame(true, true, 0x1, b"x"), "没协商压缩");
        fails(DEFLATE, &[0x81 | 0x20, 0x01, b'x'], "保留位");
        fails(DEFLATE, &[0x81 | 0x10, 0x01, b'x'], "保留位");
        fails(DEFLATE, &[0x81, 0x81, 1, 2, 3, 4, b'x'], "掩码");
        fails(DEFLATE, &[frame(false, true, 0x1, b"\xf2"), frame(true, true, 0x0, b"\x00")].concat(), "后续分片");
        fails(DEFLATE, &frame(true, false, 0x0, b"x"), "前面没有开头");
        fails(DEFLATE, &[frame(false, false, 0x1, b"x"), frame(true, false, 0x1, b"y")].concat(), "还没完");
        fails(DEFLATE, &frame(false, false, 0x9, b""), "控制帧");
        fails(DEFLATE, &frame(true, false, 0x9, &[0; 126]), "控制帧");
        fails(DEFLATE, &frame(true, true, 0xA, b""), "控制帧");
        fails(DEFLATE, &frame(true, false, 0x3, b""), "不认识");
        fails(DEFLATE, &frame(true, false, 0xB, b""), "不认识");
        fails(DEFLATE, &frame(true, false, 0x1, &[0xff, 0xfe]), "UTF-8");
        fails(DEFLATE, &frame(true, true, 0x1, &[0xff, 0xff, 0xff]), "解压失败");
        // too big: a frame said to be, before any of it comes; a message gathered past it; one that inflates past it
        fails(DEFLATE, &[0x81, 127, 0, 0, 0, 0, 0x7f, 0xff, 0xff, 0xff], "帧太大");
        let half = vec![b'x'; MAX_MESSAGE / 2 + 1];
        fails(DEFLATE, &[frame(false, false, 0x1, &half), frame(true, false, 0x0, &half)].concat(), "消息太大");
        let bomb = Deflater::new().pack(&vec![b'0'; MAX_MESSAGE + 10]);
        assert!(bomb.len() < 10_000);
        fails(DEFLATE, &frame(true, true, 0x1, &bomb), "解压后的消息太大");
        // (exactly as big as allowed: taken)
        let most = Deflater::new().pack(&vec![b'0'; MAX_MESSAGE]);
        assert_eq!(read_all(DEFLATE, &frame(true, true, 0x1, &most)), vec![text(&"0".repeat(MAX_MESSAGE))]);
    }

    #[test]
    fn a_message_inflated_right_up_to_the_limit_or_one_past_it() {
        // (whatever the buffer's growth: the limit a power of two or not, the message's packed size whatever it is)
        for limit in [4096usize, 8192, 65_536, 65_537, 100_000, 1 << 20] {
            for size in [limit - 1, limit, limit + 1, limit + 1024] {
                for filler in [&b"0"[..], &b"{\"asks\":[[0.55,10]]}"[..]] {
                    let body: Vec<u8> = filler.iter().copied().cycle().take(size).collect();
                    let mut d = Decompress::new(false);
                    let got = inflate(&mut d, &Deflater::new().pack(&body), limit);
                    if size <= limit {
                        assert_eq!(got, Ok((body, false)), "{limit} {size}");
                    } else {
                        assert!(matches!(got, Err(ref e) if e.contains("太大")), "{limit} {size}: {:?}", got.map(|g| g.0.len()));
                    }
                }
            }
        }
    }

    #[test]
    fn the_server_s_close_and_a_connection_cut_mid_frame() {
        let mut close = vec![0x03, 0xe9];
        close.extend_from_slice("going away".as_bytes());
        assert_eq!(read_all("", &frame(true, false, 0x8, &close)), vec![Ok(Msg::Close(Some(1001), "going away".into()))]);
        assert_eq!(read_all("", &frame(true, false, 0x8, b"")), vec![Ok(Msg::Close(None, String::new()))]);
        // (cut: no message, no error — the connection ended)
        assert_eq!(read_all("", &frame(true, false, 0x1, b"Hello")[..4]), vec![]);
    }

    /// A client's handshake request as a server reads it: its head.
    pub async fn read_request<R: AsyncRead + Unpin>(r: &mut R) -> String {
        let mut got = vec![];
        let mut byte = [0u8; 1];
        while !got.ends_with(b"\r\n\r\n") {
            assert_eq!(r.read(&mut byte).await.unwrap(), 1);
            got.push(byte[0]);
        }
        String::from_utf8(got).unwrap()
    }

    /// The frames the client wrote, unmasked: (FIN, opcode, payload) — fewer when the client is gone first.
    pub async fn written<R: AsyncRead + Unpin>(server: &mut R, frames: usize) -> Vec<(bool, u8, Vec<u8>)> {
        let mut got = vec![];
        let mut b = vec![];
        let mut chunk = [0u8; 4096];
        while got.len() < frames {
            let n = server.read(&mut chunk).await.unwrap_or(0);
            if n == 0 {
                break;
            }
            b.extend_from_slice(&chunk[..n]);
            while b.len() >= 2 {
                assert!(b[1] & 0x80 != 0, "a client's frame is masked");
                let (len, at) = match b[1] & 0x7f {
                    126 if b.len() >= 4 => (u16::from_be_bytes([b[2], b[3]]) as usize, 4),
                    127 if b.len() >= 10 => (u64::from_be_bytes(b[2..10].try_into().unwrap()) as usize, 10),
                    126 | 127 => break,
                    n => (n as usize, 2),
                };
                if b.len() < at + 4 + len {
                    break;
                }
                let mask = [b[at], b[at + 1], b[at + 2], b[at + 3]];
                let data: Vec<u8> = b[at + 4..at + 4 + len].iter().enumerate().map(|(i, x)| x ^ mask[i & 3]).collect();
                assert_eq!(b[0] & 0x70, 0, "never compressed");
                got.push((b[0] & 0x80 != 0, b[0] & 0x0f, data));
                b.drain(..at + 4 + len);
            }
        }
        got
    }

    #[test]
    fn a_ping_is_answered_and_what_the_client_says_is_masked() {
        block_on(async {
            let (mut ws, mut server) = pair(DEFLATE);
            server.write_all(&frame(true, false, 0x9, b"are you there")).await.unwrap();
            server.write_all(&frame(true, false, 0xA, b"")).await.unwrap();
            assert_eq!(ws.recv().await, Some(Ok(Msg::Ping(b"are you there".to_vec()))));
            assert_eq!(ws.recv().await, Some(Ok(Msg::Pong(vec![]))));
            ws.send_text("{\"method\":\"subscribe\"}").await.unwrap();
            let long = "z".repeat(300);
            ws.send_text(&long).await.unwrap();
            ws.send_binary(&[1, 2, 3]).await.unwrap();
            ws.ping().await.unwrap();
            ws.close().await.unwrap();
            let got = written(&mut server, 6).await;
            assert_eq!(
                got,
                vec![
                    (true, 0xA, b"are you there".to_vec()),
                    (true, 0x1, b"{\"method\":\"subscribe\"}".to_vec()),
                    (true, 0x1, long.into_bytes()),
                    (true, 0x2, vec![1, 2, 3]),
                    (true, 0x9, vec![]),
                    (true, 0x8, vec![0x03, 0xe8]),
                ]
            );
            // (each frame its own mask)
            let masks: std::collections::HashSet<[u8; 4]> = (0..50).map(|_| random_bytes::<4>()).collect();
            assert!(masks.len() > 45);
        });
    }

    #[test]
    fn a_read_dropped_halfway_loses_nothing() {
        block_on(async {
            let (mut ws, mut server) = pair(DEFLATE);
            let mut d = Deflater::new();
            let book = "{\"asks\":[[0.55,10]]}".repeat(20);
            // the bytes come a few at a time, the read given up on between them (as tokio::select! does when another branch
            // wins), a ping among them
            let wire = [
                frame(true, false, 0x9, b"p"),
                frame(true, true, 0x1, &d.pack(book.as_bytes())),
                frame(true, true, 0x1, &d.pack(book.as_bytes())),
            ]
            .concat();
            let mut got = vec![];
            for part in wire.chunks(3) {
                server.write_all(part).await.unwrap();
                match tokio::time::timeout(Duration::from_millis(2), ws.recv()).await {
                    Ok(m) => got.push(m.unwrap().unwrap()),
                    Err(_) => continue,
                }
            }
            while got.len() < 3 {
                got.push(ws.recv().await.unwrap().unwrap());
            }
            assert_eq!(got, vec![Msg::Ping(b"p".to_vec()), Msg::Text(book.clone()), Msg::Text(book.clone())]);
            assert_eq!(written(&mut server, 1).await, vec![(true, 0xA, b"p".to_vec())]);
        });
    }

    #[test]
    fn a_write_that_fails_is_told_by_the_writes_and_the_reads_go_on() {
        block_on(async {
            let (mut ws, mut server) = pair(DEFLATE);
            let wire = [frame(true, false, 0x9, b"p"), frame(true, false, 0x1, b"a"), frame(true, false, 0x1, b"b")].concat();
            server.write_all(&wire).await.unwrap();
            drop(server);
            // (the pong cannot go out: the books that came are read all the same)
            assert_eq!(ws.recv().await, Some(Ok(Msg::Ping(b"p".to_vec()))));
            assert_eq!(ws.recv().await, Some(text("a")));
            assert_eq!(ws.recv().await, Some(text("b")));
            assert_eq!(ws.recv().await, None);
            let first = ws.send_text("x").await.unwrap_err();
            assert!(!first.is_empty());
            assert_eq!(ws.ping().await.unwrap_err(), first);
            assert_eq!(ws.close().await.unwrap_err(), first);
            assert!(ws.wbuf.is_empty());
        });
    }

    /// The handshake against a server that answers ``answer`` (its Sec-WebSocket-Accept made right when it says ACCEPT):
    /// what the client asked for, and what came of it.
    fn shake(answer: &str, deflate: bool, then: &[u8]) -> (String, Result<Ws<DuplexStream>, String>) {
        block_on(async {
            let (client, mut server) = tokio::io::duplex(1 << 16);
            let url = Url::parse("wss://ws.predict.fun/ws?x=1").unwrap();
            let headers = vec![("x-api-key".to_string(), "k-123".to_string())];
            let serving = async {
                let mut got = vec![];
                let mut chunk = [0u8; 1024];
                while !got.windows(4).any(|w| w == b"\r\n\r\n") {
                    let n = server.read(&mut chunk).await.unwrap();
                    got.extend_from_slice(&chunk[..n]);
                }
                let asked = String::from_utf8(got).unwrap();
                let key = asked.lines().find_map(|l| l.strip_prefix("Sec-WebSocket-Key: ")).unwrap().to_string();
                server.write_all(answer.replace("ACCEPT", &accept_of(&key)).as_bytes()).await.unwrap();
                server.write_all(then).await.unwrap();
                (asked, server)
            };
            let (got, (asked, _server)) = tokio::join!(handshake(client, &url, &headers, deflate), serving);
            (asked, got)
        })
    }

    const OK: &str =
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ACCEPT\r\n";

    #[test]
    fn the_handshake_offers_the_compression_and_takes_what_the_server_agrees_to() {
        let (asked, got) =
            shake(&format!("{OK}Sec-WebSocket-Extensions: permessage-deflate; server_max_window_bits=10\r\n\r\n"), true, &[]);
        assert!(asked.starts_with("GET /ws?x=1 HTTP/1.1\r\nHost: ws.predict.fun\r\n"), "{asked}");
        for line in [
            "Upgrade: websocket",
            "Connection: Upgrade",
            "Sec-WebSocket-Version: 13",
            "Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits",
            "x-api-key: k-123",
        ] {
            assert!(asked.contains(&format!("\r\n{line}\r\n")), "{line}: {asked}");
        }
        assert!(asked.contains(&format!("\r\nUser-Agent: {}\r\n", user_agent())), "{asked}");
        let ws = got.unwrap();
        assert_eq!(ws.agreed, "permessage-deflate; server_max_window_bits=10");
        assert!(ws.inflater.is_some());
        // the frames that came straight after the answer are kept for the first read
        let (_, got) = shake(
            &format!("{OK}sec-websocket-extensions: permessage-deflate\r\n\r\n"),
            true,
            &[0xc1, 0x07, 0xf2, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00],
        );
        let mut ws = got.unwrap();
        assert_eq!(block_on(ws.recv()), Some(text("Hello")));
        // the server not agreeing: every message as it comes; and nothing offered when not asked to
        let (_, got) = shake(&format!("{OK}\r\n"), true, &[]);
        let ws = got.unwrap();
        assert_eq!((ws.agreed.as_str(), ws.inflater.is_some()), ("", false));
        let (asked, got) = shake(&format!("{OK}\r\n"), false, &[]);
        assert!(!asked.contains("Sec-WebSocket-Extensions") && got.is_ok(), "{asked}");
        // (a port of its own is named with the host)
        block_on(async {
            let (client, mut server) = tokio::io::duplex(1 << 16);
            let url = Url::parse("ws://127.0.0.1:8123/").unwrap();
            let _ = tokio::time::timeout(Duration::from_millis(50), handshake(client, &url, &[], true)).await;
            let mut got = vec![0u8; 4096];
            let n = server.read(&mut got).await.unwrap();
            assert!(String::from_utf8_lossy(&got[..n]).starts_with("GET / HTTP/1.1\r\nHost: 127.0.0.1:8123\r\n"));
        });
    }

    #[test]
    fn a_handshake_that_goes_wrong_says_how() {
        let fails = |answer: &str, deflate: bool, why: &str| {
            let (_, got) = shake(answer, deflate, &[]);
            assert!(matches!(&got, Err(e) if e.contains(why)), "{why}: {:?}", got.err());
        };
        // Predict from 2026-12-14 22:00 on, to a handshake that does not offer the compression
        let (_, got) = shake("HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n", false, &[]);
        assert_eq!(got.err().unwrap(), format!("{REFUSED}：HTTP 400 Bad Request"));
        fails("HTTP/1.1 403 \r\n\r\n", true, "HTTP 403");
        fails("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ACCEPT\r\n\r\n", true, "Upgrade");
        fails(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: ACCEPT\r\n\r\n",
            true,
            "Connection",
        );
        fails(&format!("{}\r\n", OK.replace("ACCEPT", "bm9wZQ==")), true, "Accept");
        fails(&format!("{OK}Sec-WebSocket-Extensions: permessage-deflate\r\n\r\n"), false, "没要的扩展");
        fails(&format!("{OK}Sec-WebSocket-Extensions: x-webkit-deflate-frame\r\n\r\n"), true, "没要的扩展");
        fails(&format!("{OK}Sec-WebSocket-Extensions: permessage-deflate, permessage-deflate\r\n\r\n"), true, "没要的扩展");
        fails(&format!("{OK}Sec-WebSocket-Extensions: permessage-deflate; server_max_window_bits=16\r\n\r\n"), true, "压缩参数");
        fails("HTTP/1.1 101\r\nbroken header line\r\n\r\n", true, "看不懂");
        let (_, got) = block_on(async {
            let (client, server) = tokio::io::duplex(1 << 16);
            drop(server);
            ((), handshake(client, &Url::parse("ws://h/").unwrap(), &[], true).await)
        });
        assert!(got.is_err());
        // a header that would break the request (the key itself never said)
        let bad = vec![("x-api-key".to_string(), "k\r\nX-Evil: 1".to_string())];
        let got = block_on(async {
            let (client, _server) = tokio::io::duplex(1 << 16);
            handshake(client, &Url::parse("ws://h/").unwrap(), &bad, true).await.err().unwrap()
        });
        assert!(got.contains("x-api-key") && !got.contains("Evil"), "{got}");
    }

    /// Against a real server at WS_INTEROP_URL that sends its messages, then "END", checks the count and digest sent back,
    /// answers "ok" and closes with 1000 (run by hand: cargo test --release against_a_real_server -- --ignored --nocapture).
    #[test]
    #[ignore]
    fn against_a_real_server() {
        let url = std::env::var("WS_INTEROP_URL").expect("WS_INTEROP_URL");
        block_on(async {
            let mut ws = connect(&url, &[("x-check".into(), "1".into())], true).await.unwrap();
            let (mut texts, mut binaries, mut pings) = (0u64, 0u64, 0u64);
            let mut sum = <sha2::Sha256 as sha2::Digest>::new();
            loop {
                match ws.recv().await.expect("the server's messages").expect("read") {
                    Msg::Text(t) if t == "END" => break,
                    Msg::Text(t) => {
                        texts += 1;
                        sha2::Digest::update(&mut sum, t.as_bytes());
                        sha2::Digest::update(&mut sum, b"\n");
                    }
                    Msg::Binary(b) => {
                        binaries += 1;
                        sha2::Digest::update(&mut sum, &b);
                        sha2::Digest::update(&mut sum, b"\n");
                    }
                    Msg::Ping(_) => pings += 1,
                    other => panic!("{other:?}"),
                }
            }
            let digest = hex::encode(sha2::Digest::finalize(sum));
            ws.send_text(&format!("{texts} {binaries} {digest}")).await.unwrap();
            let answer = ws.recv().await;
            println!(
                "agreed {:?}｜texts {texts}, binaries {binaries}, pings {pings}｜{:?}｜answer {answer:?}",
                ws.agreed, ws.packed
            );
            assert_eq!(answer, Some(Ok(Msg::Text("ok".into()))));
            match ws.recv().await {
                Some(Ok(Msg::Close(code, _))) => assert_eq!(code, Some(1000)),
                other => panic!("{other:?}"),
            }
        });
    }

    /// What reading a compressed book costs here: a book as Predict pushes it (12 levels a side), compressed with the window
    /// carried over, read from the socket's bytes to the text (cargo test --release bench_compressed_books -- --ignored
    /// --nocapture).
    #[test]
    #[ignore]
    fn bench_compressed_books() {
        let mut d = Deflater::new();
        let books: Vec<String> = (0..2000)
            .map(|k| {
                let side = |base: f64| -> Vec<String> {
                    (0..12).map(|i| format!("[{:.3},{:.4}]", base + i as f64 * 0.01, 10.0 + ((k * 31 + i * 17) % 900) as f64 / 7.0)).collect()
                };
                format!(
                    r#"{{"type":"M","topic":"predictOrderbook/12345","data":{{"version":1,"marketId":12345,"updateTimestampMs":{},"bids":[{}],"asks":[{}]}}}}"#,
                    1_765_000_000_000i64 + k as i64 * 37,
                    side(0.30).join(","),
                    side(0.55).join(",")
                )
            })
            .collect();
        let wire: Vec<Vec<u8>> = books.iter().map(|b| frame(true, true, 0x1, &d.pack(b.as_bytes()))).collect();
        let plain: Vec<Vec<u8>> = books.iter().map(|b| frame(true, false, 0x1, b.as_bytes())).collect();
        let time = |frames: &[Vec<u8>], agreed: &str| -> Vec<f64> {
            block_on(async {
                let (mut ws, mut server) = pair(agreed);
                let mut took = vec![];
                for f in frames {
                    server.write_all(f).await.unwrap();
                    let began = std::time::Instant::now();
                    let got = ws.recv().await;
                    took.push(began.elapsed().as_secs_f64() * 1e6);
                    assert!(matches!(got, Some(Ok(Msg::Text(_)))));
                }
                took
            })
        };
        let median = |mut xs: Vec<f64>| {
            xs.sort_by(f64::total_cmp);
            (xs[xs.len() / 2], xs[xs.len() * 99 / 100])
        };
        let size = |fs: &[Vec<u8>]| fs.iter().map(Vec::len).sum::<usize>() / fs.len();
        let (packed, packed99) = median(time(&wire, DEFLATE));
        let (as_is, as_is99) = median(time(&plain, ""));
        println!(
            "a book read: compressed ({} bytes as it comes, {} inflated) median {packed:.1} µs, p99 {packed99:.1} µs｜as it is median {as_is:.1} µs, p99 {as_is99:.1} µs",
            size(&wire),
            size(&plain)
        );
    }

    #[test]
    fn the_accept_of_rfc_6455() {
        // (RFC 6455 1.3: the key "dGhlIHNhbXBsZSBub25jZQ==" is answered "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")
        assert_eq!(accept_of("dGhlIHNhbXBsZSBub25jZQ=="), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");
    }

    /// How long one book takes to come out of the connection — its frame read, inflated or not — beside the parse of its JSON
    /// that follows it either way: `cargo test --release bench_a_book_s_way_in -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn bench_a_book_s_way_in() {
        block_on(async {
            use tokio::io::AsyncWriteExt;
            let n = 3_000usize;
            // (books as Predict pushes them: 15 levels a side, every one another)
            let books: Vec<String> = (0..n)
                .map(|k| {
                    let side = |base: f64, step: f64| -> Vec<serde_json::Value> {
                        (0..15)
                            .map(|i| {
                                serde_json::json!([
                                    ((base + step * i as f64) * 100.0).round() / 100.0,
                                    10.0 + ((k * 7 + i * 13) % 97) as f64 / 10.0
                                ])
                            })
                            .collect()
                    };
                    serde_json::json!({"type": "M", "topic": "predictOrderbook/77001", "data": {"marketId": 77001,
                        "bids": side(0.48, -0.01), "asks": side(0.51, 0.01), "updateTimestampMs": 1_765_215_007_801u64 + k as u64,
                        "version": 100_000 + k}})
                    .to_string()
                })
                .collect();
            for agreed in ["", "permessage-deflate"] {
                let (mut ws, mut server) = pair(agreed);
                let mut deflater = Deflater::new();
                let mut wire = 0usize;
                let mut frames = Vec::new();
                for b in &books {
                    let f = if agreed.is_empty() {
                        frame(true, false, 0x1, b.as_bytes())
                    } else {
                        frame(true, true, 0x1, &deflater.pack(b.as_bytes()))
                    };
                    wire += f.len();
                    frames.extend_from_slice(&f);
                }
                server.write_all(&frames).await.unwrap();
                let began = std::time::Instant::now();
                let mut texts = Vec::with_capacity(n);
                for _ in 0..n {
                    match ws.recv().await {
                        Some(Ok(Msg::Text(t))) => texts.push(t),
                        other => panic!("{other:?}"),
                    }
                }
                let recv = began.elapsed().as_secs_f64() / n as f64 * 1e6;
                let began = std::time::Instant::now();
                for t in &texts {
                    std::hint::black_box(serde_json::from_str::<serde_json::Value>(t).unwrap());
                }
                let parse = began.elapsed().as_secs_f64() / n as f64 * 1e6;
                eprintln!(
                    "{:<20} {:>6.1} µs a book out of the connection, {:>5.1} µs its JSON parsed ({} bytes a book on the wire, {} as text)",
                    if agreed.is_empty() { "no compression" } else { agreed },
                    recv,
                    parse,
                    wire / n,
                    books[0].len()
                );
            }
        });
    }
}
