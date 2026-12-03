//! A client WebSocket holds a bounded amount of this process's memory, as on
//! Cloudflare: one incoming message is at most 32 MiB, joined fragments
//! included, and a peer that stops reading leaves at most 32 MiB of unsent
//! frames behind. Past either the socket ends: 1009 for the message too
//! large, and 1011 for the peer that stopped reading. Both bounds and their
//! close codes follow Cello (ryuzcorp/cello#83, #85).

#![cfg(unix)]
// A test of the binary drives real processes, sockets, files, and clocks.
#![allow(clippy::disallowed_methods)]

mod support;

use std::io::{Read as _, Write as _};
use std::net::TcpStream;
use std::os::fd::AsRawFd as _;
use std::time::{Duration, Instant};

use support::{project, Dev};

const MIB: usize = 1 << 20;

/// A hibernatable socket, as Fragment's live socket is. It answers a message
/// with its size, `flood N` with N 1 MiB frames, `big N` with one N MiB
/// frame, and keeps every close it hears.
const WORKER: &str = r#"
export class Room {
  constructor(ctx) {
    this.ctx = ctx;
  }

  async fetch(request) {
    if (new URL(request.url).pathname === "/closes") {
      return Response.json((await this.ctx.storage.get("closes")) ?? []);
    }
    const pair = new WebSocketPair();
    this.ctx.acceptWebSocket(pair[1]);
    return new Response(null, { status: 101, webSocket: pair[0] });
  }

  webSocketMessage(ws, message) {
    const text = typeof message === "string" ? message : "";
    const flood = /^flood (\d+)$/.exec(text);
    const empties = /^empties (\d+)$/.exec(text);
    const big = /^big (\d+)$/.exec(text);
    if (flood) {
      const frame = new Uint8Array(1 << 20).fill(7);
      for (let i = 0; i < Number(flood[1]); i++) ws.send(frame);
    } else if (empties) {
      for (let i = 0; i < Number(empties[1]); i++) ws.send("");
    } else if (big) {
      ws.send(new Uint8Array(Number(big[1]) << 20).fill(9));
    } else {
      ws.send(`got ${typeof message === "string" ? message.length : message.byteLength}`);
    }
  }

  async webSocketClose(ws, code, reason, clean) {
    const closes = (await this.ctx.storage.get("closes")) ?? [];
    closes.push({ code, reason, clean });
    await this.ctx.storage.put("closes", closes);
  }
}

export default {
  fetch(request, env) {
    return env.ROOM.getByName("room").fetch(request);
  },
};
"#;

/// A raw client socket, past its handshake.
struct Client {
    stream: TcpStream,
    read: Vec<u8>,
}

impl Client {
    fn connect(dev: &Dev, receive_buffer: Option<i32>) -> Client {
        let stream = TcpStream::connect(("127.0.0.1", dev.port)).unwrap();
        if let Some(bytes) = receive_buffer {
            // A small receive buffer: the kernel can't hide a backlog the
            // client never reads.
            let set = unsafe {
                libc::setsockopt(
                    stream.as_raw_fd(),
                    libc::SOL_SOCKET,
                    libc::SO_RCVBUF,
                    (&bytes as *const i32).cast(),
                    std::mem::size_of::<i32>() as libc::socklen_t,
                )
            };
            assert_eq!(set, 0, "set SO_RCVBUF");
        }
        stream.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
        let mut client = Client { stream, read: Vec::new() };
        write!(
            client.stream,
            "GET /ws HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
        )
        .unwrap();
        while !client.read.windows(4).any(|w| w == b"\r\n\r\n") {
            client.fill().unwrap();
        }
        let end = client.read.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
        let head = String::from_utf8_lossy(&client.read[..end]).into_owned();
        assert!(head.starts_with("HTTP/1.1 101"), "{head}");
        client.read.drain(..end);
        client
    }

    fn fill(&mut self) -> std::io::Result<()> {
        let mut chunk = [0u8; 64 * 1024];
        let read = self.stream.read(&mut chunk)?;
        if read == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        self.read.extend_from_slice(&chunk[..read]);
        Ok(())
    }

    /// One masked frame (RFC 6455, 5.3), with a zero mask key.
    fn send(&mut self, fin: bool, opcode: u8, payload: &[u8]) -> std::io::Result<()> {
        let mut frame = vec![if fin { 0x80 } else { 0 } | opcode, 0x80 | 127];
        frame.extend_from_slice(&(payload.len() as u64).to_be_bytes());
        frame.extend_from_slice(&[0, 0, 0, 0]);
        frame.extend_from_slice(payload);
        self.stream.write_all(&frame)
    }

    /// The next frame from the server: its opcode and payload.
    fn next(&mut self) -> std::io::Result<(u8, Vec<u8>)> {
        loop {
            if self.read.len() >= 2 {
                let short = usize::from(self.read[1] & 0x7f);
                let (length, head) = match short {
                    126 if self.read.len() >= 4 => (usize::from(u16::from_be_bytes([self.read[2], self.read[3]])), 4),
                    127 if self.read.len() >= 10 => (u64::from_be_bytes(self.read[2..10].try_into().unwrap()) as usize, 10),
                    126 | 127 => (usize::MAX, 0),
                    length => (length, 2),
                };
                if length != usize::MAX && self.read.len() >= head + length {
                    let opcode = self.read[0] & 0x0f;
                    let payload = self.read[head..head + length].to_vec();
                    self.read.drain(..head + length);
                    return Ok((opcode, payload));
                }
            }
            self.fill()?;
        }
    }
}

/// The closes the object heard, once there are `count`.
fn closes(dev: &Dev, count: usize) -> serde_json::Value {
    let until = Instant::now() + Duration::from_secs(30);
    loop {
        let (closes, _) = dev.json("/closes");
        if closes.as_array().unwrap().len() >= count {
            return closes;
        }
        assert!(Instant::now() < until, "closes: {closes}\n{}", dev.output());
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn a_message_past_32_mib_ends_the_socket_with_1009_and_one_at_32_mib_arrives() {
    let dir = tempfile::tempdir().unwrap();
    project(dir.path(), WORKER, &[("ROOM", "Room")]);
    let dev = Dev::start(dir.path());
    let chunk = vec![1u8; MIB];

    // Exactly 32 MiB, in 1 MiB fragments: taken whole.
    let mut client = Client::connect(&dev, None);
    for index in 0..32 {
        client.send(index == 31, if index == 0 { 0x2 } else { 0x0 }, &chunk).unwrap();
    }
    assert_eq!(client.next().unwrap(), (0x1, format!("got {}", 32 * MIB).into_bytes()));
    drop(client);

    // Past it: the socket ends with 1009 before the message is whole. The
    // client stops 2 MiB past the cap, within what the server reads after
    // its close.
    let mut client = Client::connect(&dev, None);
    let mut sent = 0;
    for index in 0..34 {
        if client.send(false, if index == 0 { 0x2 } else { 0x0 }, &chunk).is_err() {
            break;
        }
        sent += 1;
    }
    let (opcode, payload) = client.next().unwrap();
    assert_eq!(opcode, 0x8, "a close, after {sent} MiB sent");
    assert_eq!(u16::from_be_bytes([payload[0], payload[1]]), 1009, "{}", String::from_utf8_lossy(&payload));
    let heard = closes(&dev, 2);
    let close = heard.as_array().unwrap().iter().find(|close| close["code"] == 1009);
    assert_eq!(close.map(|close| &close["clean"]), Some(&serde_json::json!(false)), "{heard}");
}

#[test]
fn a_peer_that_stops_reading_ends_its_socket_with_1011() {
    let dir = tempfile::tempdir().unwrap();
    project(dir.path(), WORKER, &[("ROOM", "Room")]);
    let dev = Dev::start(dir.path());

    // A frame as large as the queue holds is still sent whole to a reader.
    let mut client = Client::connect(&dev, None);
    client.send(true, 0x1, b"big 32").unwrap();
    let (opcode, payload) = client.next().unwrap();
    assert_eq!((opcode, payload.len()), (0x2, 32 * MIB));
    drop(client);
    closes(&dev, 1);

    // 96 MiB to a client that reads nothing: the object hears 1011.
    let mut client = Client::connect(&dev, Some(4096));
    client.send(true, 0x1, b"flood 96").unwrap();
    let heard = closes(&dev, 2);
    let close = heard.as_array().unwrap().iter().find(|close| close["code"] == 1011);
    assert_eq!(close.map(|close| &close["clean"]), Some(&serde_json::json!(false)), "{heard}");
    drop(client);

    // Empty frames count too: a million of them fill the queue as well.
    let mut client = Client::connect(&dev, Some(4096));
    client.send(true, 0x1, b"flood 1").unwrap();
    client.send(true, 0x1, b"empties 1000000").unwrap();
    let heard = closes(&dev, 3);
    assert_eq!(heard.as_array().unwrap().iter().filter(|close| close["code"] == 1011).count(), 2, "{heard}");
    drop(client);
}
