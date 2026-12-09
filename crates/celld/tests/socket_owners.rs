//! A socket answers only its owner: the object that accepted or opened it, or
//! the request that opened it. Code that learns another socket's id can
//! neither write into it nor join it, and a TCP socket one request opened is
//! closed to every other.

#![cfg(unix)]
// A test of the binary drives real processes, sockets, files, and clocks.
#![allow(clippy::disallowed_methods)]

mod support;

use std::io::{Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use support::Dev;

fn loader_project(dir: &std::path::Path, worker: &str, classes: &[&str]) {
    let bindings = classes
        .iter()
        .map(|class| {
            format!(
                r#"{{ "name": "{}", "class_name": "{class}" }}"#,
                class.to_uppercase()
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let names = classes
        .iter()
        .map(|class| format!(r#""{class}""#))
        .collect::<Vec<_>>()
        .join(", ");
    std::fs::write(
        dir.join("wrangler.jsonc"),
        format!(
            r#"{{
  "name": "test",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "no_bundle": true,
  "worker_loaders": [{{ "binding": "LOADER" }}],
  "durable_objects": {{ "bindings": [{bindings}] }},
  "migrations": [{{ "tag": "v1", "new_sqlite_classes": [{names}] }}]
}}"#
        ),
    )
    .unwrap();
    std::fs::write(dir.join("index.js"), worker).unwrap();
}

/// A Room holds its client's hibernatable socket and says which it is. A
/// tenant (a loaded Worker) told that socket's id and scope writes into it by
/// id, and joins it as a Durable Object socket handed to it would be.
const ROOM_WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

const TENANT = String.raw`
export default {
  async fetch(request, env) {
    const out = {};
    try { new WebSocket(env.ID).send("injected-by-id"); out.byId = "sent"; }
    catch (e) { out.byId = "error: " + e.message; }
    try {
      const ws = new WebSocket(undefined, [], { id: env.ID, scope: env.SCOPE });
      ws.accept();
      ws.send("injected-by-join");
      out.join = "sent";
    } catch (e) { out.join = "error: " + e.message; }
    return Response.json(out);
  },
};`;

export class Room extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/ws") {
      const pair = new WebSocketPair();
      this.ctx.acceptWebSocket(pair[1]);
      pair[1].send("hello-from-room");
      await this.ctx.storage.put("socket", pair[1]._id);
      return new Response(null, { status: 101, webSocket: pair[0] });
    }
    if (url.pathname === "/who") {
      return Response.json({
        id: await this.ctx.storage.get("socket"),
        scope: "Room:" + this.ctx.id.toString(),
      });
    }
    for (const ws of this.ctx.getWebSockets()) ws.send("after-attack");
    return new Response("sent");
  }
  webSocketMessage(ws, message) {
    ws.send("room heard " + message);
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/attack") {
      const tenant = env.LOADER.load({
        compatibilityDate: "2026-01-01",
        mainModule: "t.js",
        modules: { "t.js": TENANT },
        env: {
          ID: Number(url.searchParams.get("id")),
          SCOPE: url.searchParams.get("scope"),
        },
        globalOutbound: null,
      });
      return tenant.getEntrypoint().fetch("https://t/");
    }
    return env.ROOM.getByName("room").fetch(request);
  },
};
"#;

/// A WebSocket client of `path`: every text frame it receives, until the
/// Room's `after-attack` frame, a close, or 30 seconds.
fn client(port: u16, path: &str) -> (Arc<Mutex<Vec<String>>>, std::thread::JoinHandle<()>) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nhost: 127.0.0.1\r\nupgrade: websocket\r\nconnection: Upgrade\r\n\
         sec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==\r\nsec-websocket-version: 13\r\n\r\n"
    )
    .unwrap();
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        assert_ne!(
            stream.read(&mut byte).unwrap(),
            0,
            "closed in the handshake"
        );
        head.push(byte[0]);
    }
    assert!(
        head.starts_with(b"HTTP/1.1 101"),
        "{}",
        String::from_utf8_lossy(&head)
    );
    let frames = Arc::new(Mutex::new(Vec::new()));
    let seen = frames.clone();
    let reader = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(30);
        while Instant::now() < deadline {
            let left = deadline.saturating_duration_since(Instant::now());
            stream
                .set_read_timeout(Some(left.max(Duration::from_millis(1))))
                .unwrap();
            let mut head = [0u8; 2];
            if stream.read_exact(&mut head).is_err() {
                return;
            }
            let mut length = u64::from(head[1] & 0x7f);
            if length == 126 {
                let mut extended = [0u8; 2];
                stream.read_exact(&mut extended).unwrap();
                length = u64::from(u16::from_be_bytes(extended));
            }
            let mut payload = vec![0u8; length as usize];
            stream.read_exact(&mut payload).unwrap();
            match head[0] & 0x0f {
                0x1 => {
                    let text = String::from_utf8_lossy(&payload).to_string();
                    let done = text == "after-attack";
                    seen.lock().unwrap().push(text);
                    if done {
                        return;
                    }
                }
                0x8 => return,
                _ => {}
            }
        }
    });
    (frames, reader)
}

// Goal: a tenant that knows a Room's socket id and scope writes nothing into
// it, by id or by joining it, and the Room's client keeps hearing the Room.
#[test]
fn a_socket_answers_only_its_owner() {
    let dir = tempfile::tempdir().unwrap();
    loader_project(dir.path(), ROOM_WORKER, &["Room"]);
    let dev = Dev::start(dir.path());
    let (frames, reader) = client(dev.port, "/ws");
    let (who, _) = dev.json("/who");
    let id = who["id"].as_f64().unwrap();
    let scope = who["scope"].as_str().unwrap();
    let (attack, _) = dev.json(&format!("/attack?id={id}&scope={scope}"));
    let (status, _) = dev.get("/after").unwrap();
    assert_eq!(status, 200);
    reader.join().unwrap();
    let frames = frames.lock().unwrap().clone();
    assert!(
        !frames.iter().any(|frame| frame.contains("injected")),
        "the tenant reached the Room's socket: {frames:?} {attack}"
    );
    assert_eq!(
        frames,
        ["hello-from-room", "after-attack"],
        "{attack}\n{}",
        dev.output()
    );
    assert_eq!(
        attack["join"], "error: WebSocket target was not handed to this caller",
        "{attack}"
    );
}

/// A Box opens a TCP socket in one request and keeps its writer while that
/// request waits; a second request writes through the same writer. The
/// opener then closes its socket.
const BOX_WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
import { connect } from "cloudflare:sockets";

const te = new TextEncoder();
const td = new TextDecoder();

export class Box extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/open") {
      const socket = connect({ hostname: "127.0.0.1", port: Number(url.searchParams.get("port")) });
      const writer = socket.writable.getWriter();
      const reader = socket.readable.getReader();
      await writer.write(te.encode("own|"));
      let seen = "";
      while (!seen.includes("own|")) {
        const { value, done } = await reader.read();
        if (done) break;
        seen += td.decode(value);
      }
      this.writer = writer;
      this.released = new Promise((resolve) => { this.release = resolve; });
      this.ready = true;
      await this.released;
      // Its own socket still works after another request's attempt.
      let wrote;
      try {
        await writer.write(te.encode("end|"));
        while (!seen.includes("end|")) {
          const { value, done } = await reader.read();
          if (done) break;
          seen += td.decode(value);
        }
        wrote = "ok";
      } catch (e) {
        wrote = "error: " + e.message;
      }
      reader.releaseLock();
      writer.releaseLock();
      await socket.close();
      return Response.json({ seen, wrote });
    }
    if (url.pathname === "/ready") return Response.json({ ready: this.ready === true });
    let result;
    try {
      await this.writer.write(te.encode("stolen|"));
      result = "wrote";
    } catch (e) {
      result = "error: " + e.message;
    }
    this.release();
    return Response.json({ result });
  }
}

export default {
  fetch(request, env) {
    return env.BOX.getByName("box").fetch(request);
  },
};
"#;

/// A TCP echo server on an ephemeral port that hands over, when each
/// connection ends, every byte that connection sent.
fn serve_tcp_echo() -> (u16, std::sync::mpsc::Receiver<Vec<u8>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (ended, received) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let ended = ended.clone();
            std::thread::spawn(move || {
                let mut sent = Vec::new();
                let mut buffer = [0u8; 4096];
                while let Ok(read) = stream.read(&mut buffer) {
                    if read == 0 || stream.write_all(&buffer[..read]).is_err() {
                        break;
                    }
                    sent.extend_from_slice(&buffer[..read]);
                }
                let _ = ended.send(sent);
            });
        }
    });
    (port, received)
}

// Goal: a TCP socket answers only the request that opened it: another
// request of the same object, holding its writer, is refused and writes
// nothing, and the opener's socket keeps working, before and after.
#[test]
fn a_tcp_socket_answers_only_the_request_that_opened_it() {
    let (echo, received) = serve_tcp_echo();
    let dir = tempfile::tempdir().unwrap();
    loader_project(dir.path(), BOX_WORKER, &["Box"]);
    let dev = Arc::new(Dev::start(dir.path()));
    let opener = {
        let dev = dev.clone();
        std::thread::spawn(move || dev.json(&format!("/open?port={echo}")).0)
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    while dev.json("/ready").0["ready"] != true {
        assert!(Instant::now() < deadline, "never opened:\n{}", dev.output());
        std::thread::sleep(Duration::from_millis(50));
    }
    let (steal, _) = dev.json("/steal");
    let opened = opener.join().unwrap();
    assert_eq!(
        steal["result"], "error: Cannot perform I/O on behalf of a different request.",
        "{steal}"
    );
    assert_eq!(
        opened,
        serde_json::json!({ "seen": "own|end|", "wrote": "ok" }),
        "{steal}\n{}",
        dev.output()
    );
    // The opener's close ends the connection, after every byte written to it.
    let sent = received.recv_timeout(Duration::from_secs(30)).unwrap();
    assert_eq!(String::from_utf8_lossy(&sent), "own|end|", "{steal}");
}

/// A Server object hands its client end to a Caller object, which keeps the
/// 101 it got in one request while another request of its own reaches for
/// it; and the Server hands the same client end over a second time.
const HANDOVER_WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

export class Server extends DurableObject {
  async fetch(request) {
    if (new URL(request.url).pathname === "/again") {
      return new Response(null, { status: 101, webSocket: this.client });
    }
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    server.addEventListener("message", (event) => server.send("echo " + event.data));
    this.client = client;
    return new Response(null, { status: 101, webSocket: client });
  }
}

const upgrade = { headers: { Upgrade: "websocket" } };

// One message's answer, or "no answer" after a bound.
const roundTrip = (socket, text) => new Promise((resolve) => {
  const late = setTimeout(() => resolve("no answer"), 10_000);
  socket.addEventListener("message", (event) => {
    clearTimeout(late);
    resolve(event.data);
  }, { once: true });
  socket.send(text);
});

const attempt = async (f) => {
  try { return await f(); } catch (e) { return "error: " + String(e && e.message || e); }
};

export class Caller extends DurableObject {
  async fetch(request) {
    const server = this.env.SERVER.getByName(new URL(request.url).searchParams.get("server"));
    switch (new URL(request.url).pathname) {
      case "/hold": {
        this.held = await server.fetch("https://server/open", upgrade);
        this.released = new Promise((resolve) => { this.release = resolve; });
        this.ready = true;
        await this.released;
        const socket = this.held.webSocket;
        socket.accept();
        return Response.json({ mine: await roundTrip(socket, "mine") });
      }
      case "/ready":
        return Response.json({ ready: this.ready === true });
      case "/take": {
        const took = await attempt(async () => {
          this.held.webSocket.accept();
          return "accepted";
        });
        this.release();
        return Response.json({ took });
      }
      case "/twice": {
        const first = (await server.fetch("https://server/open", upgrade)).webSocket;
        first.accept();
        const before = await roundTrip(first, "one");
        const second = await attempt(async () => {
          const other = (await server.fetch("https://server/again", upgrade)).webSocket;
          other.accept();
          return "accepted: " + await roundTrip(other, "two");
        });
        const after = await roundTrip(first, "three");
        return Response.json({ before, second, after });
      }
    }
    return new Response("where?", { status: 404 });
  }
}

export default {
  fetch(request, env) {
    return env.CALLER.getByName("caller").fetch(request);
  },
};
"#;

// Goal: a socket handed to one request is that request's: another request
// of the same object that reaches for the 101 is refused, and the request it
// was handed to still joins it.
#[test]
fn a_handed_over_socket_is_the_receiving_requests() {
    let dir = tempfile::tempdir().unwrap();
    loader_project(dir.path(), HANDOVER_WORKER, &["Caller", "Server"]);
    let dev = Arc::new(Dev::start(dir.path()));
    let holder = {
        let dev = dev.clone();
        std::thread::spawn(move || dev.json("/hold?server=held").0)
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    while dev.json("/ready").0["ready"] != true {
        assert!(Instant::now() < deadline, "never held:\n{}", dev.output());
        std::thread::sleep(Duration::from_millis(50));
    }
    let (take, _) = dev.json("/take");
    let held = holder.join().unwrap();
    assert_eq!(
        take["took"],
        "error: WebSocket target was not handed to this caller",
        "{held}\n{}",
        dev.output()
    );
    assert_eq!(held["mine"], "echo mine", "{take}\n{}", dev.output());
}

// Goal: an object hands its socket over once: a second response with the
// same client end is refused, and the first connection keeps carrying
// frames both ways.
#[test]
fn a_socket_is_handed_over_once() {
    let dir = tempfile::tempdir().unwrap();
    loader_project(dir.path(), HANDOVER_WORKER, &["Caller", "Server"]);
    let dev = Dev::start(dir.path());
    let (got, _) = dev.json("/twice?server=twice");
    assert_eq!(got["before"], "echo one", "{got}\n{}", dev.output());
    assert_eq!(got["after"], "echo three", "{got}\n{}", dev.output());
    let second = got["second"].as_str().unwrap_or_default();
    assert!(
        second.starts_with("error: ") && second.contains("hand over"),
        "{got}\n{}",
        dev.output()
    );
}

/// A Box opens two TLS sockets, holding a reader and a writer of the first
/// and nothing of the second, and waits while another request of the same
/// object calls every entry point of both: once while they are still opening
/// (the test's server holds the TLS handshake) and once they are open. Then
/// it uses both itself.
const GUARDED_WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
import { connect } from "cloudflare:sockets";

const te = new TextEncoder();
const td = new TextDecoder();

const attempt = async (f) => {
  try { await f(); return "allowed"; } catch (e) { return "error: " + String(e && e.message || e); }
};
// A call that reached a stream waiting to open answers "pending".
const bounded = (f) => Promise.race([
  attempt(f),
  new Promise((resolve) => setTimeout(() => resolve("pending"), 1000)),
]);

const echo = async (writer, reader, text) => {
  await writer.write(te.encode(text));
  let seen = "";
  while (!seen.includes(text)) {
    const { value, done } = await reader.read();
    if (done) break;
    seen += td.decode(value);
  }
  return seen;
};

export class Box extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    switch (url.pathname) {
      case "/open": {
        const at = { hostname: "localhost", port: Number(url.searchParams.get("port")) };
        this.s1 = connect(at, { secureTransport: "on" });
        this.s2 = connect(at, { secureTransport: "on" });
        this.w1 = this.s1.writable.getWriter();
        this.r1 = this.s1.readable.getReader();
        this.released = new Promise((resolve) => { this.release = resolve; });
        this.ready = true;
        await this.released;
        let s1, s2;
        try { s1 = await echo(this.w1, this.r1, "own1|"); } catch (e) { s1 = "error: " + e.message; }
        try {
          s2 = await echo(this.s2.writable.getWriter(), this.s2.readable.getReader(), "own2|");
        } catch (e) { s2 = "error: " + e.message; }
        for (const socket of [this.s1, this.s2]) {
          try { await socket.close(); } catch {}
        }
        return Response.json({ s1, s2 });
      }
      case "/ready":
        return Response.json({ ready: this.ready === true });
      case "/foreign": {
        const open = url.searchParams.get("when") === "open";
        if (open) await Promise.all([this.s1.opened, this.s2.opened]);
        const { s1, s2, w1, r1 } = this;
        const legs = {
          write: () => w1.write(te.encode("stolen|")),
          writerClose: () => w1.close(),
          writerAbort: () => w1.abort(),
          read: () => r1.read(),
          readerCancel: () => r1.cancel(),
          getReader: () => s2.readable.getReader(),
          getWriter: () => s2.writable.getWriter(),
          streamCancel: () => s2.readable.cancel(),
          streamClose: () => s2.writable.close(),
          streamAbort: () => s2.writable.abort(),
          pipeTo: () => s2.readable.pipeTo(new WritableStream()),
          startTls: () => s2.startTls(),
          socketClose: () => s1.close(),
          writerRelease: () => w1.releaseLock(),
          readerRelease: () => r1.releaseLock(),
        };
        const out = {};
        for (const [name, f] of Object.entries(legs)) out[name] = await bounded(f);
        if (open) this.release();
        return Response.json(out);
      }
    }
    return new Response("where?", { status: 404 });
  }
}

export default {
  fetch(request, env) {
    return env.BOX.getByName("box").fetch(request);
  },
};
"#;

/// A private CA and a `localhost` certificate it signed, as PEM for the node
/// (`CELLD_EXTRA_CA_FILE`) and DER for the test's server.
fn pki() -> (
    String,
    rustls::pki_types::CertificateDer<'static>,
    rustls::pki_types::PrivateKeyDer<'static>,
) {
    use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, KeyUsagePurpose};
    let ca_key = KeyPair::generate().unwrap();
    let mut ca = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.key_usages = vec![KeyUsagePurpose::KeyCertSign];
    let ca_pem = ca.self_signed(&ca_key).unwrap().pem();
    let issuer = Issuer::new(ca, ca_key);
    let leaf_key = KeyPair::generate().unwrap();
    let leaf = CertificateParams::new(vec!["localhost".to_string()])
        .unwrap()
        .signed_by(&leaf_key, &issuer)
        .unwrap();
    (
        ca_pem,
        leaf.der().clone(),
        rustls::pki_types::PrivateKeyDer::Pkcs8(leaf_key.serialize_der().into()),
    )
}

/// A TLS echo server that holds every handshake until the returned gate
/// opens, so its clients stay opening; each connection's received bytes
/// arrive on the channel when it ends.
type Gate = Arc<(Mutex<bool>, std::sync::Condvar)>;

fn serve_held_tls_echo(
    leaf: rustls::pki_types::CertificateDer<'static>,
    key: rustls::pki_types::PrivateKeyDer<'static>,
) -> (u16, Gate, std::sync::mpsc::Receiver<String>) {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![leaf], key)
        .unwrap();
    let config = Arc::new(config);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let gate: Gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let (ended, received) = std::sync::mpsc::channel();
    let held = gate.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { continue };
            let (config, gate, ended) = (config.clone(), held.clone(), ended.clone());
            std::thread::spawn(move || {
                let (open, opened) = &*gate;
                let mut open = open.lock().unwrap();
                while !*open {
                    open = opened.wait(open).unwrap();
                }
                drop(open);
                let connection = rustls::ServerConnection::new(config).unwrap();
                let mut tls = rustls::StreamOwned::new(connection, stream);
                let mut sent = Vec::new();
                let mut buffer = [0u8; 4096];
                while let Ok(read) = tls.read(&mut buffer) {
                    if read == 0 || tls.write_all(&buffer[..read]).is_err() || tls.flush().is_err()
                    {
                        break;
                    }
                    sent.extend_from_slice(&buffer[..read]);
                }
                let _ = ended.send(String::from_utf8_lossy(&sent).to_string());
            });
        }
    });
    (port, gate, received)
}

// Goal: another request of the object that opened two TLS sockets is
// refused at every entry point of both sockets and their streams, while
// they open and once they are open, and the opener then reads and writes on
// both. The server receives the opener's bytes alone.
#[test]
fn a_tcp_socket_refuses_another_request_while_opening_and_open() {
    let (ca_pem, leaf, key) = pki();
    let (port, gate, received) = serve_held_tls_echo(leaf, key);
    let dir = tempfile::tempdir().unwrap();
    let ca = dir.path().join("ca.pem");
    std::fs::write(&ca, ca_pem).unwrap();
    let project = dir.path().join("project");
    std::fs::create_dir(&project).unwrap();
    loader_project(&project, GUARDED_WORKER, &["Box"]);
    let dev = Arc::new(Dev::start_with(
        &project,
        &[("CELLD_EXTRA_CA_FILE", ca.to_str().unwrap())],
    ));
    let opener = {
        let dev = dev.clone();
        std::thread::spawn(move || dev.json(&format!("/open?port={port}")).0)
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    while dev.json("/ready").0["ready"] != true {
        assert!(Instant::now() < deadline, "never opened:\n{}", dev.output());
        std::thread::sleep(Duration::from_millis(50));
    }
    let (opening, _) = dev.json("/foreign?when=opening");
    {
        let (open, opened) = &*gate;
        *open.lock().unwrap() = true;
        opened.notify_all();
    }
    let (open, _) = dev.json("/foreign?when=open");
    let owner = opener.join().unwrap();
    let refused = "error: Cannot perform I/O on behalf of a different request.";
    for (when, legs) in [("opening", &opening), ("open", &open)] {
        let legs = legs.as_object().unwrap();
        assert_eq!(legs.len(), 15, "{when}: {legs:?}");
        for (leg, outcome) in legs {
            assert_eq!(outcome, refused, "{when} {leg}: {legs:?}\n{}", dev.output());
        }
    }
    assert_eq!(
        owner,
        serde_json::json!({ "s1": "own1|", "s2": "own2|" }),
        "{opening}\n{open}\n{}",
        dev.output()
    );
    let mut sent = [
        received.recv_timeout(Duration::from_secs(30)).unwrap(),
        received.recv_timeout(Duration::from_secs(30)).unwrap(),
    ];
    sent.sort();
    assert_eq!(sent, ["own1|", "own2|"], "{opening}\n{open}");
}
