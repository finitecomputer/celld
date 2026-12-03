// Modified by Ryuz Corp (Cello): outbound fetch deadline conformance, from
// ryuzcorp/cello's tests/fetch_timeout_conformance.rs (d0e4168), adapted to
// this fork's test support.

//! `CELLD_FETCH_TIMEOUT_S` bounds one outbound fetch up to its response
//! head, not its body. A Worker reading a body that keeps sending (a model's
//! streamed answer, a download) reads it to the end, however long that
//! takes. A body that goes silent still ends, at `CELLD_HTTP_STREAM_IDLE_S`
//! without a byte, so a peer that stops answering can't hold a Worker's turn.

#![cfg(unix)]
// A test of the binary drives real processes, sockets, files, and clocks.
#![allow(clippy::disallowed_methods)]

mod support;

use std::io::{Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

use support::Dev;

const FETCH_BUDGET_S: u64 = 2;
/// Longer than the fetch budget, so a body bounded by the wrong one shows.
const IDLE_BUDGET_S: u64 = 4;
/// The streaming origin sends this many chunks, 150 ms apart: about 3.6 s,
/// past the fetch budget, with no gap near the idle budget.
const STREAM_CHUNKS: usize = 24;
const CHUNK: &[u8] = b"data: tick\n\n";

const WORKER: &str = r#"
const ORIGIN = "http://127.0.0.1:__ORIGIN_PORT__";
const message = (error) => String(error && (error.message || error));

export default {
  async fetch(request) {
    const path = new URL(request.url).pathname;
    const started = Date.now();
    if (path === "/head") {
      try {
        const response = await fetch(ORIGIN + "/head");
        return Response.json({ ok: true, status: response.status, ms: Date.now() - started });
      } catch (error) {
        return Response.json({ ok: false, ms: Date.now() - started, error: message(error) });
      }
    }
    let bytes = 0;
    let idleFrom = started;
    try {
      const reader = (await fetch(ORIGIN + path)).body.getReader();
      for (;;) {
        const { done, value } = await reader.read();
        if (done) return Response.json({ ok: true, bytes, ms: Date.now() - started });
        bytes += value.length;
        idleFrom = Date.now();
      }
    } catch (error) {
      return Response.json({ ok: false, bytes, ms: Date.now() - started, idleMs: Date.now() - idleFrom, error: message(error) });
    }
  },
};
"#;

/// The request's head, read whole.
fn read_head(stream: &mut TcpStream) -> Vec<u8> {
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        match stream.read(&mut byte) {
            Ok(1) => head.push(byte[0]),
            _ => break,
        }
    }
    head
}

fn chunk(stream: &mut TcpStream, body: &[u8]) {
    let _ = write!(stream, "{:x}\r\n", body.len());
    let _ = stream.write_all(body);
    let _ = stream.write_all(b"\r\n");
    let _ = stream.flush();
}

/// `/stream` sends past the fetch budget; `/stall` sends one chunk and goes
/// silent; anything else (`/head`) never answers. A silent peer holds its
/// connection past every budget here, so a request can only end by a bound.
fn serve_origin(listener: TcpListener) {
    for stream in listener.incoming() {
        let Ok(mut stream) = stream else { continue };
        std::thread::spawn(move || {
            let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
            let head = read_head(&mut stream);
            let answer = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
            if head.starts_with(b"GET /stream ") {
                let _ = stream.write_all(answer);
                for _ in 0..STREAM_CHUNKS {
                    chunk(&mut stream, CHUNK);
                    std::thread::sleep(Duration::from_millis(150));
                }
                let _ = stream.write_all(b"0\r\n\r\n");
            } else if head.starts_with(b"GET /stall ") {
                let _ = stream.write_all(answer);
                chunk(&mut stream, CHUNK);
                std::thread::sleep(Duration::from_secs(20));
            } else {
                std::thread::sleep(Duration::from_secs(20));
            }
        });
    }
}

#[test]
fn a_fetch_is_bounded_by_its_head_and_an_idle_body_not_by_a_total() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let origin = listener.local_addr().unwrap().port();
    std::thread::spawn(move || serve_origin(listener));
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("wrangler.jsonc"),
        r#"{ "name": "test", "main": "index.js", "compatibility_date": "2026-01-01", "no_bundle": true }"#,
    )
    .unwrap();
    std::fs::write(dir.path().join("index.js"), WORKER.replace("__ORIGIN_PORT__", &origin.to_string())).unwrap();
    let dev = Dev::start_with(
        dir.path(),
        &[
            ("CELLD_FETCH_TIMEOUT_S", &FETCH_BUDGET_S.to_string()),
            ("CELLD_HTTP_STREAM_IDLE_S", &IDLE_BUDGET_S.to_string()),
        ],
    );
    let around = |ms: u64, budget_s: u64| (budget_s * 500..=budget_s * 3000).contains(&ms);

    // A head that never comes still ends at the fetch budget.
    let (out, _) = dev.json("/head");
    assert_eq!(out["ok"], false, "{out}");
    assert!(around(out["ms"].as_u64().unwrap(), FETCH_BUDGET_S), "{out}");

    // A body that keeps sending is read whole, past the fetch budget.
    let (out, _) = dev.json("/stream");
    assert_eq!(out["ok"], true, "a live body was cut: {out}");
    assert_eq!(out["bytes"], STREAM_CHUNKS * CHUNK.len(), "{out}");
    assert!(out["ms"].as_u64().unwrap() >= FETCH_BUDGET_S * 1000, "{out}");

    // A body that goes silent ends at the idle bound, not the fetch budget.
    let (out, _) = dev.json("/stall");
    assert_eq!(out["ok"], false, "{out}");
    assert_eq!(out["bytes"], CHUNK.len(), "{out}");
    let idle = out["idleMs"].as_u64().unwrap();
    assert!((IDLE_BUDGET_S * 1000 - 500..=IDLE_BUDGET_S * 3000).contains(&idle), "{out}");
}
