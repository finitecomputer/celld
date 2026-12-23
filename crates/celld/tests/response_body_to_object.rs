//! A response's body stream (an R2 object's, a `fetch` response's, an
//! object's answer's) handed on as a subrequest's body, as workerd hands
//! it: the request that received the stream may send it on, once, to a
//! Durable Object, a service binding or `fetch`, and the bytes arrive
//! whole without the host collecting them. No other request may, by the
//! stream or by its id. Each valid expectation is what workerd 2026-09-30
//! answers for the same Worker; the refusals of another request's stream
//! are workerd's too ("Cannot perform I/O on behalf of a different
//! request"), with celld's words.
//!
//! Method: one `celld dev` with a bucket, an object, a service entrypoint
//! and a plain HTTP server of the test's own, each case a query of the
//! Worker. Sizes cross the 1 MiB line where celld streams a body rather
//! than holding it.

#![cfg(unix)]
// A test of the binary drives real processes, sockets, files, and clocks.
#![allow(clippy::disallowed_methods)]

mod support;

use std::io::{Read as _, Write as _};

use support::{project, Dev};

const WORKER: &str = r#"
import { WorkerEntrypoint } from "cloudflare:workers";

// What a body that arrived holds: its framing, its length and a sum of
// its bytes, so a reordered or truncated body does not pass.
const seen = async (request) => {
  const bytes = new Uint8Array(await request.arrayBuffer());
  let sum = 0;
  for (let i = 0; i < bytes.length; i++) sum = (sum * 31 + bytes[i]) >>> 0;
  return Response.json({
    length: request.headers.get("content-length"),
    encoding: request.headers.get("transfer-encoding"),
    read: bytes.byteLength,
    sum,
  });
};

export class Box {
  constructor(state, env) { this.env = env; }
  async fetch(request) {
    // `GET /answer`: an object's answer, the blob's R2 stream as it is.
    if (request.method === "GET") return new Response((await this.env.BUCKET.get("blob")).body);
    return seen(request);
  }
}

// One request waits with its R2 body; another opens the gate, so the
// waiter resumes in the opener's turn and hands on its own stream there.
export class Gate {
  constructor(state, env) { this.env = env; this.opened = null; this.finished = null; }
  async fetch(request) {
    if (new URL(request.url).pathname === "/wait") {
      const object = await this.env.BUCKET.get("blob");
      let done;
      this.finished = new Promise((resolve) => { done = resolve; });
      await new Promise((resolve) => { this.opened = resolve; });
      try {
        return await this.env.BOX.getByName("box").fetch("https://box/", {
          method: "PUT", body: object.body, headers: { "content-length": String(object.size) },
        });
      } finally {
        done();
      }
    }
    if (!this.opened) return new Response("nobody waits");
    this.opened();
    this.opened = null;
    // the opener stays until the waiter has sent its body
    await this.finished;
    return new Response("opened");
  }
}

export class Echo extends WorkerEntrypoint {
  async fetch(request) { return seen(request); }
}

const blob = (size) => {
  const bytes = new Uint8Array(size);
  for (let i = 0; i < size; i++) bytes[i] = (i * 7 + (i >> 11)) % 251;
  return bytes;
};

// A stream another request received, kept for a later one.
let kept = null;

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const size = Number(url.searchParams.get("size") ?? "0");
    const box = env.BOX.getByName("box");
    // As the cell sends a stage's range on: the stream with its length.
    const put = (body, length) => box.fetch("https://box/", {
      method: "PUT", body, headers: { "content-length": String(length) },
    });
    const fail = (error) => Response.json({ error: String(error?.message ?? error) }, { status: 500 });
    try {
      switch (url.searchParams.get("how")) {
        case "seed":
          await env.BUCKET.put("blob", blob(size));
          return new Response("seeded");
        case "r2": {
          const object = await env.BUCKET.get("blob");
          return await put(object.body, object.size);
        }
        case "r2-range": {
          // the move's `copy`: a range of the object, by a Range header
          const offset = 1000, length = size - 2000;
          const headers = new Headers({ range: `bytes=${offset}-${offset + length - 1}` });
          const object = await env.BUCKET.get("blob", { range: headers });
          return await put(object.body, length);
        }
        case "r2-service": {
          const object = await env.BUCKET.get("blob");
          return await env.ECHO.fetch("https://echo/", {
            method: "PUT", body: object.body, headers: { "content-length": String(object.size) },
          });
        }
        case "r2-fetch": {
          const object = await env.BUCKET.get("blob");
          const echoed = await fetch(url.searchParams.get("to"), {
            method: "PUT", body: object.body, headers: { "content-length": String(object.size) },
          });
          return new Response(await echoed.text(), { status: echoed.status });
        }
        case "r2-teed": {
          const object = await env.BUCKET.get("blob");
          const [left, right] = object.body.tee();
          const sent = await (await put(left, object.size)).json();
          return Response.json({ ...sent, other: (await new Response(right).arrayBuffer()).byteLength });
        }
        case "answer": {
          // another object's answer handed on to this one
          const answer = await env.BOX.getByName("source").fetch("https://box/answer");
          return await put(answer.body, size);
        }
        case "fetched": {
          // a fetch response's body handed on to the object
          const fetched = await fetch(url.searchParams.get("to"));
          return await put(fetched.body, size);
        }
        case "twice": {
          const object = await env.BUCKET.get("blob");
          const first = await (await put(object.body, object.size)).json();
          try {
            await put(object.body, object.size);
            return Response.json({ first, second: "sent" });
          } catch (error) {
            return Response.json({ first, second: String(error?.message ?? error) });
          }
        }
        case "again": {
          // the host's own refusal: a fresh stream renamed as one already sent
          const object = await env.BUCKET.get("blob");
          const id = object.body.__celldStreamId;
          const first = await (await put(object.body, object.size)).json();
          const other = (await env.BUCKET.get("blob")).body;
          other.__celldStreamId = id;
          try {
            await put(other, object.size);
            return Response.json({ first, second: "sent" });
          } catch (error) {
            return Response.json({ first, second: String(error?.message ?? error) });
          }
        }
        case "gated": {
          // a request's continuation resumed in another request's turn
          const gate = env.GATE.getByName(`gate-${size}`);
          const waiting = gate.fetch("https://gate/wait");
          for (let i = 0; i < 500; i++) {
            if ((await (await gate.fetch("https://gate/open")).text()) === "opened") return await waiting;
            await new Promise((resolve) => setTimeout(resolve, 10));
          }
          return fail("nobody waited at the gate");
        }
        case "keep":
          kept = (await env.BUCKET.get("blob")).body;
          return new Response("kept");
        case "kept":
          return await put(kept, size);
        case "late": {
          // handed to this request, then left past celld's idle bound
          const object = await env.BUCKET.get("blob");
          await new Promise((resolve) => setTimeout(resolve, Number(url.searchParams.get("wait"))));
          return await put(object.body, object.size);
        }
        case "forged": {
          // a stream of this request's own, renamed as the kept one
          const mine = (await env.BUCKET.get("blob")).body;
          mine.__celldStreamId = kept.__celldStreamId;
          return await put(mine, size);
        }
      }
    } catch (error) {
      return fail(error);
    }
    return new Response("how?", { status: 400 });
  },
};
"#;

/// Past `INGRESS_STREAM_THRESHOLD` (1 MiB), so every hop streams.
const STREAMED: usize = 3_000_000;

/// Under it, held in memory where celld holds a body.
const SMALL: usize = 300_000;

fn blob(size: usize) -> Vec<u8> {
    (0..size).map(|i| ((i * 7 + (i >> 11)) % 251) as u8).collect()
}

fn sum(bytes: &[u8]) -> u32 {
    bytes
        .iter()
        .fold(0u32, |sum, byte| sum.wrapping_mul(31).wrapping_add(u32::from(*byte)))
}

fn arrived(bytes: &[u8]) -> serde_json::Value {
    serde_json::json!({
        "length": bytes.len().to_string(),
        "encoding": null,
        "read": bytes.len(),
        "sum": sum(bytes),
    })
}

/// A plain HTTP/1.1 server on a thread: `GET` answers `blob(size)` (the
/// size is the path), and `PUT` answers what arrived, as the object does.
fn serve_blobs() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            std::thread::spawn(move || {
                let mut head = Vec::new();
                let mut byte = [0u8; 1];
                while !head.ends_with(b"\r\n\r\n") {
                    if stream.read(&mut byte).unwrap_or(0) == 0 {
                        return;
                    }
                    head.push(byte[0]);
                }
                let head = String::from_utf8_lossy(&head).to_ascii_lowercase();
                let path = head.split(' ').nth(1).unwrap_or("/").trim_start_matches('/').to_string();
                let length = head
                    .lines()
                    .find_map(|line| line.strip_prefix("content-length:"))
                    .and_then(|value| value.trim().parse::<usize>().ok());
                let answer = if head.starts_with("put") {
                    let mut body = vec![0u8; length.unwrap_or(0)];
                    stream.read_exact(&mut body).unwrap();
                    serde_json::json!({
                        "length": length.map(|length| length.to_string()),
                        "encoding": null,
                        "read": body.len(),
                        "sum": sum(&body),
                    })
                    .to_string()
                    .into_bytes()
                } else {
                    blob(path.parse().unwrap_or(0))
                };
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    answer.len()
                );
                let _ = stream.write_all(&answer);
            });
        }
    });
    port
}

#[test]
fn a_response_body_is_handed_on_by_the_request_that_received_it() {
    let dir = tempfile::tempdir().unwrap();
    project(dir.path(), WORKER, &[("BOX", "Box"), ("GATE", "Gate")]);
    let config = dir.path().join("wrangler.jsonc");
    let with_bindings = std::fs::read_to_string(&config).unwrap().replace(
        r#""durable_objects""#,
        r#""r2_buckets": [{ "binding": "BUCKET", "bucket_name": "blobs" }],
  "services": [{ "binding": "ECHO", "service": "test", "entrypoint": "Echo" }],
  "durable_objects""#,
    );
    std::fs::write(&config, with_bindings).unwrap();
    let dev = Dev::start(dir.path());
    let server = serve_blobs();
    let answer = |query: &str| -> (u16, serde_json::Value) {
        let (status, body) = dev
            .get(&format!("/?{query}"))
            .unwrap_or_else(|error| panic!("{query}: {error}\n{}", dev.output()));
        let value = serde_json::from_str(&body)
            .unwrap_or_else(|error| panic!("{query}: {error}: {status} {body}\n{}", dev.output()));
        (status, value)
    };
    let ok = |query: &str| -> serde_json::Value {
        let (status, value) = answer(query);
        assert_eq!(status, 200, "{query}: {value}\n{}", dev.output());
        value
    };

    for size in [SMALL, STREAMED] {
        let (status, seeded) = dev.get(&format!("/?how=seed&size={size}")).unwrap();
        assert_eq!((status, seeded.as_str()), (200, "seeded"), "{}", dev.output());
        let bytes = blob(size);

        // valid: an R2 object's body to an object, whole and ranged (the
        // move's stage `copy`), to a service binding and to `fetch`
        assert_eq!(ok(&format!("how=r2&size={size}")), arrived(&bytes), "r2, {size}");
        assert_eq!(
            ok(&format!("how=r2-range&size={size}")),
            arrived(&bytes[1000..size - 1000]),
            "r2-range, {size}"
        );
        assert_eq!(ok(&format!("how=r2-service&size={size}")), arrived(&bytes), "r2-service, {size}");
        let to = format!("http://127.0.0.1:{server}/");
        assert_eq!(
            ok(&format!("how=r2-fetch&size={size}&to={to}")),
            arrived(&bytes),
            "r2-fetch, {size}"
        );
        // valid: a tee's branch is the request's to hand on too
        let mut teed = arrived(&bytes);
        teed["other"] = size.into();
        assert_eq!(ok(&format!("how=r2-teed&size={size}")), teed, "r2-teed, {size}");
        // valid: an object's answer, and a fetch response, handed on
        assert_eq!(ok(&format!("how=answer&size={size}")), arrived(&bytes), "answer, {size}");
        let to = format!("http://127.0.0.1:{server}/{size}");
        assert_eq!(
            ok(&format!("how=fetched&size={size}&to={to}")),
            arrived(&bytes),
            "fetched, {size}"
        );

        // valid: a request whose code resumes in another request's turn
        // (a promise the other resolved) still hands on its own stream
        assert_eq!(ok(&format!("how=gated&size={size}")), arrived(&bytes), "gated, {size}");

        // replay: a body sent once is not sent again; the first arrived
        let twice = ok(&format!("how=twice&size={size}"));
        assert_eq!(twice["first"], arrived(&bytes), "twice, {size}: {twice}");
        assert_ne!(twice["second"], "sent", "twice, {size}: {twice}");
        // and the host refuses it by its id, whatever stream carries it
        let again = ok(&format!("how=again&size={size}"));
        assert_eq!(again["first"], arrived(&bytes), "again, {size}: {again}");
        assert_eq!(
            again["second"], "durable object: the body stream is gone (read, cancelled or expired)",
            "again, {size}: {again}"
        );

        // invalid: a stream another request received is not this one's,
        // by the stream or by its id; it stays unread for its own request
        let (status, kept) = dev.get(&format!("/?how=keep&size={size}")).unwrap();
        assert_eq!((status, kept.as_str()), (200, "kept"), "{}", dev.output());
        let (status, refused) = answer(&format!("how=kept&size={size}"));
        assert_eq!(status, 500, "kept, {size}: {refused}");
        assert_eq!(
            refused["error"], "durable object: the body stream is not owned",
            "kept, {size}"
        );
        let (status, forged) = answer(&format!("how=forged&size={size}"));
        assert_eq!(status, 500, "forged, {size}: {forged}");
        assert_eq!(
            forged["error"], "durable object: the body stream is not owned",
            "forged, {size}"
        );
    }
}

/// celld expires a stream nobody reads (`CELLD_HTTP_STREAM_IDLE_S`). A
/// response stream left that long is gone when its own request hands it
/// on, and the refusal says so; workerd keeps such a stream, so this one
/// is celld's own limit (docs/cloudflare-compat.md, Streams).
#[test]
fn a_response_body_left_past_the_idle_bound_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    project(dir.path(), WORKER, &[("BOX", "Box")]);
    let config = dir.path().join("wrangler.jsonc");
    let with_bindings = std::fs::read_to_string(&config).unwrap().replace(
        r#""durable_objects""#,
        r#""r2_buckets": [{ "binding": "BUCKET", "bucket_name": "blobs" }],
  "durable_objects""#,
    );
    std::fs::write(&config, with_bindings).unwrap();
    let dev = Dev::start_with(dir.path(), &[("CELLD_HTTP_STREAM_IDLE_S", "1")]);
    let (status, seeded) = dev.get(&format!("/?how=seed&size={STREAMED}")).unwrap();
    assert_eq!((status, seeded.as_str()), (200, "seeded"), "{}", dev.output());

    // valid: within the bound it arrives whole
    let (sent, _) = dev.json("/?how=late&wait=100");
    assert_eq!(sent, arrived(&blob(STREAMED)), "{}", dev.output());
    // invalid: past it, it is gone, and the request is told so
    let (status, body) = dev.get("/?how=late&wait=3000").unwrap();
    let gone: serde_json::Value = serde_json::from_str(&body).unwrap_or_else(|error| panic!("{error}: {body}"));
    assert_eq!(status, 500, "{gone}\n{}", dev.output());
    assert_eq!(
        gone["error"], "durable object: the body stream is gone (read, cancelled or expired)",
        "{}",
        dev.output()
    );
}
