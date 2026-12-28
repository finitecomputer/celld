//! A promise a Durable Object's request left behind, settled by a later
//! request of the same object after the first has answered, does its I/O for
//! that later request, as on workerd, where an actor's requests share its I/O.
//! The continuation runs under the earlier, retired request's name (V8 gives a
//! reaction the context it captured), so celld must look past that name to
//! the object and residency it carries. Nothing else may adopt it: another
//! object's request, its own facet's, and the same object after its stay in
//! the isolate ended each refuse its I/O. A refused op never starts, the node
//! logs the refusal, and the continuation goes no further, as it would on a
//! request that has ended.
//!
//! A self-hosted SimpleX door restarts its runner this way: the container's
//! exit settles `monitor()` in the exit wake's event, and the restart that
//! continuation starts must not be lost.

#![cfg(unix)]
// A test of the binary drives real processes, sockets, files, and clocks.
#![allow(clippy::disallowed_methods)]

mod support;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant};

use support::{project, Dev};

/// One object class whose requests leave promises behind and settle them,
/// steered by `?step=`, and a facet class that can settle them too.
///
/// The promises and what refused continuations saw are module state, so a
/// promise one object left can be settled by another object's request, by its
/// own facet's, or by its own object back in this isolate after a drop.
/// `isolate` names the module instance, so a test can tell that both sides of
/// a case ran in one isolate.
const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

const isolate = crypto.randomUUID();
const left = new Map();
const outcomes = new Map();
const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const leave = (key) => new Promise((resolve) => left.set(key, resolve));
const letGo = (key) => {
  const resolve = left.get(key);
  if (resolve === undefined) return false;
  resolve();
  return true;
};
const settled = (done, key) =>
  done ? new Response("let go") : new Response("nothing left under " + key, { status: 404 });
// A subrequest, to a port nothing listens on: run, it fails to connect;
// refused, it never starts. Once it settles the continuation records the
// outcome and writes the object's storage, through the handle of the stay
// that left it.
const leaveFetch = (key, storage) =>
  leave(key).then(async () => {
    try {
      await fetch("http://127.0.0.1:9/");
      outcomes.set(key, "fetched");
    } catch (error) {
      outcomes.set(key, String(error?.message ?? error));
    }
    await storage.put(key, 1);
  });

export class Child extends DurableObject {
  async put(value) {
    await this.ctx.storage.put("value", value);
    return "put";
  }
  async read() {
    return (await this.ctx.storage.get("value")) ?? null;
  }
  isolate() {
    return isolate;
  }
  release(key) {
    return letGo(key);
  }
}

export class Waiter extends DurableObject {
  child() {
    return this.ctx.facets.get("child", () => ({ class: this.ctx.exports.Child }));
  }

  async fetch(request) {
    const url = new URL(request.url);
    const key = url.searchParams.get("key") ?? "key";
    switch (url.searchParams.get("step")) {
      // A timer, then a write of its own storage, each run only after this
      // request has answered. The write counts, so a continuation run twice
      // would show.
      case "arm":
        leave(key).then(async () => {
          await pause(10);
          const runs = (await this.ctx.storage.get(key)) ?? 0;
          await this.ctx.storage.put(key, runs + 1);
        });
        return new Response("armed");
      // A call to its own facet, which only the facet's parent may make.
      case "arm-facet":
        leave(key).then(async () => {
          try {
            outcomes.set(key, await this.child().put("ran"));
          } catch (error) {
            outcomes.set(key, String(error?.message ?? error));
          }
        });
        return new Response("armed");
      case "arm-fetch":
        leaveFetch(key, this.ctx.storage);
        return new Response("armed");
      // Wait until another object's request lets this go on, so what follows
      // runs in that object's turn, and start a critical section there: its
      // continuations name this request as their origin and the other
      // object's as their driver. Leave a subrequest behind inside it.
      case "arm-in-block":
        await new Promise((resolve) => left.set(key + ":go", resolve));
        await this.ctx.blockConcurrencyWhile(async () => {
          leaveFetch(key, this.ctx.storage);
        });
        return new Response("armed");
      // Several keys, comma-separated, in this one request.
      case "release":
        return settled(key.split(",").map(letGo).every(Boolean), key);
      // From a timer this request leaves running once it has answered.
      case "release-later":
        setTimeout(() => letGo(key), Number(url.searchParams.get("ms")));
        return new Response("later");
      // Settled in a request of this object's facet: an object of its own.
      case "release-by-facet":
        return settled(await this.child().release(key), key);
      case "facet-isolate":
        return Response.json({ isolate, facet: await this.child().isolate() });
      case "read":
        return Response.json({
          isolate,
          runs: (await this.ctx.storage.get(key)) ?? 0,
          facet: url.searchParams.has("facet") ? await this.child().read() : null,
          outcome: outcomes.get(key) ?? null,
        });
      case "scope":
        return Response.json({ isolate, scope: this.ctx._scope });
    }
    return new Response("no such step", { status: 400 });
  }
}

export default {
  fetch(request, env) {
    const url = new URL(request.url);
    return env.WAITER.getByName(url.searchParams.get("object") ?? "one").fetch(request);
  },
};
"#;

/// What the node logs when it refuses a continuation's I/O.
const REFUSED: &str = "retired_continuation_refused";

/// How long a settled continuation gets to finish its few awaits.
const WITHIN: Duration = Duration::from_secs(10);

fn start() -> (tempfile::TempDir, Dev) {
    let dir = tempfile::tempdir().unwrap();
    project(dir.path(), WORKER, &[("WAITER", "Waiter")]);
    let dev = Dev::start(dir.path());
    (dir, dev)
}

fn step(dev: &Dev, query: &str, want: &str) {
    let answer = dev.get(&format!("/?{query}")).unwrap();
    assert_eq!(answer, (200, want.to_string()), "{query}:\n{}", dev.output());
}

/// What `object` reads back for `key`, once `done` holds or `WITHIN` passes.
fn read_until(
    dev: &Dev,
    object: &str,
    key: &str,
    done: impl Fn(&serde_json::Value) -> bool,
) -> serde_json::Value {
    read_query_until(dev, &format!("object={object}&key={key}&step=read"), done)
}

fn read_query_until(
    dev: &Dev,
    query: &str,
    done: impl Fn(&serde_json::Value) -> bool,
) -> serde_json::Value {
    let deadline = Instant::now() + WITHIN;
    loop {
        let (seen, _) = dev.json(&format!("/?{query}"));
        if done(&seen) || Instant::now() >= deadline {
            return seen;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Arm `key` on `object`, and let its request retire before anything settles
/// it: the request has answered, and the pause outlasts its last turn.
fn arm(dev: &Dev, object: &str, step_name: &str, key: &str) {
    step(dev, &format!("object={object}&key={key}&step={step_name}"), "armed");
    std::thread::sleep(Duration::from_millis(300));
}

/// The continuation, which records `key`'s outcome and writes once its
/// subrequest settles, went no further, and the node logged why.
fn refused(dev: &Dev, object: &str, key: &str) {
    // Until the refusal is logged, or as long as a subrequest let through
    // would take to fail to connect and its write to land.
    let deadline = Instant::now() + WITHIN;
    while !dev.output().contains(REFUSED) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    std::thread::sleep(Duration::from_millis(500));
    let seen = read_until(dev, object, key, |_| true);
    assert!(seen["outcome"].is_null(), "the refused continuation went on: {seen}\n{}", dev.output());
    assert_eq!(seen["runs"], 0, "it wrote nothing: {seen}");
    assert!(dev.output().contains(REFUSED), "no refusal logged:\n{}", dev.output());
}

fn isolate_of(dev: &Dev, object: &str) -> serde_json::Value {
    dev.json(&format!("/?object={object}&step=scope")).0["isolate"].clone()
}

#[test]
fn a_promise_an_answered_request_left_runs_its_io_once_a_later_request_settles_it() {
    // Goal: the left continuation's timer and write run, adopted by the
    // request that settles it. Method: arm, let the arming request retire,
    // release from a second request of the same object, read the write back.
    let (_dir, dev) = start();
    arm(&dev, "one", "arm", "after");
    step(&dev, "object=one&key=after&step=release", "let go");

    let seen = read_until(&dev, "one", "after", |seen| seen["runs"] == 1);
    assert_eq!(seen["runs"], 1, "the continuation's timer and write ran: {seen}\n{}", dev.output());
}

#[test]
fn a_left_promise_reaches_its_own_objects_facet() {
    // Goal: a left continuation acts for its object's running request even
    // where celld checks which object is running (a facet's parent, as a
    // container's owner): the check the door's restart met. Method: arm a
    // facet call, release it from a later request, read the facet's write.
    let (_dir, dev) = start();
    arm(&dev, "one", "arm-facet", "facet");
    step(&dev, "object=one&key=facet&step=release", "let go");

    let seen = read_query_until(&dev, "object=one&key=facet&step=read&facet", |seen| {
        !seen["outcome"].is_null()
    });
    assert_eq!(seen["outcome"], "put", "the facet call ran: {seen}\n{}", dev.output());
    assert_eq!(seen["facet"], "ran", "{seen}");
}

#[test]
fn another_objects_request_cannot_adopt_a_left_promise() {
    // Goal: the boundary stays at the object. Method: object one leaves a
    // subrequest behind, object two's request settles it in one isolate; the
    // subrequest is refused, and the refusal logged.
    let (_dir, dev) = start();
    arm(&dev, "one", "arm-fetch", "cross");
    assert_eq!(isolate_of(&dev, "one"), isolate_of(&dev, "two"), "both objects in one isolate");
    step(&dev, "object=two&key=cross&step=release", "let go");

    refused(&dev, "one", "cross");
}

#[test]
fn its_own_facets_request_cannot_adopt_a_left_promise() {
    // Goal: the turn decides. A continuation that runs in a turn of another
    // object acts for nobody, even when that object is the one closest to
    // it, its facet (same isolate, same storage root, an object of its own),
    // and even while a request of its own object waits on that facet.
    // Method: object one leaves a subrequest behind, and a later request of
    // one asks its facet to settle it; the subrequest is refused.
    let (_dir, dev) = start();
    arm(&dev, "one", "arm-fetch", "facet-turn");
    let (isolates, _) = dev.json("/?object=one&step=facet-isolate");
    assert_eq!(isolates["isolate"], isolates["facet"], "the object and its facet in one isolate");
    step(&dev, "object=one&key=facet-turn&step=release-by-facet", "let go");

    refused(&dev, "one", "facet-turn");
}

#[test]
fn several_left_promises_each_run_once_when_one_request_settles_them_twice() {
    // Goal: replay. Method: three requests each leave a promise; one later
    // request settles all three, and another settles them all again. The
    // three continuations of three retired requests are adopted by one
    // request, each runs, and each runs once.
    let (_dir, dev) = start();
    let keys = ["first", "second", "third"];
    for key in keys {
        arm(&dev, "one", "arm", key);
    }
    for _ in 0..2 {
        step(&dev, "object=one&key=first,second,third&step=release", "let go");
    }

    for key in keys {
        let seen = read_until(&dev, "one", key, |seen| seen["runs"] != 0);
        assert_eq!(seen["runs"], 1, "{key}: {seen}\n{}", dev.output());
    }
    // The second settles run nothing late either.
    std::thread::sleep(Duration::from_millis(300));
    for key in keys {
        let seen = read_until(&dev, "one", key, |_| true);
        assert_eq!(seen["runs"], 1, "{key}: {seen}");
    }
}

/// Arm `key` in a critical section that object one's request starts in
/// object two's turn, and let both requests retire.
fn arm_in_block(dev: &Dev, key: &str) {
    std::thread::scope(|threads| {
        let arming =
            threads.spawn(|| dev.get(&format!("/?object=one&key={key}&step=arm-in-block")).unwrap());
        // One's request waits for `go` to be left, then for two to settle it.
        let deadline = Instant::now() + WITHIN;
        loop {
            let (status, _) = dev.get(&format!("/?object=two&key={key}:go&step=release")).unwrap();
            if status == 200 {
                break;
            }
            assert!(Instant::now() < deadline, "one never waited for go:\n{}", dev.output());
            std::thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(arming.join().unwrap(), (200, "armed".to_string()), "{}", dev.output());
    });
    assert_eq!(isolate_of(dev, "one"), isolate_of(dev, "two"), "both objects in one isolate");
    std::thread::sleep(Duration::from_millis(300));
}

#[test]
fn a_promise_a_critical_section_left_cannot_lend_its_io_to_the_object_that_drove_it() {
    // Goal: a critical section's [origin, driver] pair resolves together.
    // Object one's request, continued in object two's turn, starts a block
    // there: its continuations name one as origin and two as driver. Once
    // both have answered, a later request of two settles a promise the block
    // left. Two is not the origin's object, so the subrequest is refused.
    let (_dir, dev) = start();
    arm_in_block(&dev, "driven");
    step(&dev, "object=two&key=driven&step=release", "let go");

    refused(&dev, "one", "driven");
}

#[test]
fn a_promise_a_critical_section_left_runs_its_io_for_its_origins_object() {
    // Goal: the same pair, settled by a later request of its origin's
    // object, acts for that request whole: its resources and its
    // subrequest alike, so nothing is let through on one half and refused
    // on the other. Method: as above, settled by one; the subrequest runs,
    // and fails to connect.
    let (_dir, dev) = start();
    arm_in_block(&dev, "origin");
    step(&dev, "object=one&key=origin&step=release", "let go");

    let seen = read_until(&dev, "one", "origin", |seen| !seen["outcome"].is_null());
    // Its own failure to connect, which names the port, not a refusal.
    assert!(
        seen["outcome"].as_str().is_some_and(|outcome| outcome.contains("127.0.0.1:9")),
        "the subrequest ran: {seen}\n{}",
        dev.output()
    );
    let seen = read_until(&dev, "one", "origin", |seen| seen["runs"] == 1);
    assert_eq!(seen["runs"], 1, "and its write after: {seen}");
    assert!(!dev.output().contains(REFUSED), "nothing refused:\n{}", dev.output());
}

/// The node's operator listener, from the line it announces it with.
fn operator(dev: &Dev) -> String {
    let output = dev.output();
    let (_, rest) = output
        .split_once("celld internal listening on ")
        .unwrap_or_else(|| panic!("no operator listener announced:\n{output}"));
    rest.split_whitespace().next().unwrap().to_string()
}

fn post(address: &str, path: &str) -> String {
    let mut stream = TcpStream::connect(address).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    write!(stream, "POST {path} HTTP/1.0\r\nhost: localhost\r\ncontent-length: 0\r\n\r\n").unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    response
}

#[test]
fn a_left_promise_acts_for_nothing_once_its_object_was_dropped_and_came_back() {
    // Goal: restart. A drop ends the residency the promise was left in, so
    // the same object back in the same isolate is not the event it acts for:
    // its earlier instance's state was released, and a write from it would
    // span the two. Method: arm a subrequest, evict the object while object
    // two keeps the isolate, wake the object in that isolate again and
    // settle the promise from its new residency's request: refused.
    let (_dir, dev) = start();
    arm(&dev, "one", "arm-fetch", "dropped");
    let (scope, _) = dev.json("/?object=one&step=scope");
    let isolate = scope["isolate"].clone();
    assert_eq!(isolate_of(&dev, "two"), isolate, "object two holds the isolate");
    let cell = scope["scope"].as_str().unwrap().to_string();

    let evicted = post(&operator(&dev), &format!("/evict/{cell}"));
    assert!(evicted.contains(" 200 "), "evict {cell}: {evicted}\n{}", dev.output());
    assert_eq!(isolate_of(&dev, "one"), isolate, "the object came back to its isolate");
    step(&dev, "object=one&key=dropped&step=release", "let go");

    refused(&dev, "one", "dropped");
}

#[test]
fn a_left_promise_acts_for_nothing_through_an_event_that_outlived_its_residency() {
    // Goal: restart, the other way round. A request of the object can still
    // run after it answered, on a timer it left, when the object is dropped
    // and comes back. The residency both belong to has ended, so the promise
    // acts for nothing even in that request's turn. Method: arm a
    // subrequest; a second request answers and leaves a timer that settles
    // it; evict and wake the object before the timer fires: refused. A
    // refused continuation's next lines could write the new stay's storage,
    // so it goes no further.
    let (_dir, dev) = start();
    arm(&dev, "one", "arm-fetch", "outlived");
    let (scope, _) = dev.json("/?object=one&step=scope");
    let isolate = scope["isolate"].clone();
    assert_eq!(isolate_of(&dev, "two"), isolate, "object two holds the isolate");
    let cell = scope["scope"].as_str().unwrap().to_string();

    step(&dev, "object=one&key=outlived&step=release-later&ms=1500", "later");
    let evicted = post(&operator(&dev), &format!("/evict/{cell}"));
    assert!(evicted.contains(" 200 "), "evict {cell}: {evicted}\n{}", dev.output());
    assert_eq!(isolate_of(&dev, "one"), isolate, "the object came back to its isolate");

    refused(&dev, "one", "outlived");
}
