//! A node's stop retires an object's leftover work even when that work keeps
//! finishing: an interval of 1 ms left running after the object answered.
//! The driver read a lifecycle cancellation only when its 10 ms tick won over
//! the work, so such work kept the stop unseen until the node's own shutdown
//! bound. The same read lets an alarm's failed last turn end within the
//! handler budget (`fire_alarm`).

#![cfg(unix)]
// A test of the binary drives real processes, sockets, files, and clocks.
#![allow(clippy::disallowed_methods)]

mod support;

use std::time::Duration;

use support::{project, Dev};

const WORKER: &str = r#"
export class Busy {
  constructor(ctx) {
    this.ctx = ctx;
  }

  async fetch() {
    this.ctx.waitUntil(new Promise(() => {
      let ticks = 0;
      setInterval(() => { ticks += 1; }, 1);
    }));
    return Response.json({ busy: true });
  }
}

export default {
  fetch(request, env) {
    return env.BUSY.getByName("busy").fetch(request);
  },
};
"#;

#[test]
fn a_stop_retires_leftover_work_that_keeps_finishing() {
    let dir = tempfile::tempdir().unwrap();
    project(dir.path(), WORKER, &[("BUSY", "Busy")]);
    let mut dev = Dev::start(dir.path());
    let (seen, _) = dev.json("/");
    assert_eq!(seen["busy"], true);
    std::thread::sleep(Duration::from_millis(500));

    let took = dev.terminate(Duration::from_secs(60));
    assert!(
        took.is_some_and(|took| took < Duration::from_secs(10)),
        "the node stopped in {took:?}, not within 10 s, behind leftover work that keeps finishing:\n{}",
        dev.output()
    );
}
