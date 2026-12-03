// Modified by Ryuz Corp (Cello): alarm single-flight conformance, from
// ryuzcorp/cello's tests/alarm_single_flight_conformance.rs (98646c0),
// adapted to this fork's test support.

//! One object runs one copy of its alarm at a time, as workerd does
//! (upstream denoland/celld#256). The handler outlives the operation deadline
//! many times over; the deadline must not fire the alarm again beside the
//! copy still running. A failing alarm still retries, and a hung one ends at
//! the handler budget and retries, one copy at a time.

#![cfg(unix)]
// A test of the binary drives real processes, sockets, files, and clocks.
#![allow(clippy::disallowed_methods)]

mod support;

use std::time::{Duration, Instant};

use support::{project, Dev};

/// The handler sleeps 8 s and beats a timestamp into its own key every 200 ms,
/// so the test can see whether two copies ever ran at once. `hang` parks on a
/// promise that never settles, beating all the while, so only the handler
/// budget ends it.
const WORKER: &str = r#"
const SLEEP_MS = 8000;
const BEAT_MS = 200;

export class Cell {
  constructor(ctx) {
    this.ctx = ctx;
  }

  async alarm() {
    const mode = (await this.ctx.storage.get("mode")) ?? "slow";
    if (mode === "fail") {
      const n = ((await this.ctx.storage.get("fails")) ?? 0) + 1;
      await this.ctx.storage.put("fails", n);
      throw new Error(`fail ${n}`);
    }
    const t0 = (await this.ctx.storage.get("t0")) ?? Date.now();
    const id = `${Date.now()}-${Math.floor(Math.random() * 1e9)}`;
    await this.ctx.storage.put(`copy-${id}`, { start: Date.now() - t0, end: null });
    const beat = async () => {
      const beats = (await this.ctx.storage.get(`beats-${id}`)) ?? [];
      beats.push(Date.now() - t0);
      await this.ctx.storage.put(`beats-${id}`, beats);
    };
    await beat();
    // A copy beats while it runs, parked or not, so copies that ran at once
    // overlap in their beats.
    const timer = setInterval(() => beat().catch(() => {}), BEAT_MS);
    if (mode === "hang") {
      await new Promise(() => {});
      return;
    }
    try {
      await new Promise((resolve) => setTimeout(resolve, SLEEP_MS));
    } finally {
      clearInterval(timer);
    }
    await this.ctx.storage.put(`copy-${id}`, { start: (await this.ctx.storage.get(`copy-${id}`)).start, end: Date.now() - t0 });
  }

  async fetch(request) {
    const url = new URL(request.url);
    const mode = url.searchParams.get("arm");
    if (mode) {
      await this.ctx.storage.deleteAll();
      await this.ctx.storage.put("mode", mode);
      await this.ctx.storage.put("t0", Date.now());
      await this.ctx.storage.setAlarm(Date.now() + 10);
      return Response.json({ armed: mode });
    }
    const copies = [];
    for (const [key, value] of await this.ctx.storage.list({ prefix: "copy-" })) {
      const id = key.slice("copy-".length);
      copies.push({ ...value, beats: (await this.ctx.storage.get(`beats-${id}`)) ?? [] });
    }
    return Response.json({ copies, fails: (await this.ctx.storage.get("fails")) ?? 0 });
  }
}

export default {
  fetch(request, env) {
    const name = new URL(request.url).searchParams.get("name");
    return env.CELL.getByName(name).fetch(request);
  },
};
"#;

/// The most copies whose [first beat, last beat or end] spans overlap. Each
/// copy writes only its own keys, so overlapping copies can't hide each other.
fn most_at_once(log: &serde_json::Value) -> usize {
    let spans: Vec<(i64, i64)> = log["copies"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|copy| {
            let beats: Vec<i64> = copy["beats"].as_array()?.iter().filter_map(|b| b.as_i64()).collect();
            let first = *beats.iter().min()?;
            let last = (*beats.iter().max()?).max(copy["end"].as_i64().unwrap_or(i64::MIN));
            Some((first, last))
        })
        .collect();
    spans
        .iter()
        .map(|(start, end)| spans.iter().filter(|(s, e)| start <= e && s <= end).count())
        .max()
        .unwrap_or(0)
}

/// Polls `name`'s log until `done` holds, for at most `within`.
fn wait_for(dev: &Dev, name: &str, within: Duration, done: impl Fn(&serde_json::Value) -> bool) -> serde_json::Value {
    let until = Instant::now() + within;
    loop {
        let (log, _) = dev.json(&format!("/?name={name}"));
        if done(&log) {
            return log;
        }
        assert!(Instant::now() < until, "{name}: {log}\n{}", dev.output());
        std::thread::sleep(Duration::from_millis(200));
    }
}

#[test]
fn an_alarm_runs_one_copy_at_a_time_past_the_operation_deadline() {
    let dir = tempfile::tempdir().unwrap();
    project(dir.path(), WORKER, &[("CELL", "Cell")]);
    // A 2 s deadline under an 8 s handler: four expiries while it runs. Not
    // shorter: the deadline also bounds the durability proof of the writes
    // that arm the alarm, which a busy machine's disk can take a second over.
    let dev = Dev::start_with(dir.path(), &[("CELLD_OPERATION_DEADLINE_MS", "2000")]);
    dev.json("/?name=slow&arm=slow");

    let log = wait_for(&dev, "slow", Duration::from_secs(40), |log| {
        log["copies"].as_array().unwrap().iter().any(|copy| !copy["end"].is_null())
    });
    // A second copy would start within a deadline or two of the first.
    std::thread::sleep(Duration::from_secs(3));
    let (log_after, _) = dev.json("/?name=slow");
    let copies = log_after["copies"].as_array().unwrap();
    assert_eq!(copies.len(), 1, "the alarm ran more than once: {log_after}\n(first finish: {log})");
    assert_eq!(most_at_once(&log_after), 1, "two copies ran at once: {log_after}");
    let copy = &copies[0];
    assert!(
        copy["end"].as_i64().unwrap() - copy["start"].as_i64().unwrap() >= 7000,
        "the copy ran to its end: {log_after}"
    );
}

#[test]
fn a_failing_alarm_still_retries() {
    let dir = tempfile::tempdir().unwrap();
    project(dir.path(), WORKER, &[("CELL", "Cell")]);
    let dev = Dev::start(dir.path());
    dev.json("/?name=fail&arm=fail");
    wait_for(&dev, "fail", Duration::from_secs(30), |log| log["fails"].as_u64() >= Some(2));
}

#[test]
fn a_hung_alarm_ends_at_the_handler_budget_and_retries_one_copy_at_a_time() {
    let dir = tempfile::tempdir().unwrap();
    project(dir.path(), WORKER, &[("CELL", "Cell")]);
    // The operation deadline (default) never fires first: the 2 s handler
    // budget is the only bound on the parked copy.
    let dev = Dev::start_with(dir.path(), &[("CELLD_HANDLER_BUDGET_S", "2")]);
    dev.json("/?name=hang&arm=hang");

    let log = wait_for(&dev, "hang", Duration::from_secs(30), |log| log["copies"].as_array().unwrap().len() >= 2);
    assert_eq!(most_at_once(&log), 1, "two copies ran at once: {log}");
    assert!(
        log["copies"].as_array().unwrap().iter().all(|copy| copy["end"].is_null()),
        "every copy was ended by the budget, none finished: {log}"
    );
}
