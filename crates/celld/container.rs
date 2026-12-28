// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Containers attached to Durable Objects: the engine side of
//! `ctx.container`.
//!
//! A cell of a class named in the deployment's `containers` config owns at
//! most one container, named after the cell, on the node that owns the
//! cell. The Durable Object supervises it through the ops in
//! `js/container.rs`; this module performs the effects against a container
//! engine behind the `Backend` trait: the Docker Engine API on a unix
//! socket (Podman serves the same API, `container_docker`), or a libkrun
//! microVM engine with Cloudflare's container API on its own socket
//! (`container_krun`). `CELLD_CONTAINER_ENGINE` picks one.
//!
//! The container is bound to the cell's ownership on this node, not to its
//! residency: an idle eviction leaves it running under an inactivity timer
//! and the next activation of the same cell reconnects to it by name, which
//! is what Cloudflare does and what the `@cloudflare/containers` class's
//! `sleepAfter` alarm relies on. Every other stop destroys it. The
//! container's disk is ephemeral on Cloudflare too, so a takeover that
//! starts fresh is conformant.
//!
//! Images travel through the bucket. `celld deploy` saves each image the
//! config names as a tar at `deploy/images/<id>.tar`, and a node loads it
//! into its engine the first time a cell of that class starts, so a node
//! never talks to a registry.

use crate::asyncrt;
pub use crate::container_krun::{answer_intercepted_websockets, InterceptBody, InterceptedWebSocket};
use anyhow::anyhow;
use bytes::Bytes;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::Duration;
use tokio::sync::{mpsc, watch};

/// One `containers[]` entry of a deployment, as the node sees it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ContainerSpec {
    pub class_name: String,
    /// The image a start that names none runs, `celld-image:<content key>`,
    /// so two deployments of one image share one tar and one load. `None`
    /// under the `durable_object` scheduling policy, whose objects name an
    /// image of `images` in `start()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    /// `ctx.container.images`: names to the references `start()` takes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub images: BTreeMap<String, String>,
    /// `default` (or none) or `durable_object`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduling_policy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_instances: Option<u64>,
    /// The OCI runtime this class runs under, such as `runsc` (gVisor) for
    /// untrusted code. Overrides the node's `CELLD_CONTAINER_RUNTIME` for
    /// this class; `None` takes the node default. A node whose daemon does
    /// not have the runtime fails every start of the class, so the class
    /// runs only where its isolation is available. celld extends the
    /// Cloudflare config here, which has no per-class runtime. Docker only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime: Option<String>,
}

impl ContainerSpec {
    /// Every image a cell of this class may start, the default first.
    pub fn all_images(&self) -> impl Iterator<Item = &String> {
        self.image.iter().chain(self.images.values())
    }
}

/// The reference every engine holds an image under, from its content key.
/// The key hashes the layer digests and the image config, so an engine
/// that rebuilds identical content under a new id still resolves it.
pub fn image_reference(key: &str) -> String {
    format!("celld-image:{key}")
}

/// The bucket key of one saved image, from its reference.
pub fn image_key(image: &str) -> String {
    format!(
        "deploy/images/{}.tar",
        image.trim_start_matches("celld-image:")
    )
}

/// The resources an instance type reserves. Cloudflare's published table;
/// a name outside it is refused at deploy.
pub fn instance_resources(instance_type: &str) -> Option<(f64, u64)> {
    let gib = 1024 * 1024 * 1024;
    Some(match instance_type {
        "lite" | "dev" => (1.0 / 16.0, 256 * 1024 * 1024),
        "basic" => (0.25, gib),
        "standard-1" | "standard" => (0.5, 4 * gib),
        "standard-2" => (1.0, 6 * gib),
        "standard-3" => (2.0, 8 * gib),
        "standard-4" => (4.0, 12 * gib),
        _ => return None,
    })
}

/// The instance type of a class that declares none, as on Cloudflare.
const DEFAULT_INSTANCE_TYPE: &str = "dev";

/// The size a start gives its container: a named type, or `start()`'s
/// custom `{vcpu, memoryMib, diskMb}`.
#[derive(Clone, Debug, PartialEq)]
pub enum Instance {
    Named(String),
    Custom { vcpu: f64, memory_mib: u64, disk_mb: u64 },
}

impl Instance {
    /// vCPUs (a fraction for the small types) and memory in bytes.
    pub fn resources(&self) -> Option<(f64, u64)> {
        match self {
            Instance::Named(name) => instance_resources(name),
            Instance::Custom {
                vcpu, memory_mib, ..
            } => Some((*vcpu, memory_mib * 1024 * 1024)),
        }
    }

    /// The engine API's form, Cloudflare's.
    pub fn to_json(&self) -> Value {
        match self {
            // celld's alias names, Cloudflare's names to the engine.
            Instance::Named(name) => json!(match name.as_str() {
                "dev" => "lite",
                "standard" => "standard-1",
                other => other,
            }),
            Instance::Custom {
                vcpu,
                memory_mib,
                disk_mb,
            } => json!({ "vcpu": vcpu, "memoryMib": memory_mib, "diskMb": disk_mb }),
        }
    }
}

/// This node's running containers per class, published in the node lease so
/// peers can sum a class's instances across the fleet for `max_instances`.
/// Empty when no engine has connected.
pub fn running_instances_by_class() -> std::collections::BTreeMap<String, u64> {
    engine_if_ready().map_or_else(Default::default, |engine| {
        engine.running_instances_by_class()
    })
}

/// Whether `host:port` is a port this node handed `scope` for its own
/// container (`getTcpPort`), which the public-only egress policy lets the
/// object reach though it is a private address.
pub fn owns_address(scope: &str, host: &str, port: u16) -> bool {
    let Some(engine) = engine_if_ready() else {
        return false;
    };
    let Some(cell) = engine.cell(scope) else {
        return false;
    };
    let state = cell.state.lock().unwrap();
    state.running && state.address.serves(host, port)
}

/// How a cell stop treats its container.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Release {
    /// An idle eviction: keep the container under its inactivity timer.
    Keep,
    /// Ownership leaves this node, or the cell is reset: destroy it.
    Destroy,
}

/// The default inactivity window after an idle eviction when the object
/// never set one. The `@cloudflare/containers` alarm wakes the object well
/// inside this to enforce `sleepAfter`, so this is the backstop for an
/// object that never wakes, not the policy.
const DEFAULT_INACTIVITY: Duration = Duration::from_secs(10 * 60);

/// Environment every container sees. The values mirror workerd's local
/// engine: applications read the names, never the values.
const DEFAULT_ENV: &[&str] = &[
    "CLOUDFLARE_COUNTRY_A2=XX",
    "CLOUDFLARE_DEPLOYMENT_ID=xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
    "CLOUDFLARE_LOCATION=loc01",
    "CLOUDFLARE_REGION=REGN",
    "CLOUDFLARE_APPLICATION_ID=xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
];

/// Cloudflare's intercept entries per container: a hostname or a glob
/// counts two (IPv4 and IPv6), an address or a range one.
pub const INTERCEPT_ENTRIES_MAX: usize = 128;

pub struct StartParams {
    /// One of the class's images; `None` takes the class's default.
    pub image: Option<String>,
    /// A snapshot id to restore (`containerSnapshot`), in place of an image.
    pub snapshot: Option<String>,
    pub instance: Option<Instance>,
    pub entrypoint: Option<Vec<String>>,
    pub env: Vec<(String, String)>,
    pub enable_internet: bool,
    pub labels: Vec<(String, String)>,
}

/// What a backend starts: everything decided, nothing left to look up.
pub(crate) struct Launch {
    pub scope: String,
    pub node: String,
    pub class: String,
    /// `None` when `snapshot` is the root.
    pub image: Option<String>,
    pub snapshot: Option<String>,
    /// `NAME=value`, the defaults first.
    pub env: Vec<String>,
    pub labels: Vec<(String, String)>,
    pub entrypoint: Option<Vec<String>>,
    pub enable_internet: bool,
    pub instance: Instance,
    pub runtime: Option<String>,
    pub intercepts: Vec<InterceptRule>,
}

/// How a run ended: the root process's code (137 for a kill), and whether
/// `destroy()` ended it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RunExit {
    pub code: i64,
    pub destroyed: bool,
}

/// One `interceptOutbound*` rule, in the engine's terms.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct InterceptRule {
    /// `http` or `https`.
    pub scheme: &'static str,
    /// A host, a `*.` glob, `*`, an `ip:port`, or a range; an HTTPS host
    /// may end in `:port`.
    pub target: String,
}

impl InterceptRule {
    /// Its entries in Cloudflare's count of 128.
    pub fn entries(&self) -> usize {
        let host = self.target.trim_end_matches(|c: char| c.is_ascii_digit() || c == ':');
        let address = self.target.contains('/')
            || host.parse::<std::net::IpAddr>().is_ok()
            || self.target.parse::<std::net::SocketAddr>().is_ok();
        if address {
            1
        } else {
            2
        }
    }
}

/// fork: one run's outcome, kept while a live `monitor()` of it has yet to
/// read it.
#[derive(Default)]
struct Outcome {
    exit: Option<Result<RunExit, String>>,
    /// The `monitor()`s of the object's current instance that watch this
    /// run and have not read it. Those of an earlier instance went with
    /// it (`CellContainer::activate`): an outcome only they watch is
    /// abandoned.
    watchers: u32,
}

/// Where an intercepted request goes: the binding's route, as
/// `globalOutbound` keeps one, so it outlives the object's isolate.
#[derive(Clone, Debug)]
pub struct ServiceRoute {
    pub generation: crate::generation::GenerationId,
    pub script: String,
    pub entrypoint: Option<String>,
    pub props: Vec<u8>,
}

#[derive(Clone, Debug)]
pub(crate) struct Intercept {
    pub rule: InterceptRule,
    pub route: ServiceRoute,
}

/// What `inspect()` answers for the current run.
#[derive(Clone, Debug, Default)]
struct RunInfo {
    image: String,
    labels: BTreeMap<String, String>,
    from_snapshot: bool,
    started: bool,
}

#[derive(Default)]
struct CellState {
    running: bool,
    /// Where the node dials the container.
    address: Address,
    inactivity: Option<Duration>,
    /// The pending destroy after an idle eviction, aborted when the cell
    /// returns (dropping a task handle only detaches it).
    sweeper: Option<asyncrt::TaskHandle<()>>,
    /// Bumped per start so a wait from a previous run cannot report for
    /// this one.
    run: u64,
    /// The run `destroy()` ended, so its exit reads as destroyed.
    destroyed: Option<u64>,
    info: RunInfo,
    /// `interceptOutbound*` so far, in order: the engine names a match by
    /// its index, and intercepts are only ever added.
    intercepts: Vec<Intercept>,
    /// fork: how many of `intercepts` (the first ones) the engine holds for
    /// this run: an `intercept()` answers once its own is among them.
    installed: usize,
    /// fork: the run whose start failed, and why: an `intercept()` that
    /// waited on that start answers with it (its rule in a launch the
    /// engine refused, or never sent).
    start_failed: Option<(u64, String)>,
}

/// Where the node reaches a container's ports.
#[derive(Clone, Default)]
pub(crate) enum Address {
    #[default]
    None,
    /// Any port at this address (Docker's bridge on Linux).
    Ip(String),
    /// Loopback ports the engine published (Docker elsewhere).
    Published(HashMap<u16, u16>),
    /// A loopback listener per port, made on first use (the krun engine).
    Forwarded(Arc<dyn PortForwarder>),
}

impl std::fmt::Debug for Address {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Address::None => f.write_str("None"),
            Address::Ip(ip) => write!(f, "Ip({ip})"),
            Address::Published(ports) => write!(f, "Published({ports:?})"),
            Address::Forwarded(_) => f.write_str("Forwarded"),
        }
    }
}

impl Address {
    fn serves(&self, host: &str, port: u16) -> bool {
        match self {
            Address::None => false,
            Address::Ip(ip) => ip == host,
            Address::Published(ports) => host == "127.0.0.1" && ports.values().any(|p| *p == port),
            Address::Forwarded(f) => host == "127.0.0.1" && f.serves(port),
        }
    }
}

/// Loopback listeners that reach a container's ports.
pub(crate) trait PortForwarder: Send + Sync {
    /// `127.0.0.1:<port>` for the container's `port`, listening.
    fn address(&self, port: u16) -> Result<String, String>;
    /// Whether this forwarder listens on loopback `port`.
    fn serves(&self, port: u16) -> bool;
    /// Stops every listener.
    fn close(&self);
}

pub struct CellContainer {
    scope: String,
    name: String,
    spec: Arc<ContainerSpec>,
    state: Mutex<CellState>,
    /// Processes `exec()` started in this container. An object drops one
    /// after `output()`; the rest go with the container.
    processes: Mutex<Vec<u64>>,
    /// The exit of the current run, `None` while it runs. `Some(Err)` is
    /// an engine failure the wait could not attribute to the process.
    /// Written with `send_replace`: a plain `send` discards the value
    /// while nobody subscribes, and `monitor()` usually subscribes late.
    exit: watch::Sender<Option<(u64, Result<RunExit, String>)>>,
    /// fork: each run's outcome, kept until the `monitor()`s that watch it
    /// have read it (`watch`, `record`, `unwatch`).
    outcomes: Mutex<BTreeMap<u64, Outcome>>,
    /// fork: the last run whose start ended: up, with the intercepts set
    /// while it was under way installed (or tried), or failed, or destroyed
    /// as it started. An `intercept()` set during a start waits for it.
    up: watch::Sender<u64>,
    /// fork: held while the intercepts are sent to the engine, each send the
    /// whole list as it is once held, so a send that read fewer never
    /// lands after one that read more (the engine replaces them whole).
    intercepts_sent: tokio::sync::Mutex<()>,
}

impl CellContainer {
    pub fn running(&self) -> bool {
        self.state.lock().unwrap().running
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// `host:port` for `getTcpPort(port)`.
    pub fn address(&self, port: u16) -> Result<String, String> {
        let state = self.state.lock().unwrap();
        if !state.running {
            return Err("the container is not running".to_string());
        }
        match &state.address {
            Address::Ip(ip) => Ok(format!("{ip}:{port}")),
            Address::Published(ports) => ports
                .get(&port)
                .map(|host| format!("127.0.0.1:{host}"))
                .ok_or_else(|| {
                    format!(
                        "The container is not listening on port {port}: on this platform a port \
                         must be declared with EXPOSE in the image"
                    )
                }),
            Address::Forwarded(forwarder) => forwarder.address(port),
            Address::None => Err(format!("The container is not listening on port {port}")),
        }
    }

    pub fn set_inactivity(&self, duration: Duration) {
        self.state.lock().unwrap().inactivity = Some(duration);
    }

    /// Open the next run, synchronously, before the start is even queued.
    /// The object's `start()` returns at once and its `monitor()` follows
    /// immediately, so the run they both mean must exist before either
    /// effect runs, or the monitor would find the previous run's exit and
    /// report the new container dead on arrival.
    pub fn begin_run(&self) -> u64 {
        let mut state = self.state.lock().unwrap();
        state.run += 1;
        state.running = true;
        state.address = Address::None;
        state.info = RunInfo::default();
        state.installed = 0;
        state.start_failed = None;
        let run = state.run;
        drop(state);
        self.exit.send_replace(None);
        self.prune_outcomes();
        run
    }

    /// The run `monitor()` waits on: the newest one.
    pub fn current_run(&self) -> u64 {
        self.state.lock().unwrap().run
    }

    /// fork: registers a `monitor()` of the current run, whose outcome is
    /// then kept until it reads it (`unwatch`): the run it means, exactly.
    pub fn watch(&self) -> u64 {
        let run = self.current_run();
        self.outcomes.lock().unwrap().entry(run).or_default().watchers += 1;
        run
    }

    /// fork: whether a `monitor()` of `run` has yet to read its outcome.
    pub fn awaited(&self, run: u64) -> bool {
        self.outcomes.lock().unwrap().get(&run).is_some_and(|outcome| outcome.watchers > 0)
    }

    /// fork: a `monitor()` of `run` has read its outcome; the outcome goes
    /// once none is left to read it.
    pub fn unwatch(&self, run: u64) {
        let mut outcomes = self.outcomes.lock().unwrap();
        if let Some(outcome) = outcomes.get_mut(&run) {
            outcome.watchers = outcome.watchers.saturating_sub(1);
            if outcome.watchers == 0 && outcome.exit.is_some() {
                outcomes.remove(&run);
            }
        }
    }

    /// fork: how run `run` ended, once it has: its exit, or `Err` for an
    /// engine failure the wait could not attribute. `None` until then. Only
    /// that run's own outcome: a later run's start never clears it, and its
    /// end never answers for it.
    pub fn ended(&self, run: u64) -> Option<Result<RunExit, String>> {
        self.outcomes.lock().unwrap().get(&run).and_then(|outcome| outcome.exit.clone())
    }

    /// fork: run `run` ended so: its outcome kept for its watchers, and the
    /// waits on the exit told.
    fn record(&self, run: u64, exit: Result<RunExit, String>) {
        self.outcomes.lock().unwrap().entry(run).or_default().exit = Some(exit.clone());
        self.exit.send_replace(Some((run, exit)));
    }

    /// fork: the object's instance is new (its `ctx.container` made): the
    /// `monitor()`s of any earlier instance went with it, so the outcomes
    /// only they watched are abandoned, and go.
    pub fn activate(&self) {
        let mut outcomes = self.outcomes.lock().unwrap();
        for outcome in outcomes.values_mut() {
            outcome.watchers = 0;
        }
        drop(outcomes);
        self.prune_outcomes();
    }

    /// fork: the ended outcomes no live watcher will read go: each read, or
    /// only abandoned watchers' (`activate`). One a live watcher waits for
    /// is never dropped. Those are bounded by the instance's `monitor()`s
    /// still unsettled: a run must end before the next starts, and the
    /// object's next event (or its exit wake) settles each ended run's.
    fn prune_outcomes(&self) {
        let mut outcomes = self.outcomes.lock().unwrap();
        outcomes.retain(|_, outcome| outcome.exit.is_none() || outcome.watchers > 0);
    }

    /// `inspect()`: the running container's image and labels, or `None`.
    /// The image is empty while it starts and when it came from a snapshot,
    /// as on Cloudflare.
    pub fn inspect(&self) -> Option<Value> {
        let state = self.state.lock().unwrap();
        if !state.running {
            return None;
        }
        let image = if state.info.started && !state.info.from_snapshot {
            state.info.image.clone()
        } else {
            String::new()
        };
        Some(json!({ "image": image, "labels": state.info.labels }))
    }

    /// `ctx.container.images`.
    pub fn images(&self) -> &BTreeMap<String, String> {
        &self.spec.images
    }
}

/// One container engine: the effects `ContainerEngine` orchestrates.
#[async_trait::async_trait]
pub(crate) trait Backend: Send + Sync {
    /// What the engine is, for messages.
    fn kind(&self) -> &'static str;
    /// Reap every container of `node` a previous process left behind.
    async fn reap(&self, node: &str) -> anyhow::Result<()>;
    /// fork: the names of every container of `node`, running or not, as
    /// `running` and `remove` take them: what a previous process left
    /// behind, kept for its objects to adopt (`keep_containers`).
    async fn containers(&self, node: &str) -> anyhow::Result<Vec<String>>;
    /// What every start needs first (Docker: its bridges and the fence).
    async fn prepare(&self) -> anyhow::Result<()>;
    async fn has_image(&self, image: &str) -> anyhow::Result<bool>;
    /// Loads a `docker save` tar holding `image`.
    async fn load_image(&self, image: &str, tar: Bytes) -> anyhow::Result<()>;
    /// The container of that name, if it runs: where its ports are.
    async fn running(&self, name: &str) -> anyhow::Result<Option<Address>>;
    async fn create_and_start(&self, name: &str, launch: Launch) -> anyhow::Result<Address>;
    /// Waits for the root process to end.
    async fn wait(&self, name: &str) -> anyhow::Result<RunExit>;
    async fn signal(&self, name: &str, signal: u32) -> anyhow::Result<()>;
    /// Ends and removes the container; idempotent, errors ignored.
    async fn remove(&self, name: &str);
    async fn exec(&self, name: &str, params: &ExecParams) -> anyhow::Result<ExecStarted>;
    /// `snapshotContainer()`: `{id, size, name?}`.
    async fn snapshot(&self, name: &str, snapshot_name: Option<String>) -> anyhow::Result<Value>;
    /// The running container's intercepts, replaced whole (only ever grown).
    async fn set_intercepts(&self, name: &str, intercepts: &[InterceptRule]) -> anyhow::Result<()>;
    /// Whether `start()` may restore a snapshot.
    fn restores_snapshots(&self) -> bool;
    /// Whether the engine routes intercepted requests back to the object.
    fn intercepts(&self) -> bool;
    /// fork: lets go of what the backend holds outside the engine (the krun
    /// backend's intercept socket), at the node's stop.
    fn close(&self) {}

    /// fork: shows run `run`'s output as the container writes it, each line
    /// an event (`container_output`), as Cloudflare shows a container's
    /// logs. The answer, called once the run has ended and awaited before
    /// its end is told, stops that, showing the last of it when asked to.
    /// `from_now` skips what the container wrote before (a container
    /// adopted from an earlier owner). `None` for an engine whose
    /// containers' output stays in its own logs (Docker's, `docker logs`).
    fn follow_output(&self, _name: &str, _cell: &str, _run: u64, _from_now: bool) -> Option<OutputEnd> {
        None
    }
}

/// fork: the end of a run's output (`Backend::follow_output`): its last
/// read when `true`.
pub(crate) type OutputEnd = Box<dyn FnOnce(bool) -> futures_util::future::BoxFuture<'static, ()> + Send>;

pub struct ContainerEngine {
    backend: Arc<dyn Backend>,
    node: String,
    bucket: Option<crate::bucket::Bucket>,
    /// Per-image load lock, so two cells of one class starting together
    /// load the tar once.
    images: Mutex<HashMap<String, Arc<tokio::sync::Mutex<bool>>>>,
    cells: Mutex<HashMap<String, Arc<CellContainer>>>,
    /// fork: what a previous process of this node left, kept
    /// (`keep_containers`) for each object to adopt as it attaches; the
    /// rest are reaped once `LEFTOVER_GRACE` passes (`reap_unclaimed`).
    leftovers: Mutex<Leftovers>,
    /// fork: a leftover's reap ended (`claim` waits for one under way).
    reaped: tokio::sync::Notify,
    /// fork: whether this node's containers outlive its process
    /// (`keep_containers`, as connected).
    keep: bool,
    /// fork: the node's stop began (`stopping`). A kept container's
    /// inactivity window that ends from then on leaves it running for the
    /// node's next process, when the node keeps its containers.
    stopping: std::sync::atomic::AtomicBool,
}

/// fork: the containers a previous process of this node left, by name: those
/// no object has claimed yet, and those being reaped (now, or again later
/// after a destroy not seen to end). An object whose own is being reaped
/// waits for it (`claim`); no other does.
#[derive(Default)]
struct Leftovers {
    unclaimed: BTreeSet<String>,
    reaping: BTreeSet<String>,
}

/// fork: how long one leftover's destroy, and the look that it is gone, may
/// take before the reap tries it again later (`LEFTOVER_RETRY`).
const LEFTOVER_DESTROY_WAIT: Duration = Duration::from_secs(60);
/// fork: how long the reap waits before trying again the leftovers it could
/// not see gone.
const LEFTOVER_RETRY: Duration = Duration::from_secs(60);

/// fork: how long a kept leftover waits for its object to claim it before it
/// is reaped. Past the platform's longest wait between two touches of an
/// awake computer's container (its save bound, 30 minutes, after which its
/// object saves and so attaches): a leftover still unclaimed then has no
/// object that will want it (one deleted while the node was down).
pub const LEFTOVER_GRACE: Duration = Duration::from_secs(45 * 60);

/// fork: how a run whose wait broke takes its container back (`held_wait`).
#[derive(Clone, Copy, Debug)]
struct Reattach {
    /// How often the engine is asked whether the container still runs; the
    /// least time between two of the run's waits. A wait that held this
    /// long before it broke begins a new spell of breaks.
    every: Duration,
    /// How long one spell of breaks may last, its engine not saying that
    /// the container still runs (or its waits failing as soon as they are
    /// asked), before the run ends with the wait's error.
    max: Duration,
    /// How long one ask may take: an engine that takes it and never
    /// answers is asked again, the spell's bound still counting.
    ask: Duration,
}

/// fork: a placer's restart takes seconds; one that fails and is mended by
/// hand, minutes. Past this, a container nobody can reach counts as gone.
const REATTACH: Reattach = Reattach { every: Duration::from_secs(1), max: Duration::from_secs(10 * 60), ask: Duration::from_secs(10) };

/// fork: run `run`'s end, as its engine tells it. A wait that breaks is not
/// that end: its connection was cut, as a restart of a placer in front of
/// engines (or of an engine whose containers outlive it) cuts it, and the
/// container may run on. So the engine is asked whether the container
/// still runs, every `bounds.every`, and the wait is held again if it does,
/// as celld's own restart takes a running container back (`attach`). The
/// run ends with the wait's error once the engine says its container is
/// gone, or once a spell of breaks has lasted `bounds.max`; and as
/// destroyed once its object destroyed it meanwhile. The run is looked at
/// again after each ask: a destroy or a new start of its name meanwhile
/// ends it, so it never follows a later run. Before, a cut wait read as
/// the run's end while its VM ran on, and its object's next start was
/// refused (409, already running): the computer could not wake.
async fn held_wait(backend: &dyn Backend, cell: &CellContainer, run: u64, bounds: Reattach) -> Result<RunExit, String> {
    let (every_ms, max_ms) = (bounds.every.as_millis() as u64, bounds.max.as_millis() as u64);
    let mut spell: Option<u64> = None;
    // The run's end, once its object destroyed it or started its name
    // again: never followed past it.
    let over = |error: &str| {
        let state = cell.state.lock().unwrap();
        if state.destroyed == Some(run) {
            return Some(Ok(RunExit { code: 137, destroyed: true }));
        }
        (state.run != run).then(|| Err(error.to_string()))
    };
    // Bounded per spell of breaks by `bounds.max` (each pass waits
    // `bounds.every` at least). Spells end only while the engine says the
    // container runs and a wait then holds: bounded by the run's life.
    loop {
        let began = asyncrt::mono_ms();
        let error = match backend.wait(&cell.name).await {
            Ok(exit) => return Ok(exit),
            Err(error) => format!("{error:#}"),
        };
        let broke = asyncrt::mono_ms();
        if broke.saturating_sub(began) >= every_ms {
            spell = None;
        }
        if spell.is_none() {
            tracing::warn!(
                event = "container_wait_broke",
                cell = %cell.scope,
                run,
                error = %error,
                "the container's wait broke; asking its engine whether it still runs"
            );
        }
        let since = *spell.get_or_insert(broke);
        // Bounded by `bounds.max`, checked before each ask, and each ask by
        // `bounds.ask`.
        loop {
            asyncrt::sleep(bounds.every).await;
            if let Some(end) = over(&error) {
                return end;
            }
            if asyncrt::mono_ms().saturating_sub(since) >= max_ms {
                return Err(format!("{error} (its waits broke for {} s)", bounds.max.as_secs()));
            }
            let asked = asyncrt::timeout(bounds.ask, backend.running(&cell.name)).await;
            if let Some(end) = over(&error) {
                return end;
            }
            match asked {
                Ok(Ok(Some(_))) => {
                    tracing::info!(
                        event = "container_wait_resumed",
                        cell = %cell.scope,
                        run,
                        "the container still runs: its wait is held again"
                    );
                    break;
                }
                Ok(Ok(None)) => return Err(error),
                Ok(Err(_)) | Err(_) => continue,
            }
        }
    }
}

/// fork: whether this node's containers outlive its process
/// (`CELLD_KEEP_CONTAINERS=1`; validated at start, `env_vars`). A self-hosted
/// box keeps them: an agent's computer holds work not yet saved, and a
/// node that restarted after a crash finds it still running and adopts it
/// (`attach`), instead of destroying it at connect and at exit as a node
/// that starts clean does (`celld dev`'s default, and the fork's tests').
pub fn keep_containers() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| crate::env_vars::flag("CELLD_KEEP_CONTAINERS", false).expect("validated CELLD_KEEP_CONTAINERS"))
}

/// Which engine `CELLD_CONTAINER_ENGINE` names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EngineChoice {
    /// The Docker Engine API, found as `Docker::discover` finds it.
    Docker,
    /// The krun engine's API socket (`krun:<path>`); its `ports.sock` is
    /// beside it.
    Krun(PathBuf),
    /// No engine (`none`): the node runs no container. A deployment may
    /// still declare `containers`, as a Worker written for Cloudflare does:
    /// its classes' objects activate with a `ctx.container` that never runs,
    /// whose `start()` throws "this node runs no computers", and the deploy
    /// builds no image for them.
    None,
}

impl EngineChoice {
    pub fn parse(value: Option<&str>) -> anyhow::Result<EngineChoice> {
        match value.filter(|v| !v.is_empty()) {
            None | Some("docker") => Ok(EngineChoice::Docker),
            Some("none") => Ok(EngineChoice::None),
            Some(v) => match v.strip_prefix("krun:") {
                Some(path) if path.starts_with('/') => Ok(EngineChoice::Krun(PathBuf::from(path))),
                _ => Err(anyhow!(
                    "CELLD_CONTAINER_ENGINE is `docker`, `krun:<absolute path of the engine's socket>` or `none`"
                )),
            },
        }
    }
}

/// Whether this node runs containers: `CELLD_CONTAINER_ENGINE` names an
/// engine (`docker`, the default, or `krun:`), not `none`. Read from the
/// node's configuration once `configure` has run, and from the variable
/// before (a deploy, which builds no image for a node that runs none).
pub fn runs_containers() -> bool {
    let configured = CONFIG.read().unwrap().as_ref().map(|config| config.choice.clone());
    let choice = configured.unwrap_or_else(|| {
        EngineChoice::parse(std::env::var("CELLD_CONTAINER_ENGINE").ok().as_deref()).unwrap_or(EngineChoice::Docker)
    });
    choice != EngineChoice::None
}

/// What the runtime told this module about the node: set once at start.
struct Config {
    node: String,
    bucket: Option<crate::bucket::Bucket>,
    /// `CELLD_CONTAINER_RUNTIME`: the OCI runtime every container starts
    /// under, such as `runsc` (gVisor) or `kata` (a VM). `None` is the
    /// daemon's default, which is `runc` unless the operator changed it. A
    /// class can override it, see `ContainerSpec::runtime`. Docker only.
    runtime: Option<String>,
    /// `CELLD_CONTAINER_DNS`: the resolvers a container gets. Docker only;
    /// see `container_docker`.
    dns: Vec<String>,
    /// The node's state directory: the Docker engine's resolv.conf, the
    /// krun engine's intercept socket.
    data_dir: PathBuf,
    /// `CELLD_CONTAINER_ENGINE`.
    choice: EngineChoice,
    /// Where intercepted requests are dispatched.
    runtime_manager: Option<crate::runtime::RuntimeManager>,
}

static CONFIG: RwLock<Option<Config>> = RwLock::new(None);
/// The deployment's container classes. Replaced on every generation swap;
/// a running container keeps the spec it started with.
static SPECS: RwLock<Vec<Arc<ContainerSpec>>> = RwLock::new(Vec::new());
/// The deployment's `celld-fence` image; see `Manifest::fence_image`.
static FENCE_IMAGE: RwLock<Option<String>> = RwLock::new(None);
/// The engine, connected on first use. A node whose deployment declares no
/// container class never opens the socket.
static ENGINE: tokio::sync::OnceCell<Arc<ContainerEngine>> = tokio::sync::OnceCell::const_new();

pub fn configure(
    node: String,
    bucket: Option<crate::bucket::Bucket>,
    data_dir: PathBuf,
    runtime_manager: Option<crate::runtime::RuntimeManager>,
) {
    let runtime = std::env::var("CELLD_CONTAINER_RUNTIME")
        .ok()
        .filter(|runtime| !runtime.is_empty());
    let dns = std::env::var("CELLD_CONTAINER_DNS")
        .unwrap_or_default()
        .split(',')
        .map(|resolver| resolver.trim().to_string())
        .filter(|resolver| !resolver.is_empty())
        .collect();
    let choice = match EngineChoice::parse(std::env::var("CELLD_CONTAINER_ENGINE").ok().as_deref()) {
        Ok(choice) => choice,
        Err(error) => {
            tracing::warn!(error = %format!("{error:#}"), "containers use Docker");
            EngineChoice::Docker
        }
    };
    *CONFIG.write().unwrap() = Some(Config {
        node,
        bucket,
        runtime,
        dns,
        data_dir,
        choice,
        runtime_manager,
    });
}

pub fn install_specs(specs: Vec<ContainerSpec>, fence_image: Option<String>) {
    *SPECS.write().unwrap() = specs.into_iter().map(Arc::new).collect();
    *FENCE_IMAGE.write().unwrap() = fence_image;
}

pub fn spec(class: &str) -> Option<Arc<ContainerSpec>> {
    SPECS
        .read()
        .unwrap()
        .iter()
        .find(|spec| spec.class_name == class)
        .cloned()
}

/// The deployment's fence image, which the Docker engine runs once.
pub(crate) fn fence_image() -> Option<String> {
    FENCE_IMAGE.read().unwrap().clone()
}

/// The engine, connecting on the first call. A failure is returned rather
/// than cached, so a daemon that comes up later is found by the next call.
pub async fn engine() -> anyhow::Result<Arc<ContainerEngine>> {
    ENGINE
        .get_or_try_init(|| async {
            let (node, bucket, runtime, dns, data_dir, choice, runtime_manager) = {
                let config = CONFIG.read().unwrap();
                let config = config.as_ref().ok_or_else(|| {
                    anyhow!("the container engine is not configured on this node")
                })?;
                (
                    config.node.clone(),
                    config.bucket.clone(),
                    config.runtime.clone(),
                    config.dns.clone(),
                    config.data_dir.clone(),
                    config.choice.clone(),
                    config.runtime_manager.clone(),
                )
            };
            let backend: Arc<dyn Backend> = match choice {
                EngineChoice::Docker => {
                    let docker = crate::docker::Docker::discover().ok_or_else(|| {
                        anyhow!(
                            "no container engine: set DOCKER_HOST to a unix socket, or run a \
                             Docker or Podman daemon on this node"
                        )
                    })?;
                    Arc::new(crate::container_docker::DockerBackend::new(
                        docker, node.clone(), runtime, dns, &data_dir,
                    ))
                }
                EngineChoice::Krun(socket) => Arc::new(
                    crate::container_krun::KrunBackend::new(socket, &node, &data_dir, runtime_manager)
                        .await?,
                ),
                EngineChoice::None => anyhow::bail!("this node runs no computers"),
            };
            let engine = Arc::new(ContainerEngine::connect(backend, node, bucket, keep_containers()).await?);
            engine.arm_leftover_reap(LEFTOVER_GRACE, LEFTOVER_RETRY);
            Ok(engine)
        })
        .await
        .cloned()
}

/// The engine only if a previous call connected it.
pub fn engine_if_ready() -> Option<Arc<ContainerEngine>> {
    ENGINE.get().cloned()
}

/// Destroy every container of this node at process exit. A preserve
/// shutdown (`celld dev` on Ctrl-C) keeps its cells resident and stops
/// none of them, and a handoff cut by the deadline leaves cells behind
/// too; without this their containers ran on until the next start of the
/// same node reaped them, invisible to the object that owned them.
pub async fn shutdown() {
    let Some(engine) = engine_if_ready() else {
        return;
    };
    // fork: a node that keeps its containers leaves them for the next
    // process's objects to adopt (`keep_containers`)
    if keep_containers() {
        tracing::info!(event = "container_shutdown_kept", "this node's containers outlive it, for its next process to adopt");
        engine.backend.close();
        return;
    }
    if let Err(error) = engine.backend.reap(&engine.node).await {
        tracing::warn!(
            event = "container_shutdown_reap_failed",
            error = %format!("{error:#}"),
            "containers of this node may still be running"
        );
    }
    engine.backend.close();
}

/// fork: the internal request that wakes an object whose container's run
/// ended (`wake_cell`). The harness answers it itself (`__dispatchTo`),
/// never the object's own `fetch()`, after its event settles the
/// `monitor()` watchers whose runs ended.
pub const CONTAINER_EXITED_URL: &str = "http://container.celld.internal/exited";

/// fork: one try of an exit wake, as the object answered it.
#[derive(Debug, PartialEq)]
enum Wake {
    /// The harness answered it (204): its event settled the ended runs'
    /// watchers.
    Acknowledged,
    /// Refused or failed; tried again.
    Refused(String),
    /// The object is not on this node: its instance, and its watchers,
    /// went with it.
    Gone,
}

/// fork: how an exit wake's tries ended.
#[derive(Debug, PartialEq)]
enum Delivered {
    Acknowledged,
    Gone,
    /// No live `monitor()` of the run was left to hear it.
    NoWatcherLeft,
}

/// fork: the spacing of an exit wake's tries (a backoff doubling from
/// `first` to `max`), and how long one try may take (`each`): a try that
/// never answers is cut there and counts as refused.
#[derive(Clone, Copy)]
struct WakeTries {
    first: Duration,
    max: Duration,
    each: Duration,
}

const WAKE_TRIES: WakeTries = WakeTries {
    first: Duration::from_millis(100),
    max: Duration::from_secs(5),
    each: Duration::from_secs(10),
};

/// fork: tries `wake` until the object acknowledges it or is gone, while
/// `awaited` says a live `monitor()` of the run is left to hear it, each try
/// cut at `tries.each`. Not bounded by a count (review): a live watcher's
/// `monitor()` must settle. The watcher's own life bounds it: its object's
/// instance going ends `awaited` (`CellContainer::activate`) or leaves the
/// object gone. Answers how it ended, and how many tries it took.
async fn deliver_wake<W, F>(awaited: impl Fn() -> bool, wake: W, tries: WakeTries) -> (Delivered, u64)
where
    W: Fn() -> F,
    F: std::future::Future<Output = Wake>,
{
    let mut delay = tries.first;
    let mut tried = 0;
    // Bounded by the watcher's life, above.
    loop {
        if !awaited() {
            return (Delivered::NoWatcherLeft, tried);
        }
        tried += 1;
        match asyncrt::timeout(tries.each, wake()).await {
            Ok(Wake::Acknowledged) => return (Delivered::Acknowledged, tried),
            Ok(Wake::Gone) => return (Delivered::Gone, tried),
            Ok(Wake::Refused(why)) => tracing::debug!(tried, why = %why, "an exit wake was not acknowledged"),
            Err(_) => tracing::debug!(tried, "an exit wake had no answer within its bound"),
        }
        asyncrt::sleep(delay).await;
        delay = (delay * 2).min(tries.max);
    }
}

/// fork: wakes the object whose container's run ended, so a `monitor()` an
/// earlier event set, which could not keep that event alive, settles now,
/// as Cloudflare settles it when the container stops. The wake goes past
/// the object's request admission (`RuntimeManager::notify_cell`): its
/// handlers in flight may be the ones waiting for it. It is tried until
/// acknowledged while a live watcher of the run is left (`deliver_wake`).
async fn wake_cell(cell: &CellContainer, run: u64) {
    let runtime = CONFIG.read().unwrap().as_ref().and_then(|config| config.runtime_manager.clone());
    let Some(runtime) = runtime else {
        return;
    };
    let wake = || {
        let (runtime, scope) = (runtime.clone(), cell.scope.clone());
        async move {
            let wake = crate::engine_api::RuntimeFetch {
                url: CONTAINER_EXITED_URL.to_string(),
                method: "POST".to_string(),
                body: crate::engine_api::RequestBody::Bytes(Bytes::new()),
                headers: Vec::new(),
                request_id: None,
                order: None,
                parent: None,
            };
            match runtime.notify_cell(scope, wake).await {
                Ok(Some(answer)) if answer.status == 204 => Wake::Acknowledged,
                Ok(Some(answer)) => Wake::Refused(format!("status {}", answer.status)),
                Ok(None) => Wake::Gone,
                Err(error) => Wake::Refused(format!("{error:#}")),
            }
        }
    };
    let (delivered, tried) = deliver_wake(|| cell.awaited(run), wake, WAKE_TRIES).await;
    if tried > 1 {
        tracing::info!(cell = %cell.scope, run, tried, delivered = ?delivered, "a container's exit wake took more than one try");
    }
}

/// Connect and load every image of the installed specs, ahead of the
/// first cell that needs one. Failures are logged: a node without an
/// engine still serves every other class, and the container class fails
/// at its first `start()` with the same message.
pub async fn prewarm() {
    if !runs_containers() {
        return;
    }
    let engine = match engine().await {
        Ok(engine) => engine,
        Err(error) => {
            tracing::warn!(error = %format!("{error:#}"), "containers are unavailable on this node");
            return;
        }
    };
    if let Err(error) = engine.backend.prepare().await {
        tracing::warn!(
            engine = engine.backend.kind(),
            error = %format!("{error:#}"),
            "the container engine is not ready; no container starts on this node"
        );
    }
    let specs = SPECS.read().unwrap().clone();
    for spec in specs {
        for image in spec.all_images() {
            if let Err(error) = engine.ensure_image(image).await {
                tracing::warn!(
                    class = %spec.class_name,
                    image = %image,
                    error = %format!("{error:#}"),
                    "container image is unavailable"
                );
            }
        }
    }
}

impl ContainerEngine {
    /// Connect to the engine and reap every container a previous process
    /// of this node left behind. A restarted node cannot know which of its
    /// containers still belong to cells it will own again, and a container
    /// whose object has lost track of it is a leak, so a restart starts
    /// clean. The next `start()` of each object creates a fresh one.
    ///
    /// fork: unless it `keep`s them (`keep_containers`): then each is kept
    /// for its object to adopt as it attaches (a container's name is its
    /// node's and its object's, `container_name`, so only its own object
    /// ever claims it), and those no object claims within the grace are
    /// reaped by name (`arm_leftover_reap`).
    async fn connect(
        backend: Arc<dyn Backend>,
        node: String,
        bucket: Option<crate::bucket::Bucket>,
        keep: bool,
    ) -> anyhow::Result<Self> {
        let mut leftovers = Leftovers::default();
        if keep {
            leftovers.unclaimed = backend.containers(&node).await?.into_iter().collect();
            tracing::info!(
                event = "container_leftovers_kept",
                count = leftovers.unclaimed.len(),
                "a previous process's containers are kept, for their objects to adopt"
            );
        } else {
            backend.reap(&node).await?;
        }
        Ok(Self {
            backend,
            node,
            bucket,
            images: Mutex::new(HashMap::new()),
            cells: Mutex::new(HashMap::new()),
            leftovers: Mutex::new(leftovers),
            reaped: tokio::sync::Notify::new(),
            keep,
            stopping: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// fork (FIN-1077): the node's stop began (SIGINT, SIGTERM or a
    /// shutdown request, as `main` leaves its serving loop). A node that
    /// keeps its containers destroys none of them from now on: a kept
    /// container's inactivity window that ends during the stop's handoff
    /// leaves it for the next process, whose object adopts it or whose
    /// leftovers' reap ends it.
    pub fn stopping(&self) {
        self.stopping.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// fork: the reap of the leftovers no object claims within `grace`,
    /// armed once at connect; those it could not see gone are tried again
    /// each `retry` until they are. Ends with the engine (a weak handle).
    fn arm_leftover_reap(self: &Arc<Self>, grace: Duration, retry: Duration) {
        if self.leftovers.lock().unwrap().unclaimed.is_empty() {
            return;
        }
        let weak = Arc::downgrade(self);
        asyncrt::spawn(async move {
            asyncrt::sleep(grace).await;
            // bounded: each pass ends what it can; it stops once none is left
            loop {
                let Some(engine) = weak.upgrade() else { return };
                engine.reap_unclaimed(LEFTOVER_DESTROY_WAIT).await;
                if engine.leftovers.lock().unwrap().reaping.is_empty() {
                    return;
                }
                drop(engine);
                asyncrt::sleep(retry).await;
            }
        });
    }

    /// fork: reaps every leftover no object has claimed, and every one an
    /// earlier pass could not see gone, by name, one at a time. Each is
    /// marked as being reaped just before its own destroy, so an object
    /// that attaches meanwhile waits for its own alone (`claim`), then finds
    /// it gone: it starts afresh, and no reap reaches what it starts. A
    /// destroy is said only once the engine no longer runs it; one not seen
    /// to end within `wait` (`LEFTOVER_DESTROY_WAIT`) stays marked, said,
    /// for the next pass. Answers how many it saw gone.
    async fn reap_unclaimed(&self, wait: Duration) -> usize {
        let names: Vec<String> = {
            let leftovers = self.leftovers.lock().unwrap();
            // in name order, so one held at the engine holds up only those after it
            leftovers.unclaimed.union(&leftovers.reaping).cloned().collect()
        };
        let mut gone = 0;
        for name in names {
            {
                // still nobody's: an object that claimed it since keeps it
                let mut leftovers = self.leftovers.lock().unwrap();
                if !leftovers.unclaimed.remove(&name) && !leftovers.reaping.contains(&name) {
                    continue;
                }
                leftovers.reaping.insert(name.clone());
            }
            let ended = asyncrt::timeout(wait, async {
                self.backend.remove(&name).await;
                // gone from the node's list, stopped ones too: a container
                // only stopped (Docker's kill, its delete failed) still is
                matches!(self.backend.containers(&self.node).await, Ok(list) if !list.contains(&name))
            })
            .await
            .unwrap_or(false);
            if ended {
                tracing::warn!(
                    event = "container_leftover_reaped",
                    container = %name,
                    "no object claimed this container a previous process left: destroyed"
                );
                self.leftovers.lock().unwrap().reaping.remove(&name);
                self.reaped.notify_waiters();
                gone += 1;
            } else {
                tracing::warn!(
                    event = "container_leftover_reap_failed",
                    container = %name,
                    "a container a previous process left, claimed by no object, is not seen destroyed: tried again later"
                );
            }
        }
        gone
    }

    /// fork: `name` claimed by its object as it attaches: a kept leftover of
    /// that name is never reaped from now on. One being reaped now is waited
    /// for first (`reap_unclaimed`).
    async fn claim(&self, name: &str) {
        // bounded: each turn waits for one reap of this name, which ends
        loop {
            // made before the look, so a reap that ends between the two
            // still wakes it (`Notify::notified`)
            let reaped = self.reaped.notified();
            {
                let mut leftovers = self.leftovers.lock().unwrap();
                if !leftovers.reaping.contains(name) {
                    leftovers.unclaimed.remove(name);
                    return;
                }
            }
            reaped.await;
        }
    }

    /// Make an image present in the engine, loading it from the bucket when
    /// it is not. Idempotent and serialized per image.
    pub async fn ensure_image(&self, image: &str) -> anyhow::Result<()> {
        let lock = self
            .images
            .lock()
            .unwrap()
            .entry(image.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(false)))
            .clone();
        let mut loaded = lock.lock().await;
        if *loaded {
            return Ok(());
        }
        if self.backend.has_image(image).await? {
            tracing::info!(image, "container image present in the engine");
            *loaded = true;
            return Ok(());
        }
        let bucket = self
            .bucket
            .as_ref()
            .ok_or_else(|| anyhow!("image {image} is not present in the container engine"))?;
        let key = image_key(image);
        let (tar, _) = bucket.get(&key).await?.ok_or_else(|| {
            anyhow!("image {image} is not in the bucket at {key}; run `celld deploy`")
        })?;
        let bytes = tar.len();
        self.backend.load_image(image, tar).await?;
        tracing::info!(image, bytes, "container image loaded from the bucket");
        *loaded = true;
        Ok(())
    }

    /// The cell's container handle, adopting a container a previous
    /// activation on this node left running. Called at cell start for a
    /// class with a spec; the object's `running` reads the answer.
    pub async fn attach(&self, scope: &str, class: &str) -> anyhow::Result<Arc<CellContainer>> {
        let spec = spec(class).ok_or_else(|| anyhow!("class {class} has no container"))?;
        self.attach_with(scope, spec).await
    }

    /// `attach`, its class's spec found.
    async fn attach_with(&self, scope: &str, spec: Arc<ContainerSpec>) -> anyhow::Result<Arc<CellContainer>> {
        let cell = {
            let mut cells = self.cells.lock().unwrap();
            let cell = cells.entry(scope.to_string()).or_insert_with(|| {
                Arc::new(CellContainer {
                    scope: scope.to_string(),
                    name: container_name(&self.node, scope),
                    spec,
                    state: Mutex::new(CellState::default()),
                    processes: Mutex::new(Vec::new()),
                    exit: watch::channel(None).0,
                    outcomes: Mutex::new(BTreeMap::new()),
                    up: watch::channel(0).0,
                    intercepts_sent: tokio::sync::Mutex::new(()),
                })
            });
            // A returning cell cancels the destroy its eviction armed.
            if let Some(sweeper) = cell.state.lock().unwrap().sweeper.take() {
                sweeper.abort();
            }
            cell.clone()
        };
        // fork: its container, if a previous process left it, is its own
        // now, never reaped as nobody's (`keep_containers`)
        self.claim(&cell.name).await;
        let running = self.backend.running(&cell.name).await?;
        // A container this handle did not start, left running by an
        // earlier owner of the name: give it a run so `monitor()` has an
        // exit to wait for. The run opens before the address lands, because
        // opening one clears it.
        let adopted = running.is_some() && !cell.running();
        if adopted {
            let run = cell.begin_run();
            {
                let mut state = cell.state.lock().unwrap();
                state.info.started = true;
                // fork: an earlier owner installed its intercepts
                state.installed = state.intercepts.len();
            }
            cell.up.send_replace(run);
            self.watch_exit(&cell, run, true);
        }
        let mut state = cell.state.lock().unwrap();
        state.running = running.is_some();
        state.address = running.unwrap_or_default();
        drop(state);
        Ok(cell)
    }

    /// The cell's handle, if the cell started on this node.
    pub fn cell(&self, scope: &str) -> Option<Arc<CellContainer>> {
        self.cells.lock().unwrap().get(scope).cloned()
    }

    /// The cell whose container has this name.
    pub(crate) fn cell_named(&self, name: &str) -> Option<Arc<CellContainer>> {
        self.cells
            .lock()
            .unwrap()
            .values()
            .find(|cell| cell.name == name)
            .cloned()
    }

    /// The route of the intercept a container's engine named by index.
    /// fork: with the container's cell and its current run, which the node
    /// logs each intercepted request under.
    pub(crate) fn intercept_route(&self, name: &str, index: usize) -> Option<(ServiceRoute, String, u64)> {
        let cell = self.cell_named(name)?;
        let state = cell.state.lock().unwrap();
        state
            .intercepts
            .get(index)
            .map(|i| (i.route.clone(), cell.scope.clone(), state.run))
    }

    /// This node's running containers per class.
    fn running_instances_by_class(&self) -> std::collections::BTreeMap<String, u64> {
        let mut counts = std::collections::BTreeMap::new();
        for cell in self.cells.lock().unwrap().values() {
            if cell.running() {
                *counts.entry(cell.spec.class_name.clone()).or_insert(0) += 1;
            }
        }
        counts
    }

    /// Refuse a start that would put the class over its fleet-wide
    /// `max_instances`. The fleet count is this node's own running
    /// containers of the class, read live, plus every peer's count from the
    /// shared capacity sample; `begin_run` already marked the starting cell
    /// running, so the live count includes it. A class with no
    /// `max_instances`, or a node with no bucket to read the sample from as
    /// under `celld dev`, has no fleet ceiling. See
    /// [`crate::ownership_store::fleet_class_instances`] for the staleness
    /// the sample admits.
    async fn enforce_instance_ceiling(&self, cell: &CellContainer) -> anyhow::Result<()> {
        let Some(max) = cell.spec.max_instances else {
            return Ok(());
        };
        let class = &cell.spec.class_name;
        let here = self
            .cells
            .lock()
            .unwrap()
            .values()
            .filter(|other| other.running() && other.spec.class_name == *class)
            .count() as u64;
        let elsewhere = match &self.bucket {
            Some(bucket) => {
                crate::ownership_store::fleet_class_instances(bucket, class, &self.node).await
            }
            None => 0,
        };
        anyhow::ensure!(
            here + elsewhere <= max,
            "container class {class} is at its max_instances limit of {max}: \
             {here} on this node and {elsewhere} on other nodes",
        );
        Ok(())
    }

    /// Start the cell's container for the run `begin_run` opened. The
    /// object's `start()` returns before this completes, as on Cloudflare;
    /// a failure surfaces through `monitor()`.
    pub async fn start(
        &self,
        cell: &Arc<CellContainer>,
        run: u64,
        params: StartParams,
    ) -> anyhow::Result<()> {
        let started = self.create_and_start(cell, params).await;
        let (address, launched) = match started {
            Ok(started) => started,
            Err(error) => {
                // `start()` is fire-and-forget for the object, and its
                // `monitor()` sees this error only if it was already
                // waiting; say it here too, or a start that fails fast
                // leaves no trace anywhere.
                tracing::warn!(
                    event = "container_start_failed",
                    cell = %cell.scope,
                    engine = self.backend.kind(),
                    error = %format!("{error:#}"),
                    "the container did not start"
                );
                let mut state = cell.state.lock().unwrap();
                state.running = false;
                if state.run == run {
                    state.start_failed = Some((run, format!("{error:#}")));
                }
                drop(state);
                cell.record(run, Err(format!("{error:#}")));
                cell.up.send_replace(run);
                return Err(error);
            }
        };
        // `destroy()` may have come while the start was under way (`start()`
        // returns at once, and its object can destroy at once): what the
        // start made goes too, and the run ends destroyed.
        let (destroyed, added) = {
            let mut state = cell.state.lock().unwrap();
            let destroyed = state.destroyed == Some(run) || state.run != run;
            if !destroyed {
                state.running = true;
                state.address = address;
                state.info.started = true;
                state.installed = launched;
            }
            (destroyed, state.intercepts.len() > launched)
        };
        // fork: the intercepts the object set while the start was under way
        // (its `start()` returns at once, and an object sets its intercepts
        // right after, as on Cloudflare) are installed before the start
        // counts as up (`up`), which the `intercept()` that set each waits
        // for: it answers once the engine holds its rule, sending it itself
        // when this send failed, and so returns that failure.
        if !destroyed && added {
            if let Err(error) = self.send_intercepts(cell).await {
                tracing::warn!(
                    event = "container_intercepts_failed",
                    cell = %cell.scope,
                    engine = self.backend.kind(),
                    error = %format!("{error:#}"),
                    "the intercepts set during the start did not reach the engine"
                );
            }
        }
        cell.up.send_replace(run);
        if destroyed {
            self.backend.remove(&cell.name).await;
            cell.record(
                run,
                Ok(RunExit {
                    code: 137,
                    destroyed: true,
                }),
            );
            return Ok(());
        }
        self.watch_exit(cell, run, false);
        Ok(())
    }

    /// Wait for the container's root process to end and publish the exit
    /// for `run`; a later run's start has already replaced the state.
    /// fork: the run's output is shown meanwhile (`follow_output`), its last
    /// before the exit is told: the object that hears it may restart the
    /// container, and its output goes with it. Not when a later run has
    /// begun (a `destroy()`, then a `start()`): the name is that run's, and
    /// the destroyed run's output went with it. `adopted`: a container an
    /// earlier owner started, whose output so far was that owner's to show.
    fn watch_exit(&self, cell: &Arc<CellContainer>, run: u64, adopted: bool) {
        let backend = self.backend.clone();
        let cell_ = cell.clone();
        let output = backend.follow_output(&cell.name, &cell.scope, run, adopted);
        asyncrt::spawn(async move {
            let result = held_wait(&*backend, &cell_, run, REATTACH).await;
            if let Some(end) = output {
                let latest = cell_.state.lock().unwrap().run == run;
                end(latest).await;
            }
            let destroyed = {
                let mut state = cell_.state.lock().unwrap();
                let destroyed = state.destroyed == Some(run);
                if state.run == run {
                    state.running = false;
                    if let Address::Forwarded(forwarder) = std::mem::take(&mut state.address) {
                        forwarder.close();
                    }
                }
                destroyed
            };
            let result = result.map(|exit| RunExit {
                code: exit.code,
                destroyed: exit.destroyed || destroyed,
            });
            cell_.record(run, result);
            wake_cell(&cell_, run).await;
        })
        .detach();
    }

    /// The container's address, and how many intercepts it started with.
    async fn create_and_start(
        &self,
        cell: &CellContainer,
        params: StartParams,
    ) -> anyhow::Result<(Address, usize)> {
        self.backend.prepare().await?;
        self.enforce_instance_ceiling(cell).await?;
        let spec = &cell.spec;
        let image = match (&params.image, &params.snapshot) {
            (Some(_), Some(_)) => {
                return Err(anyhow!("start(): pass an image or a containerSnapshot, not both"))
            }
            (Some(image), None) => {
                if !spec.all_images().any(|known| known == image) {
                    return Err(anyhow!(
                        "start(): the image must be one of ctx.container.images or the class's image"
                    ));
                }
                Some(image.clone())
            }
            (None, Some(_)) => {
                if !self.backend.restores_snapshots() {
                    return Err(anyhow!(
                        "start(): containerSnapshot is not supported by celld's {} engine",
                        self.backend.kind()
                    ));
                }
                None
            }
            (None, None) => Some(spec.image.clone().ok_or_else(|| {
                anyhow!("start(): this class has the durable_object scheduling policy; pass an image")
            })?),
        };
        if let Some(image) = &image {
            self.ensure_image(image).await?;
        }
        let instance = params.instance.clone().unwrap_or_else(|| {
            Instance::Named(
                spec.instance_type
                    .clone()
                    .unwrap_or_else(|| DEFAULT_INSTANCE_TYPE.to_string()),
            )
        });
        instance
            .resources()
            .ok_or_else(|| anyhow!("start(): {instance:?} is not an instance type"))?;
        let mut env: Vec<String> = DEFAULT_ENV.iter().map(|entry| entry.to_string()).collect();
        env.push(format!("CLOUDFLARE_DURABLE_OBJECT_ID={}", cell.scope));
        env.extend(
            params
                .env
                .iter()
                .map(|(name, value)| format!("{name}={value}")),
        );
        let intercepts = {
            let mut state = cell.state.lock().unwrap();
            state.info = RunInfo {
                image: image.clone().unwrap_or_default(),
                labels: params.labels.iter().cloned().collect(),
                from_snapshot: params.snapshot.is_some(),
                started: false,
            };
            state.intercepts.iter().map(|i| i.rule.clone()).collect::<Vec<_>>()
        };
        let launched = intercepts.len();
        // A container under a non-default runtime is Docker's matter; the
        // class names one, else the node default.
        let runtime = spec.runtime.clone();
        let address = self.backend
            .create_and_start(
                &cell.name,
                Launch {
                    scope: cell.scope.clone(),
                    node: self.node.clone(),
                    class: spec.class_name.clone(),
                    image,
                    snapshot: params.snapshot,
                    env,
                    labels: params.labels,
                    entrypoint: params.entrypoint,
                    enable_internet: params.enable_internet,
                    instance,
                    runtime,
                    intercepts,
                },
            )
            .await?;
        Ok((address, launched))
    }

    /// Wait for run `run` to end. fork: that run's own outcome, which a
    /// later start never clears (`CellContainer::record`).
    pub async fn monitor(&self, cell: &Arc<CellContainer>, run: u64) -> Result<RunExit, String> {
        let mut receiver = cell.exit.subscribe();
        loop {
            if let Some(result) = cell.ended(run) {
                return result;
            }
            if receiver.changed().await.is_err() {
                return Err("the container engine went away".to_string());
            }
        }
    }

    pub async fn destroy(&self, cell: &Arc<CellContainer>) -> anyhow::Result<()> {
        {
            let mut state = cell.state.lock().unwrap();
            state.destroyed = Some(state.run);
        }
        self.backend.remove(&cell.name).await;
        let mut state = cell.state.lock().unwrap();
        state.running = false;
        if let Address::Forwarded(forwarder) = std::mem::take(&mut state.address) {
            forwarder.close();
        }
        Ok(())
    }

    pub async fn signal(&self, cell: &Arc<CellContainer>, signal: u32) -> anyhow::Result<()> {
        self.backend.signal(&cell.name, signal).await
    }

    /// `snapshotContainer({name})`.
    pub async fn snapshot(&self, cell: &Arc<CellContainer>, name: Option<String>) -> anyhow::Result<Value> {
        if !cell.running() {
            return Err(anyhow!("snapshotContainer() requires a running container."));
        }
        self.backend.snapshot(&cell.name, name).await
    }

    /// `interceptOutbound*`: added for the cell's container's life, and to a
    /// running container at once. Cloudflare's count of 128 entries holds.
    /// fork: a rule the container has already (its scheme and target) takes
    /// the new binding in its place, as on Cloudflare, where the Sandbox
    /// SDK's `DirectoryBackup` re-registers its host for each grant and
    /// deny; adding it again grew the list to the cap, past which every
    /// intercept was refused. Its index, which the engine names, is kept.
    pub async fn intercept(
        &self,
        cell: &Arc<CellContainer>,
        rule: InterceptRule,
        route: ServiceRoute,
    ) -> anyhow::Result<()> {
        // Refused before it is recorded: a rule kept for an engine that
        // cannot route it would refuse every later start.
        anyhow::ensure!(
            self.backend.intercepts(),
            "interceptOutboundHttp() is not supported by celld's {} engine",
            self.backend.kind()
        );
        let (index, waited) = {
            let mut state = cell.state.lock().unwrap();
            let index = match state.intercepts.iter().position(|i| i.rule == rule) {
                Some(index) => {
                    state.intercepts[index].route = route;
                    index
                }
                None => {
                    let used: usize = state.intercepts.iter().map(|i| i.rule.entries()).sum();
                    anyhow::ensure!(
                        used + rule.entries() <= INTERCEPT_ENTRIES_MAX,
                        "a container takes at most {INTERCEPT_ENTRIES_MAX} intercept entries (a hostname counts two)"
                    );
                    state.intercepts.push(Intercept { rule, route });
                    state.intercepts.len() - 1
                }
            };
            // the start under way, if one is: this rule is its to install,
            // in its launch or after it
            let starting = state.running && *cell.up.borrow() < state.run;
            (index, starting.then_some(state.run))
        };
        // fork: answered once the engine holds the rule, never before: a
        // start under way is waited out (it installs what was set meanwhile,
        // in its launch or after it, before it counts as up). A start that
        // failed is the error of each registration that waited on it; a
        // rule a start did not install is sent here, its failure returned.
        // A container that is not running holds none, and no start was
        // asked to install the rule: its next start takes it with the rest.
        // Bounded by the start, which ends either way (`up`).
        let mut up = cell.up.subscribe();
        loop {
            let starting = {
                let state = cell.state.lock().unwrap();
                if state.installed > index {
                    return Ok(());
                }
                if !state.running {
                    return match (waited, &state.start_failed) {
                        (Some(run), Some((failed, error))) if *failed == run => {
                            Err(anyhow!("the start this intercept waited on failed: {error}"))
                        }
                        _ => Ok(()),
                    };
                }
                *up.borrow_and_update() < state.run
            };
            if !starting {
                return self.send_intercepts(cell).await;
            }
            if up.changed().await.is_err() {
                return Err(anyhow!("the container engine went away"));
            }
        }
    }

    /// fork: the container's intercepts, all of them as they are once the
    /// send is held, to the engine, when it runs; a start under way sends
    /// what was added meanwhile itself (`start`).
    async fn send_intercepts(&self, cell: &CellContainer) -> anyhow::Result<()> {
        let _held = cell.intercepts_sent.lock().await;
        let rules = {
            let state = cell.state.lock().unwrap();
            let running = state.running && state.info.started;
            running.then(|| (state.run, state.intercepts.iter().map(|i| i.rule.clone()).collect::<Vec<_>>()))
        };
        if let Some((run, rules)) = rules {
            self.backend.set_intercepts(&cell.name, &rules).await?;
            let mut state = cell.state.lock().unwrap();
            if state.run == run {
                state.installed = state.installed.max(rules.len());
            }
        }
        Ok(())
    }

    /// The cell left this node's runtime. An idle eviction keeps the
    /// container for its inactivity window; anything else destroys it, and
    /// the stop waits for that: a drain ends the process right after its
    /// last stop, and a destroy left to a detached task did not always get
    /// its two daemon calls in before the exit.
    pub async fn release(self: &Arc<Self>, scope: &str, release: Release) {
        let Some(cell) = self.cell(scope) else {
            return;
        };
        match release {
            Release::Keep => {
                let window = cell
                    .state
                    .lock()
                    .unwrap()
                    .inactivity
                    .unwrap_or(DEFAULT_INACTIVITY);
                let engine = self.clone();
                let cell_ = cell.clone();
                let sweeper = asyncrt::spawn(async move {
                    asyncrt::sleep(window).await;
                    // fork: a node that keeps its containers leaves this one
                    // for its next process once its stop began (`stopping`)
                    if engine.keep && engine.stopping.load(std::sync::atomic::Ordering::SeqCst) {
                        return;
                    }
                    engine.forget(&cell_).await;
                });
                if let Some(previous) = cell.state.lock().unwrap().sweeper.replace(sweeper) {
                    previous.abort();
                }
            }
            Release::Destroy => self.forget(&cell).await,
        }
    }

    async fn forget(&self, cell: &Arc<CellContainer>) {
        let _ = self.destroy(cell).await;
        for id in cell.processes.lock().unwrap().drain(..) {
            drop_process(id);
        }
        let mut cells = self.cells.lock().unwrap();
        if cells
            .get(&cell.scope)
            .is_some_and(|current| Arc::ptr_eq(current, cell))
        {
            cells.remove(&cell.scope);
        }
    }

    pub async fn exec(
        &self,
        cell: &Arc<CellContainer>,
        params: ExecParams,
    ) -> anyhow::Result<Arc<ExecProcess>> {
        // fork: an exec while the start is under way waits for it, as on
        // Cloudflare, where exec() on a container still starting runs once it
        // is up; the krun engine refuses one (409, still starting). Up is the
        // start's end (`up`), after it installed the intercepts set while it
        // ran, never its container's start alone, or an exec could reach a
        // host before its intercept. Bounded by the start, which ends either
        // way.
        let mut up = cell.up.subscribe();
        loop {
            {
                let state = cell.state.lock().unwrap();
                if !state.running {
                    return Err(anyhow!("exec() requires a running container."));
                }
                if *up.borrow_and_update() >= state.run {
                    break;
                }
            }
            if up.changed().await.is_err() {
                return Err(anyhow!("the container engine went away"));
            }
        }
        let pty = params.pty.is_some();
        let started = self.backend.exec(&cell.name, &params).await?;
        let process = Arc::new(ExecProcess {
            id: next_exec_id(),
            owner: cell.scope.clone(),
            pid: started.pid,
            pty,
            io: started.io,
            stdout: tokio::sync::Mutex::new(started.stdout),
            stderr: tokio::sync::Mutex::new(started.stderr),
            exit_code: tokio::sync::Mutex::new(None),
        });
        processes()
            .lock()
            .unwrap()
            .insert(process.id, process.clone());
        cell.processes.lock().unwrap().push(process.id);
        Ok(process)
    }
}

/// Where an exec's output goes, as `exec()`'s options say.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputMode {
    Pipe,
    Ignore,
    /// stderr only: folded into stdout.
    Combined,
}

pub struct ExecParams {
    pub cmd: Vec<String>,
    pub env: Vec<(String, String)>,
    pub cwd: Option<String>,
    pub user: Option<String>,
    pub stdin: bool,
    pub stdout: OutputMode,
    pub stderr: OutputMode,
    /// A pseudo-terminal of `(cols, rows)`.
    pub pty: Option<(u16, u16)>,
}

/// An exec's running half, the engine's: its input, its end, its signals.
#[async_trait::async_trait]
pub(crate) trait ExecIo: Send + Sync {
    async fn write(&self, bytes: &[u8]) -> Result<(), String>;
    async fn close_stdin(&self);
    /// The exit code (128 + n for a signal).
    async fn wait(&self) -> anyhow::Result<i64>;
    async fn kill(&self, signal: u32) -> anyhow::Result<()>;
    async fn resize(&self, cols: u16, rows: u16) -> anyhow::Result<()>;
}

/// What a backend's `exec` returns once the process has started.
pub(crate) struct ExecStarted {
    pub pid: i64,
    pub io: Box<dyn ExecIo>,
    pub stdout: mpsc::Receiver<Bytes>,
    pub stderr: mpsc::Receiver<Bytes>,
}

pub struct ExecProcess {
    pub id: u64,
    /// The cell whose container runs the process, the only one whose events
    /// may use it (`js::container`).
    pub owner: String,
    pub pid: i64,
    pub pty: bool,
    io: Box<dyn ExecIo>,
    stdout: tokio::sync::Mutex<mpsc::Receiver<Bytes>>,
    stderr: tokio::sync::Mutex<mpsc::Receiver<Bytes>>,
    exit_code: tokio::sync::Mutex<Option<i64>>,
}

fn processes() -> &'static Mutex<HashMap<u64, Arc<ExecProcess>>> {
    static PROCESSES: OnceLock<Mutex<HashMap<u64, Arc<ExecProcess>>>> = OnceLock::new();
    PROCESSES.get_or_init(Default::default)
}

/// A fresh process id: random, so no script finds another's process by
/// counting; nonzero and below 2^53, exact as the JavaScript number it
/// crosses as.
fn next_exec_id() -> u64 {
    loop {
        let mut bytes = [0_u8; 8];
        getrandom::fill(&mut bytes).expect("the OS random source is available");
        let id = u64::from_le_bytes(bytes) & ((1 << 53) - 1);
        if id != 0 && !processes().lock().unwrap().contains_key(&id) {
            return id;
        }
    }
}

pub fn process(id: u64) -> Option<Arc<ExecProcess>> {
    processes().lock().unwrap().get(&id).cloned()
}

pub fn drop_process(id: u64) {
    processes().lock().unwrap().remove(&id);
}

impl ExecProcess {
    /// One chunk of stdout (`1`) or stderr (`2`); empty at end of stream.
    pub async fn read(&self, which: u8) -> Bytes {
        let mut receiver = match which {
            1 => self.stdout.lock().await,
            _ => self.stderr.lock().await,
        };
        receiver.recv().await.unwrap_or_default()
    }

    pub async fn write(&self, bytes: &[u8]) -> Result<(), String> {
        self.io.write(bytes).await
    }

    pub async fn close_stdin(&self) {
        self.io.close_stdin().await;
    }

    pub async fn wait(&self) -> anyhow::Result<i64> {
        let mut exit = self.exit_code.lock().await;
        if let Some(code) = *exit {
            return Ok(code);
        }
        let code = self.io.wait().await?;
        *exit = Some(code);
        Ok(code)
    }

    pub async fn kill(&self, signal: u32) -> anyhow::Result<()> {
        self.io.kill(signal).await
    }

    pub async fn resize(&self, cols: u16, rows: u16) -> anyhow::Result<()> {
        if !self.pty {
            return Err(anyhow!("resize() requires a process started with pty"));
        }
        self.io.resize(cols, rows).await
    }
}

/// A container name from a node and a cell scope: the scope's characters
/// are not all legal, so the name is a hash and the scope rides in a label
/// (Docker) or in celld's map (krun). The node is part of it because two
/// nodes can share one engine in a development or test setup, and a name
/// from the scope alone let one node adopt, or reap, the other's container
/// for the same object; its own tag up front lets a node reap its own by
/// prefix.
pub(crate) fn container_name(node: &str, scope: &str) -> String {
    use sha2::Digest;
    let digest = sha2::Sha256::digest(format!("{node}\n{scope}").as_bytes());
    format!("{}{:x}", node_prefix(node), digest)[..30].to_string()
}

/// The start of every container name of `node`.
pub(crate) fn node_prefix(node: &str) -> String {
    use sha2::Digest;
    let digest = sha2::Sha256::digest(node.as_bytes());
    format!("celld-{}-", &format!("{digest:x}")[..6])
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    /// A point the fake engine holds a step at, when told to, until the
    /// test opens it: what forces an interleaving instead of racing for it.
    struct Gate {
        hold: AtomicBool,
        entered: tokio::sync::Notify,
        open: watch::Sender<bool>,
    }

    impl Default for Gate {
        fn default() -> Gate {
            Gate { hold: AtomicBool::new(false), entered: tokio::sync::Notify::new(), open: watch::channel(false).0 }
        }
    }

    impl Gate {
        fn hold(&self) {
            self.hold.store(true, Ordering::SeqCst);
        }

        async fn pass(&self) {
            if !self.hold.load(Ordering::SeqCst) {
                return;
            }
            self.entered.notify_one();
            let mut open = self.open.subscribe();
            while !*open.borrow_and_update() {
                open.changed().await.unwrap();
            }
        }

        /// Until the held step is reached.
        async fn reached(&self) {
            self.entered.notified().await;
        }

        fn open(&self) {
            self.open.send_replace(true);
        }
    }

    /// fork: the engine's side of its containers' waits. `cut` breaks every
    /// wait held then, as an engine's restart (or a placer's, in front of
    /// engines) cuts its connection; `end` ends them all with an exit. While
    /// `down`, the engine answers no `running`; while `failing`, each wait
    /// fails at once.
    struct Waits {
        asked: AtomicU64,
        cuts: watch::Sender<u64>,
        exit: watch::Sender<Option<RunExit>>,
        down: AtomicBool,
        failing: AtomicBool,
        /// Each `running` ask is taken and held until this is false again.
        stalled: watch::Sender<bool>,
        looked: AtomicU64,
    }

    impl Default for Waits {
        fn default() -> Waits {
            Waits {
                asked: AtomicU64::new(0),
                cuts: watch::channel(0).0,
                exit: watch::channel(None).0,
                down: AtomicBool::new(false),
                failing: AtomicBool::new(false),
                stalled: watch::channel(false).0,
                looked: AtomicU64::new(0),
            }
        }
    }

    impl Waits {
        async fn wait(&self) -> anyhow::Result<RunExit> {
            let (mut cuts, mut exit) = (self.cuts.subscribe(), self.exit.subscribe());
            cuts.borrow_and_update();
            self.asked.fetch_add(1, Ordering::SeqCst);
            if self.failing.load(Ordering::SeqCst) {
                return Err(anyhow!("wait container failed with [500] the container's supervisor is gone"));
            }
            loop {
                if let Some(exit) = *exit.borrow_and_update() {
                    return Ok(exit);
                }
                crate::asyncrt::select! {
                    _ = cuts.changed() => return Err(anyhow!("connection closed before message completed")),
                    _ = exit.changed() => {}
                }
            }
        }

        fn cut(&self) {
            self.cuts.send_modify(|n| *n += 1);
        }

        fn end(&self, exit: RunExit) {
            self.exit.send_replace(Some(exit));
        }

        /// Until `n` waits have been asked, a few seconds at most.
        async fn asked(&self, n: u64) {
            for _ in 0..5000 {
                if self.asked.load(Ordering::SeqCst) >= n {
                    return;
                }
                asyncrt::sleep(Duration::from_millis(1)).await;
            }
            panic!("{n} waits were never asked");
        }
    }

    /// The fake engine: a start's image preparation (`has_image`) and its
    /// launch (`create_and_start`) can be held; a target can be refused,
    /// at launch and at install alike; an install can be slow; and each
    /// exec records the rules the engine held as it ran.
    #[derive(Default)]
    struct Fake {
        image: Gate,
        launch: Gate,
        install: Gate,
        refused: Mutex<Option<String>>,
        install_ms: AtomicU64,
        launched: Mutex<Vec<InterceptRule>>,
        installed: Mutex<Vec<InterceptRule>>,
        seen_by_exec: Mutex<Vec<Vec<String>>>,
        /// fork: the containers the engine runs, by name (what a previous
        /// process left; what a start makes), and what it was told to remove
        /// and to start, in order. A removal can be held.
        alive: Mutex<BTreeSet<String>>,
        removed: Mutex<Vec<String>>,
        started: Mutex<Vec<String>>,
        removal: Gate,
        /// Whether a removal leaves the container running (an engine that
        /// failed it, its error dropped, as krun's `remove` does).
        removal_fails: AtomicBool,
        /// Whether a removal only stops the container, which stays listed
        /// (Docker's kill, its delete then failed, the error dropped).
        removal_stops_only: AtomicBool,
        stopped: Mutex<BTreeSet<String>>,
        /// Whether `reap` was asked.
        reaped: AtomicBool,
        /// fork: its containers' waits.
        waits: Waits,
    }

    impl Fake {
        fn refuses(&self, rules: &[InterceptRule]) -> Option<String> {
            let refused = self.refused.lock().unwrap().clone()?;
            rules.iter().any(|r| r.target == refused).then(|| format!("not a host: {refused}"))
        }
    }

    struct NoIo;

    #[async_trait::async_trait]
    impl ExecIo for NoIo {
        async fn write(&self, _: &[u8]) -> Result<(), String> {
            Ok(())
        }
        async fn close_stdin(&self) {}
        async fn wait(&self) -> anyhow::Result<i64> {
            Ok(0)
        }
        async fn kill(&self, _: u32) -> anyhow::Result<()> {
            Ok(())
        }
        async fn resize(&self, _: u16, _: u16) -> anyhow::Result<()> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl Backend for Fake {
        fn kind(&self) -> &'static str {
            "fake"
        }
        async fn reap(&self, _: &str) -> anyhow::Result<()> {
            self.reaped.store(true, Ordering::SeqCst);
            Ok(())
        }
        async fn containers(&self, _: &str) -> anyhow::Result<Vec<String>> {
            let alive = self.alive.lock().unwrap().clone();
            Ok(alive.union(&self.stopped.lock().unwrap()).cloned().collect())
        }
        async fn prepare(&self) -> anyhow::Result<()> {
            Ok(())
        }
        async fn has_image(&self, _: &str) -> anyhow::Result<bool> {
            self.image.pass().await;
            Ok(true)
        }
        async fn load_image(&self, _: &str, _: Bytes) -> anyhow::Result<()> {
            Ok(())
        }
        async fn running(&self, name: &str) -> anyhow::Result<Option<Address>> {
            self.waits.looked.fetch_add(1, Ordering::SeqCst);
            let mut stalled = self.waits.stalled.subscribe();
            while *stalled.borrow_and_update() {
                let _ = stalled.changed().await;
            }
            if self.waits.down.load(Ordering::SeqCst) {
                return Err(anyhow!("connect to the engine's socket: connection refused"));
            }
            Ok(self.alive.lock().unwrap().contains(name).then_some(Address::None))
        }
        async fn create_and_start(&self, name: &str, launch: Launch) -> anyhow::Result<Address> {
            self.started.lock().unwrap().push(name.to_string());
            *self.launched.lock().unwrap() = launch.intercepts.clone();
            self.launch.pass().await;
            if let Some(refused) = self.refuses(&launch.intercepts) {
                return Err(anyhow!("start container failed with [400] {refused}"));
            }
            *self.installed.lock().unwrap() = launch.intercepts;
            Ok(Address::None)
        }
        async fn wait(&self, _: &str) -> anyhow::Result<RunExit> {
            self.waits.wait().await
        }
        async fn signal(&self, _: &str, _: u32) -> anyhow::Result<()> {
            Ok(())
        }
        async fn remove(&self, name: &str) {
            self.removal.pass().await;
            if self.removal_fails.load(Ordering::SeqCst) {
                return;
            }
            if self.removal_stops_only.load(Ordering::SeqCst) {
                if self.alive.lock().unwrap().remove(name) {
                    self.stopped.lock().unwrap().insert(name.to_string());
                }
                return;
            }
            self.removed.lock().unwrap().push(name.to_string());
            self.alive.lock().unwrap().remove(name);
            self.stopped.lock().unwrap().remove(name);
        }
        async fn exec(&self, _: &str, _: &ExecParams) -> anyhow::Result<ExecStarted> {
            let seen = self.installed.lock().unwrap().iter().map(|r| r.target.clone()).collect();
            self.seen_by_exec.lock().unwrap().push(seen);
            Ok(ExecStarted { pid: 1, io: Box::new(NoIo), stdout: mpsc::channel(1).1, stderr: mpsc::channel(1).1 })
        }
        async fn snapshot(&self, _: &str, _: Option<String>) -> anyhow::Result<Value> {
            Ok(Value::Null)
        }
        async fn set_intercepts(&self, _: &str, intercepts: &[InterceptRule]) -> anyhow::Result<()> {
            self.install.pass().await;
            asyncrt::sleep(Duration::from_millis(self.install_ms.load(Ordering::SeqCst))).await;
            if let Some(refused) = self.refuses(intercepts) {
                return Err(anyhow!("intercepts failed with [400] {refused}"));
            }
            *self.installed.lock().unwrap() = intercepts.to_vec();
            Ok(())
        }
        fn restores_snapshots(&self) -> bool {
            false
        }
        fn intercepts(&self) -> bool {
            true
        }
    }

    /// The runtime the engine's tasks run on in these tests (asyncrt takes
    /// one process handle, once).
    pub(crate) fn rt() -> &'static tokio::runtime::Runtime {
        static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
        RUNTIME.get_or_init(|| {
            let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
            asyncrt::set_host_handle(runtime.handle().clone());
            runtime
        })
    }

    /// A cell of class `Box`, whose one image is `img`.
    fn a_box() -> Arc<CellContainer> {
        Arc::new(CellContainer {
            scope: "Box:1".into(),
            name: container_name("node-a", "Box:1"),
            spec: Arc::new(serde_json::from_value(json!({ "class_name": "Box", "images": { "base": "img" } })).unwrap()),
            state: Mutex::new(CellState::default()),
            processes: Mutex::new(Vec::new()),
            exit: watch::channel(None).0,
            outcomes: Mutex::new(BTreeMap::new()),
            up: watch::channel(0).0,
            intercepts_sent: tokio::sync::Mutex::new(()),
        })
    }

    async fn an_engine(fake: &Arc<Fake>) -> Arc<ContainerEngine> {
        Arc::new(ContainerEngine::connect(fake.clone(), "node-a".into(), None, false).await.unwrap())
    }

    /// fork: an engine of a node that keeps its containers (`keep_containers`),
    /// connecting to `fake` as it holds what a previous process left.
    async fn a_keeping_engine(fake: &Arc<Fake>) -> Arc<ContainerEngine> {
        Arc::new(ContainerEngine::connect(fake.clone(), "node-a".into(), None, true).await.unwrap())
    }

    fn box_spec() -> Arc<ContainerSpec> {
        Arc::new(serde_json::from_value(json!({ "class_name": "Box", "images": { "base": "img" } })).unwrap())
    }

    fn start_img() -> StartParams {
        StartParams {
            image: Some("img".into()),
            snapshot: None,
            instance: None,
            entrypoint: None,
            env: Vec::new(),
            enable_internet: false,
            labels: Vec::new(),
        }
    }

    fn http(target: &str) -> InterceptRule {
        InterceptRule { scheme: "http", target: target.into() }
    }

    fn a_route() -> ServiceRoute {
        ServiceRoute { generation: 1, script: "worker".into(), entrypoint: None, props: Vec::new() }
    }

    /// Until `cell` has recorded `n` intercepts, a few seconds at most.
    async fn recorded(cell: &CellContainer, n: usize) {
        for _ in 0..5000 {
            if cell.state.lock().unwrap().intercepts.len() >= n {
                return;
            }
            asyncrt::sleep(Duration::from_millis(1)).await;
        }
        panic!("{n} intercepts were never recorded");
    }

    // Goal (review round 2, finding 1): a rule set while the start prepares
    // its image goes out in the start's launch; when the engine refuses that
    // launch, the registration waiting on the start answers with the start's
    // error, never Ok. Forced: the start is held in its image preparation
    // until the rule is recorded, so the rule can reach the engine only in
    // the launch (checked: it was in the launch's list).
    #[test]
    fn a_rule_refused_in_its_launch_fails_its_registration() {
        rt().block_on(a_rule_refused_in_its_launch());
    }

    // Goal: the other path. A rule set once the launch has read its list
    // goes out in the start's install after it; the engine refusing that
    // install is the registration's error. Forced: the start is held in
    // its launch (its list already read) until the rule is recorded
    // (checked: the launch went out without it). And a rule set while no
    // container runs answers Ok: no start is asked to install it.
    #[test]
    fn a_rule_refused_in_the_install_after_its_launch_fails_its_registration() {
        rt().block_on(a_rule_refused_in_the_install());
    }

    async fn a_rule_refused_in_the_install() {
        let fake = Arc::new(Fake::default());
        *fake.refused.lock().unwrap() = Some("refused.example".into());
        let engine = an_engine(&fake).await;
        let cell = a_box();
        engine.intercept(&cell, http("first.example"), a_route()).await.expect("not running: recorded for the next start");
        fake.launch.hold();
        let run = cell.begin_run();
        let starting = {
            let (engine, cell) = (engine.clone(), cell.clone());
            asyncrt::spawn(async move { engine.start(&cell, run, start_img()).await })
        };
        fake.launch.reached().await;
        let registering = {
            let (engine, cell) = (engine.clone(), cell.clone());
            asyncrt::spawn(async move { engine.intercept(&cell, http("refused.example"), a_route()).await })
        };
        recorded(&cell, 2).await;
        fake.launch.open();
        starting.await.unwrap().expect("the launch itself is taken");
        let registered = registering.await.unwrap();
        assert_eq!(fake.launched.lock().unwrap().clone(), vec![http("first.example")], "the rule was not in the launch");
        let error = format!("{:#}", registered.expect_err("the install's refusal answers the registration"));
        assert!(error.contains("refused.example"), "{error}");
    }

    // Goal (review round 2, item 4: intercept_then_exec_while_starting made
    // deterministic): an exec asked while a start installs the intercepts
    // set during it (its container already started) runs only once they
    // are installed. Forced: the start is held in its launch (its list
    // read) until the rule is recorded, then held in that install while the
    // exec is asked; the fake engine records what the exec found installed.
    #[test]
    fn an_exec_during_a_start_waits_for_its_intercepts() {
        rt().block_on(an_exec_during_a_start());
    }

    async fn an_exec_during_a_start() {
        let fake = Arc::new(Fake::default());
        fake.launch.hold();
        fake.install.hold();
        let engine = an_engine(&fake).await;
        let cell = a_box();
        let run = cell.begin_run();
        let starting = {
            let (engine, cell) = (engine.clone(), cell.clone());
            asyncrt::spawn(async move { engine.start(&cell, run, start_img()).await })
        };
        fake.launch.reached().await;
        let registering = {
            let (engine, cell) = (engine.clone(), cell.clone());
            asyncrt::spawn(async move { engine.intercept(&cell, http("race.example"), a_route()).await })
        };
        recorded(&cell, 1).await;
        fake.launch.open();
        fake.install.reached().await;
        assert!(cell.state.lock().unwrap().info.started, "the container started; its intercepts are being installed");
        let execing = {
            let (engine, cell) = (engine.clone(), cell.clone());
            let params = ExecParams {
                cmd: vec!["wget".into(), "http://race.example/x".into()],
                env: Vec::new(),
                cwd: None,
                user: None,
                stdin: false,
                stdout: OutputMode::Pipe,
                stderr: OutputMode::Pipe,
                pty: None,
            };
            asyncrt::spawn(async move { engine.exec(&cell, params).await.map(|_| ()) })
        };
        asyncrt::sleep(Duration::from_millis(20)).await;
        assert!(fake.seen_by_exec.lock().unwrap().is_empty(), "the exec waits while the install is held");
        fake.install.open();
        starting.await.unwrap().unwrap();
        execing.await.unwrap().unwrap();
        registering.await.unwrap().unwrap();
        assert_eq!(fake.seen_by_exec.lock().unwrap().clone(), vec![vec!["race.example".to_string()]], "the exec ran with the rule installed");
    }

    async fn a_rule_refused_in_its_launch() {
        let fake = Arc::new(Fake::default());
        *fake.refused.lock().unwrap() = Some("refused.example".into());
        fake.image.hold();
        let engine = an_engine(&fake).await;
        let cell = a_box();
        let run = cell.begin_run();
        let starting = {
            let (engine, cell) = (engine.clone(), cell.clone());
            asyncrt::spawn(async move { engine.start(&cell, run, start_img()).await })
        };
        fake.image.reached().await;
        let registering = {
            let (engine, cell) = (engine.clone(), cell.clone());
            asyncrt::spawn(async move { engine.intercept(&cell, http("refused.example"), a_route()).await })
        };
        recorded(&cell, 1).await;
        fake.image.open();
        let started = starting.await.unwrap();
        let registered = registering.await.unwrap();
        assert_eq!(fake.launched.lock().unwrap().clone(), vec![http("refused.example")], "the rule went out in the launch");
        assert!(started.is_err(), "the engine refused the launch");
        let error = format!("{:#}", registered.expect_err("the registration answers with the start's error"));
        assert!(error.contains("refused.example"), "{error}");
    }

    fn a_cell() -> CellContainer {
        CellContainer {
            scope: "Box:1".into(),
            name: container_name("node-a", "Box:1"),
            spec: Arc::new(serde_json::from_value(json!({ "class_name": "Box" })).unwrap()),
            state: Mutex::new(CellState::default()),
            processes: Mutex::new(Vec::new()),
            exit: watch::channel(None).0,
            outcomes: Mutex::new(BTreeMap::new()),
            up: watch::channel(0).0,
            intercepts_sent: tokio::sync::Mutex::new(()),
        }
    }

    fn exit(code: i64) -> Result<RunExit, String> {
        Ok(RunExit { code, destroyed: false })
    }

    /// A started run of `fake`'s, its container running and its wait held.
    async fn a_held_run(fake: &Arc<Fake>) -> (Arc<ContainerEngine>, Arc<CellContainer>, u64) {
        let engine = an_engine(fake).await;
        let cell = a_box();
        let run = cell.begin_run();
        engine.start(&cell, run, start_img()).await.unwrap();
        fake.alive.lock().unwrap().insert(cell.name.clone());
        fake.waits.asked(1).await;
        (engine, cell, run)
    }

    /// Until `run` of `cell` has ended, a few seconds at most.
    async fn ended_within(cell: &CellContainer, run: u64) -> Result<RunExit, String> {
        for _ in 0..500 {
            if let Some(outcome) = cell.ended(run) {
                return outcome;
            }
            asyncrt::sleep(Duration::from_millis(10)).await;
        }
        panic!("run {run} never ended");
    }

    // fork (FIN-1242) Goal: a run whose held wait breaks (its engine, or a
    // placer in front of engines, restarted while the container ran on) is
    // not ended: its engine is asked until it answers, the wait is held
    // again, and the run ends only with the exit its engine tells. Before,
    // the cut read as the run's end, and its object's next start was
    // refused (409, already running). Valid: cut while the engine doesn't
    // answer for two asks, then does. Replay: cut again, held again.
    #[test]
    fn a_cut_wait_takes_its_running_container_back() {
        rt().block_on(async {
            let fake = Arc::new(Fake::default());
            let (engine, cell, run) = a_held_run(&fake).await;
            fake.waits.down.store(true, Ordering::SeqCst);
            fake.waits.cut();
            asyncrt::sleep(Duration::from_millis(2500)).await;
            assert_eq!(cell.ended(run), None, "a cut wait is not the run's end");
            assert!(cell.running(), "it runs on while its engine doesn't answer");
            fake.waits.down.store(false, Ordering::SeqCst);
            fake.waits.asked(2).await;
            fake.waits.cut();
            fake.waits.asked(3).await;
            assert_eq!(cell.ended(run), None, "replay: cut again, held again");
            assert!(cell.running());
            assert!(fake.started.lock().unwrap().len() == 1, "never started again");
            fake.waits.end(RunExit { code: 0, destroyed: false });
            assert_eq!(engine.monitor(&cell, run).await, exit(0), "the exit its engine tells");
            assert!(!cell.running());
        });
    }

    // fork (FIN-1242) Goal: invalid: a cut wait whose container is gone (an
    // engine that restarted lost it) ends its run with the wait's error,
    // as before; one its object destroyed meanwhile ends destroyed.
    #[test]
    fn a_cut_wait_of_a_container_gone_ends_its_run() {
        rt().block_on(async {
            let fake = Arc::new(Fake::default());
            let (_engine, cell, run) = a_held_run(&fake).await;
            fake.alive.lock().unwrap().remove(&cell.name);
            fake.waits.cut();
            let outcome = ended_within(&cell, run).await;
            assert!(outcome.as_ref().is_err_and(|e| e.contains("connection closed")), "{outcome:?}");
            assert_eq!(fake.waits.asked.load(Ordering::SeqCst), 1, "never held again");
            assert!(!cell.running());

            let fake = Arc::new(Fake::default());
            let (engine, cell, run) = a_held_run(&fake).await;
            fake.waits.down.store(true, Ordering::SeqCst);
            fake.waits.cut();
            engine.destroy(&cell).await.unwrap();
            assert_eq!(ended_within(&cell, run).await, Ok(RunExit { code: 137, destroyed: true }));

            // destroyed while its engine is asked, and the engine then says
            // its name runs (a new start's): ended destroyed, never waiting
            // on that later run
            let fake = Arc::new(Fake::default());
            let (engine, cell, run) = a_held_run(&fake).await;
            fake.waits.stalled.send_replace(true);
            fake.waits.cut();
            for _ in 0..500 {
                if fake.waits.looked.load(Ordering::SeqCst) > 0 {
                    break;
                }
                asyncrt::sleep(Duration::from_millis(10)).await;
            }
            assert!(fake.waits.looked.load(Ordering::SeqCst) > 0, "its engine asked");
            engine.destroy(&cell).await.unwrap();
            fake.alive.lock().unwrap().insert(cell.name.clone());
            fake.waits.stalled.send_replace(false);
            assert_eq!(ended_within(&cell, run).await, Ok(RunExit { code: 137, destroyed: true }));
            assert_eq!(fake.waits.asked.load(Ordering::SeqCst), 1, "never held on the later run");
        });
    }

    // fork (FIN-1242) Goal: the take-back is bounded. An engine that never
    // answers, one that takes each ask and never answers it, and one whose
    // every wait fails at once though it says the container runs, end the
    // run with the wait's error at `max`.
    #[test]
    fn a_wait_that_keeps_breaking_ends_its_run_at_its_bound() {
        rt().block_on(async {
            let bounds = Reattach { every: Duration::from_millis(10), max: Duration::from_secs(1), ask: Duration::from_millis(50) };
            let fake = Arc::new(Fake::default());
            let cell = a_box();
            let run = cell.begin_run();
            fake.alive.lock().unwrap().insert(cell.name.clone());
            fake.waits.down.store(true, Ordering::SeqCst);
            fake.waits.failing.store(true, Ordering::SeqCst);
            let t0 = asyncrt::mono_ms();
            let outcome = held_wait(&*fake, &cell, run, bounds).await;
            assert!(outcome.as_ref().is_err_and(|e| e.contains("its waits broke for 1 s")), "{outcome:?}");
            assert!(asyncrt::mono_ms() - t0 >= 1000);
            fake.waits.down.store(false, Ordering::SeqCst);
            fake.waits.stalled.send_replace(true);
            let t0 = asyncrt::mono_ms();
            let outcome = asyncrt::timeout(Duration::from_secs(5), held_wait(&*fake, &cell, run, bounds)).await.expect("ended, never held by an ask unanswered");
            assert!(outcome.as_ref().is_err_and(|e| e.contains("its waits broke for 1 s")), "{outcome:?}");
            assert!((1000..3000).contains(&(asyncrt::mono_ms() - t0)), "at its bound, though no ask was answered");
            fake.waits.stalled.send_replace(false);
            let asked = fake.waits.asked.load(Ordering::SeqCst);
            let outcome = held_wait(&*fake, &cell, run, bounds).await;
            assert!(outcome.as_ref().is_err_and(|e| e.contains("supervisor is gone")), "{outcome:?}");
            let held = fake.waits.asked.load(Ordering::SeqCst) - asked;
            assert!((20..=101).contains(&held), "held again each `every`, to the bound: {held}");
        });
    }

    // Goal (review of the stack, finding 2): a monitor() of a run keeps that
    // run's outcome through a later start, and never takes the later run's;
    // an outcome no watcher holds goes at the next start; one read goes.
    // Replay: read twice, the same outcome.
    #[test]
    fn a_run_keeps_its_own_outcome_for_its_watchers() {
        let cell = a_cell();
        let first = cell.begin_run();
        assert_eq!(cell.watch(), first);
        cell.record(first, exit(137));
        let second = cell.begin_run();
        assert_eq!(cell.ended(first), Some(exit(137)), "a later start keeps it");
        assert_eq!(cell.ended(first), Some(exit(137)), "read again, the same");
        assert_eq!(cell.ended(second), None, "the new run has not ended");
        cell.record(second, exit(0));
        assert_eq!(cell.ended(first), Some(exit(137)), "never the later run's");
        cell.unwatch(first);
        assert_eq!(cell.ended(first), None, "read by its only watcher: gone");
        // the second's outcome, watched by no one, goes at the next start
        assert_eq!(cell.ended(second), Some(exit(0)));
        let third = cell.begin_run();
        assert_eq!(cell.ended(second), None);
        // two watchers of one run: kept until both read it
        assert_eq!((cell.watch(), cell.watch()), (third, third));
        cell.record(third, Err("the engine went away".into()));
        cell.unwatch(third);
        assert!(cell.ended(third).is_some());
        cell.unwatch(third);
        assert!(cell.ended(third).is_none());
    }

    // Goal (review round 2, finding 2): an outcome a live watcher still
    // waits for is never pruned, however many there are: 70 runs, each
    // watched and ended, all still readable after the next start.
    #[test]
    fn live_watched_outcomes_survive_past_64() {
        let cell = a_cell();
        let runs: Vec<u64> = (0..70)
            .map(|_| {
                let run = cell.begin_run();
                assert_eq!(cell.watch(), run);
                cell.record(run, exit(3));
                run
            })
            .collect();
        cell.begin_run();
        for run in runs {
            assert_eq!(cell.ended(run), Some(exit(3)), "run {run}'s live watcher still reads it");
        }
    }

    // Goal (review round 2, finding 2): the outcomes only an earlier
    // instance's watchers waited for (gone with it) go once a new instance
    // makes its container; a run still running stays, and the new
    // instance's watchers keep theirs.
    #[test]
    fn abandoned_outcomes_go_when_a_new_instance_comes() {
        let cell = a_cell();
        let abandoned: Vec<u64> = (0..70)
            .map(|_| {
                let run = cell.begin_run();
                cell.watch();
                cell.record(run, exit(3));
                run
            })
            .collect();
        let running = cell.begin_run();
        cell.watch();
        cell.activate();
        for run in &abandoned {
            assert_eq!(cell.ended(*run), None, "run {run}: its watcher's instance went");
        }
        assert!(cell.outcomes.lock().unwrap().contains_key(&running), "a run still running stays");
        // the new instance watches it: its end is kept for it
        assert_eq!(cell.watch(), running);
        cell.record(running, exit(0));
        cell.begin_run();
        assert_eq!(cell.ended(running), Some(exit(0)));
        assert_eq!(cell.outcomes.lock().unwrap().len(), 1, "that run's alone: the new one is unwatched");
    }

    const QUICK: WakeTries = WakeTries {
        first: Duration::from_millis(1),
        max: Duration::from_millis(2),
        each: Duration::from_millis(50),
    };

    // Goal (review round 2, finding 3): a wake refused many times (50, past
    // the 30 tries the loop once gave up at), one of them never answering
    // (cut at its bound, then tried again), goes through once the object
    // takes it, while its watcher lives.
    #[test]
    fn a_wake_goes_through_after_many_refused_tries() {
        rt().block_on(async {
            let tries = AtomicU64::new(0);
            let wake = || {
                let n = tries.fetch_add(1, Ordering::SeqCst) + 1;
                async move {
                    if n == 3 {
                        return std::future::pending::<Wake>().await;
                    }
                    if n <= 50 {
                        Wake::Refused(format!("try {n}"))
                    } else {
                        Wake::Acknowledged
                    }
                }
            };
            assert_eq!(deliver_wake(|| true, wake, QUICK).await, (Delivered::Acknowledged, 51));
        });
    }

    // Goal: tries stop once no live watcher of the run is left (here after
    // 5), or at once when the object is gone; never acknowledged, either.
    #[test]
    fn a_wake_stops_once_no_live_watcher_is_left() {
        rt().block_on(async {
            let tries = AtomicU64::new(0);
            let awaited = || tries.load(Ordering::SeqCst) < 5;
            let wake = || {
                tries.fetch_add(1, Ordering::SeqCst);
                async { Wake::Refused("refused".into()) }
            };
            assert_eq!(deliver_wake(awaited, wake, QUICK).await, (Delivered::NoWatcherLeft, 5));
            assert_eq!(deliver_wake(|| true, || async { Wake::Gone }, QUICK).await, (Delivered::Gone, 1));
        });
    }

    #[test]
    fn names_carry_their_node() {
        let a = container_name("node-a", "Box:1");
        assert_eq!(a.len(), 30);
        assert!(a.starts_with(&node_prefix("node-a")));
        assert!(!a.starts_with(&node_prefix("node-b")));
        assert_ne!(a, container_name("node-a", "Box:2"));
    }

    #[test]
    fn intercept_entries_count_as_cloudflare_counts() {
        let rule = |target: &str| InterceptRule { scheme: "http", target: target.into() };
        assert_eq!(rule("api.example.com").entries(), 2);
        assert_eq!(rule("*.example.com").entries(), 2);
        assert_eq!(rule("*").entries(), 2);
        assert_eq!(rule("api.example.com:8443").entries(), 2);
        assert_eq!(rule("15.0.0.1:80").entries(), 1);
        assert_eq!(rule("203.0.113.0/24").entries(), 1);
    }

    #[test]
    fn engine_choice() {
        assert_eq!(EngineChoice::parse(None).unwrap(), EngineChoice::Docker);
        assert_eq!(EngineChoice::parse(Some("docker")).unwrap(), EngineChoice::Docker);
        assert_eq!(
            EngineChoice::parse(Some("krun:/var/lib/e/engine.sock")).unwrap(),
            EngineChoice::Krun("/var/lib/e/engine.sock".into())
        );
        assert_eq!(EngineChoice::parse(Some("none")).unwrap(), EngineChoice::None);
        assert!(EngineChoice::parse(Some("krun:relative.sock")).is_err());
        assert!(EngineChoice::parse(Some("podman")).is_err());
        assert!(EngineChoice::parse(Some("None")).is_err(), "the spelling is exact");
    }

    #[test]
    fn instances_to_the_engine() {
        assert_eq!(Instance::Named("dev".into()).to_json(), json!("lite"));
        assert_eq!(Instance::Named("standard".into()).to_json(), json!("standard-1"));
        assert_eq!(
            Instance::Custom { vcpu: 2.0, memory_mib: 6144, disk_mb: 8000 }.to_json(),
            json!({"vcpu": 2.0, "memoryMib": 6144, "diskMb": 8000})
        );
        assert_eq!(Instance::Named("basic".into()).resources(), Some((0.25, 1 << 30)));
    }

    // fork (FIN-1077) Goal: a node that keeps its containers leaves what its
    // last process ran for each object to adopt as it attaches, and reaps,
    // by name, only those no object claimed. Valid: the object's own is
    // adopted (running, never removed); invalid: one nobody claims is
    // reaped. Replay: a second reap finds nothing. Restart: a node that
    // starts clean reaps them all at connect, as before.
    #[test]
    fn a_keeping_node_adopts_what_its_last_process_left() {
        rt().block_on(async {
            let fake = Arc::new(Fake::default());
            let (mine, nobodys) = (container_name("node-a", "Box:1"), container_name("node-a", "Box:gone"));
            fake.alive.lock().unwrap().extend([mine.clone(), nobodys.clone()]);
            let engine = a_keeping_engine(&fake).await;
            assert!(!fake.reaped.load(Ordering::SeqCst), "nothing reaped at connect");
            assert_eq!(fake.alive.lock().unwrap().len(), 2, "both kept");
            let cell = engine.attach_with("Box:1", box_spec()).await.unwrap();
            assert!(cell.running(), "its object finds it running: adopted");
            assert_eq!(engine.reap_unclaimed(Duration::from_secs(5)).await, 1);
            assert_eq!(*fake.removed.lock().unwrap(), vec![nobodys.clone()], "the unclaimed one alone");
            assert!(fake.alive.lock().unwrap().contains(&mine), "the adopted one runs on");
            assert_eq!(engine.reap_unclaimed(Duration::from_secs(5)).await, 0, "replay: none left");
            // a node that starts clean, as celld dev does
            let clean = Arc::new(Fake::default());
            clean.alive.lock().unwrap().insert(mine.clone());
            let engine = an_engine(&clean).await;
            assert!(clean.reaped.load(Ordering::SeqCst), "reaped at connect");
            assert_eq!(engine.reap_unclaimed(Duration::from_secs(5)).await, 0, "and keeps nothing to reap later");
        });
    }

    // fork (FIN-1077) Goal: a leftover whose object is mid-start is never
    // destroyed under it. An object that attached (claimed) before the
    // reap, its start under way while the reap runs, keeps its container;
    // and the grace's reap, armed, reaps only what is still unclaimed.
    #[test]
    fn a_leftover_claimed_before_its_reap_is_never_reaped() {
        rt().block_on(async {
            let fake = Arc::new(Fake::default());
            let mine = container_name("node-a", "Box:1");
            fake.alive.lock().unwrap().insert(mine.clone());
            let engine = a_keeping_engine(&fake).await;
            let cell = engine.attach_with("Box:1", box_spec()).await.unwrap();
            // its object starts again (a new run) while the reap runs
            fake.launch.hold();
            let starting = {
                let (engine, cell) = (engine.clone(), cell.clone());
                asyncrt::spawn(async move {
                    let run = cell.begin_run();
                    engine.start(&cell, run, start_img()).await
                })
            };
            fake.launch.reached().await;
            assert_eq!(engine.reap_unclaimed(Duration::from_secs(5)).await, 0, "claimed: not reaped");
            fake.launch.open();
            starting.await.unwrap().expect("its start ends");
            assert!(fake.removed.lock().unwrap().is_empty(), "nothing removed under it");
            // armed with a short grace: nothing unclaimed, nothing reaped
            engine.arm_leftover_reap(Duration::from_millis(10), Duration::from_millis(10));
            asyncrt::sleep(Duration::from_millis(100)).await;
            assert!(fake.removed.lock().unwrap().is_empty());
        });
    }

    // fork (FIN-1077) Goal: an object that attaches while its own leftover is
    // being reaped (it went unclaimed through the grace) waits for that reap,
    // then finds nothing running, so it starts afresh, and no reap reaches
    // the container it then starts. Method: the removal held at the engine.
    #[test]
    fn an_object_attaching_during_its_leftovers_reap_starts_afresh() {
        rt().block_on(async {
            let fake = Arc::new(Fake::default());
            let mine = container_name("node-a", "Box:1");
            fake.alive.lock().unwrap().insert(mine.clone());
            let engine = a_keeping_engine(&fake).await;
            fake.removal.hold();
            let reaping = {
                let engine = engine.clone();
                asyncrt::spawn(async move { engine.reap_unclaimed(Duration::from_secs(5)).await })
            };
            fake.removal.reached().await;
            let attached = Arc::new(AtomicBool::new(false));
            let attaching = {
                let (engine, attached) = (engine.clone(), attached.clone());
                asyncrt::spawn(async move {
                    let cell = engine.attach_with("Box:1", box_spec()).await;
                    attached.store(true, Ordering::SeqCst);
                    cell
                })
            };
            asyncrt::sleep(Duration::from_millis(100)).await;
            assert!(!attached.load(Ordering::SeqCst), "its attach waits for the reap of its name");
            fake.removal.open();
            assert_eq!(reaping.await.unwrap(), 1);
            let cell = attaching.await.unwrap().unwrap();
            assert!(!cell.running(), "gone: nothing to adopt");
            let run = cell.begin_run();
            engine.start(&cell, run, start_img()).await.expect("a fresh start");
            assert!(cell.running());
            assert_eq!(*fake.removed.lock().unwrap(), vec![mine.clone()], "removed once, before its start");
            assert_eq!(*fake.started.lock().unwrap(), vec![mine.clone()], "then started afresh");
        });
    }

    // fork (FIN-1077) Goal: a leftover its object adopted never stands in for
    // a newer start: an object that wants a fresh run (an asleep computer
    // waking from its newest save: the platform's Computer object adopts
    // only a start its lifecycle says runs, and destroys whatever runs
    // before a new one) destroys it, and its start makes a new container,
    // whose run is not the adopted one's.
    #[test]
    fn an_adopted_leftover_gives_way_to_its_objects_new_start() {
        rt().block_on(async {
            let fake = Arc::new(Fake::default());
            let mine = container_name("node-a", "Box:1");
            fake.alive.lock().unwrap().insert(mine.clone());
            let engine = a_keeping_engine(&fake).await;
            let cell = engine.attach_with("Box:1", box_spec()).await.unwrap();
            assert!(cell.running(), "adopted");
            let adopted_run = cell.state.lock().unwrap().run;
            engine.destroy(&cell).await.unwrap();
            assert!(!cell.running(), "destroyed by its object");
            let run = cell.begin_run();
            engine.start(&cell, run, start_img()).await.expect("a new start");
            assert!(run > adopted_run && cell.running(), "a new run");
            assert_eq!(*fake.removed.lock().unwrap(), vec![mine.clone()]);
            assert_eq!(*fake.started.lock().unwrap(), vec![mine.clone()], "made anew, after the stale one went");
        });
    }

    // fork (FIN-1077) Goal: a node that keeps its containers never destroys
    // one as its cell stops on it, whatever the stop: its handoff as the
    // node stops (SIGINT and SIGTERM begin one), a rebase, a close, a
    // discard. One that starts clean destroys it but on an idle eviction
    // that keeps the cell here, as before.
    #[test]
    fn a_keeping_node_keeps_a_cells_container_whatever_its_stop() {
        use crate::engine_api::StopMode;
        let modes = || {
            vec![
                (StopMode::Evict { preserve_local: true, abandon: None }, Release::Keep),
                (StopMode::Evict { preserve_local: false, abandon: None }, Release::Destroy),
                (StopMode::Rebase, Release::Destroy),
                (StopMode::CloseInPlace, Release::Destroy),
                (StopMode::Discard, Release::Destroy),
            ]
        };
        for (mode, clean) in modes() {
            assert_eq!(crate::runtime::container_release(&mode, false), clean, "starting clean");
            assert_eq!(crate::runtime::container_release(&mode, true), Release::Keep, "keeping");
        }
    }

    // fork (FIN-1077) Goal: once its node's stop began, a node that keeps
    // its containers destroys none: a kept container whose object's
    // inactivity window ends during the stop's handoff is left for the next
    // process to adopt. Before the stop, and on a node that starts clean,
    // the window still ends it, as its object asked.
    #[test]
    fn a_keeping_node_destroys_nothing_once_its_stop_began() {
        rt().block_on(async {
            for (keep, stopping, kept) in [(true, true, true), (true, false, false), (false, true, false)] {
                let fake = Arc::new(Fake::default());
                let mine = container_name("node-a", "Box:1");
                fake.alive.lock().unwrap().insert(mine.clone());
                let engine = if keep { a_keeping_engine(&fake).await } else { an_engine(&fake).await };
                let cell = engine.attach_with("Box:1", box_spec()).await.unwrap();
                assert!(cell.running(), "adopted");
                cell.set_inactivity(Duration::from_millis(10));
                if stopping {
                    engine.stopping();
                }
                engine.release("Box:1", Release::Keep).await;
                // bounded: twenty of its windows
                asyncrt::sleep(Duration::from_millis(200)).await;
                assert_eq!(fake.alive.lock().unwrap().contains(&mine), kept, "keeping {keep}, its stop begun {stopping}");
            }
        });
    }

    // fork (FIN-1077) Goal: a leftover its engine only stopped (Docker's
    // kill, its delete then failed, the error dropped) is never said
    // destroyed: still listed, it stays marked, and the next pass deletes it.
    #[test]
    fn a_leftover_only_stopped_is_tried_again() {
        rt().block_on(async {
            let fake = Arc::new(Fake::default());
            let left = container_name("node-a", "Box:1");
            fake.alive.lock().unwrap().insert(left.clone());
            let engine = a_keeping_engine(&fake).await;
            fake.removal_stops_only.store(true, Ordering::SeqCst);
            assert_eq!(engine.reap_unclaimed(Duration::from_secs(5)).await, 0, "stopped, still listed");
            assert!(fake.stopped.lock().unwrap().contains(&left));
            assert!(engine.leftovers.lock().unwrap().reaping.contains(&left), "still marked");
            fake.removal_stops_only.store(false, Ordering::SeqCst);
            assert_eq!(engine.reap_unclaimed(Duration::from_secs(5)).await, 1, "deleted");
            assert!(engine.leftovers.lock().unwrap().reaping.is_empty());
        });
    }

    // fork (FIN-1077) Goal: the armed reap tries a leftover again, pass
    // after pass, while its engine fails the destroy, and stops once it is
    // seen gone.
    #[test]
    fn the_armed_reap_tries_again_until_its_leftover_is_gone() {
        rt().block_on(async {
            let fake = Arc::new(Fake::default());
            let left = container_name("node-a", "Box:1");
            fake.alive.lock().unwrap().insert(left.clone());
            let engine = a_keeping_engine(&fake).await;
            fake.removal_fails.store(true, Ordering::SeqCst);
            engine.arm_leftover_reap(Duration::from_millis(10), Duration::from_millis(10));
            // bounded: a few passes' time
            asyncrt::sleep(Duration::from_millis(100)).await;
            assert!(fake.alive.lock().unwrap().contains(&left), "its engine fails the destroy");
            fake.removal_fails.store(false, Ordering::SeqCst);
            // bounded: five seconds
            let deadline = asyncrt::mono_ms() + 5_000;
            while fake.alive.lock().unwrap().contains(&left) && asyncrt::mono_ms() < deadline {
                asyncrt::sleep(Duration::from_millis(10)).await;
            }
            assert!(!fake.alive.lock().unwrap().contains(&left), "tried again: gone");
            assert!(engine.leftovers.lock().unwrap().reaping.is_empty());
        });
    }

    // fork (FIN-1077) Goal: a leftover whose destroy is not seen to end (an
    // engine that failed it, the error dropped; or one that never answers)
    // is never said destroyed: it stays marked, its own object waits for
    // it, and the next pass tries it again until it is gone. Another
    // object, whose own leftover waits its turn in the same pass, adopts it
    // at once meanwhile: the reap marks one name at a time.
    #[test]
    fn a_leftover_not_seen_destroyed_is_tried_again() {
        rt().block_on(async {
            let fake = Arc::new(Fake::default());
            // the pass takes names in order: the first is the one held
            let mut scopes = [("Box:1", container_name("node-a", "Box:1")), ("Box:2", container_name("node-a", "Box:2"))];
            scopes.sort_by(|a, b| a.1.cmp(&b.1));
            let [(stuck_scope, stuck), (other_scope, other)] = scopes;
            fake.alive.lock().unwrap().insert(stuck.clone());
            let engine = a_keeping_engine(&fake).await;
            fake.removal_fails.store(true, Ordering::SeqCst);
            assert_eq!(engine.reap_unclaimed(Duration::from_secs(5)).await, 0, "not seen gone");
            assert!(fake.alive.lock().unwrap().contains(&stuck));
            assert!(engine.leftovers.lock().unwrap().reaping.contains(&stuck), "still marked, for the next pass");
            // the next pass: its destroy held at the engine, the other
            // leftover waiting its turn behind it
            fake.removal_fails.store(false, Ordering::SeqCst);
            fake.alive.lock().unwrap().insert(other.clone());
            engine.leftovers.lock().unwrap().unclaimed.insert(other.clone());
            fake.removal.hold();
            let pass = {
                let engine = engine.clone();
                asyncrt::spawn(async move { engine.reap_unclaimed(Duration::from_secs(5)).await })
            };
            fake.removal.reached().await;
            let theirs = engine.attach_with(other_scope, box_spec()).await.unwrap();
            assert!(theirs.running(), "the other object adopts its own at once");
            let attached = Arc::new(AtomicBool::new(false));
            let attaching = {
                let (engine, attached) = (engine.clone(), attached.clone());
                asyncrt::spawn(async move {
                    let cell = engine.attach_with(stuck_scope, box_spec()).await;
                    attached.store(true, Ordering::SeqCst);
                    cell
                })
            };
            asyncrt::sleep(Duration::from_millis(100)).await;
            assert!(!attached.load(Ordering::SeqCst), "its own object waits");
            fake.removal.open();
            assert_eq!(pass.await.unwrap(), 1, "the held one, seen gone; the claimed one skipped");
            let cell = attaching.await.unwrap().unwrap();
            assert!(!cell.running(), "gone, so its object starts afresh");
            assert!(fake.alive.lock().unwrap().contains(&other), "the adopted one never reaped");
            // an engine that never answers: the pass ends at its wait
            fake.alive.lock().unwrap().insert("celld-x-never".into());
            engine.leftovers.lock().unwrap().unclaimed.insert("celld-x-never".into());
            fake.removal.hold();
            fake.removal.open.send_replace(false);
            let t0 = asyncrt::mono_ms();
            assert_eq!(engine.reap_unclaimed(Duration::from_millis(100)).await, 0, "a destroy past its wait");
            assert!(asyncrt::mono_ms() - t0 < 3_000, "ended at its wait");
            assert!(engine.leftovers.lock().unwrap().reaping.contains("celld-x-never"));
        });
    }
}
