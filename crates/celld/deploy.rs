// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// Deployment is an operator control-plane path outside the Actor execution
// domain.
#![allow(clippy::disallowed_methods)]
// Deploy narrates progress; every line of it is for a person.

//! `celld deploy` — build a Wrangler project and write it to the fleet bucket.
//!
//! Bundling is esbuild's job; this module does config, identity, and durable
//! bucket publication. Nothing here shells out to wrangler or speaks a
//! Cloudflare-shaped API. Config keys are an allowlist: anything we do not
//! model is refused, never silently dropped.
use crate::bucket::Bucket;
use crate::container::ContainerSpec;
use crate::note;
use crate::protocol::{
    asset_blob_key, AssetConfig, AssetEntry, AssetIndex, AssetManifestRef, DeployPointer, Manifest,
    ModuleKind, ModuleRef, QueueConsumerAttachment, QueueConsumerConfig, QueueConsumerDeployment,
    Rollout, RunWorkerFirst, FEATURE_ASSETS_V1, FEATURE_CONTAINERS_V1, FEATURE_CRON_V1,
    FEATURE_D1_V1, FEATURE_KV_V1, FEATURE_PYTHON_WORKERS_V1, FEATURE_QUEUES_V1, FEATURE_R2_V1,
    FEATURE_DURABLE_OBJECT_SCRIPT_NAME_V1, FEATURE_SECRETS_STORE_V1, FEATURE_SERVICE_STAND_INS_V1,
    FEATURE_SQLITE_VEC_V1,
    FEATURE_WASM_V1, FEATURE_WORKFLOWS_V1, QUEUE_CONSUMER_ATTACHMENT_SCHEMA_VERSION,
};
use anyhow::{anyhow, bail, Context};
use flate2::write::GzEncoder;
use flate2::Compression;
use futures_util::{stream, StreamExt, TryStreamExt};
use serde_json::{json, Map, Value};
use sha2::Digest;
use sha2::Sha256;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

mod python;

/// Config keys we understand. Anything else is an error: refusing is
/// compat-safe, guessing produces confusing activation failures later.
const SUPPORTED_KEYS: &[&str] = &[
    "$schema",
    "name",
    "main",
    "compatibility_date",
    "compatibility_flags",
    "durable_objects",
    "migrations",
    "assets",
    "services",
    "triggers",
    "vars",
    "d1_databases",
    "kv_namespaces",
    "queues",
    "workflows",
    "r2_buckets",
    "worker_loaders",
    "containers",
    "no_bundle",
    "define",
    "rules",
    "secrets_store_secrets",
    "send_email",
    "images",
    "browser",
    "ai",
];

/// The most `secrets_store_secrets` one config binds: a Worker's, with room.
pub const SECRETS_STORE_SECRETS_MAX: usize = 128;
/// A store secret's name: the Secrets Store's own rule.
const SECRET_NAME_MAX_BYTES: usize = 255;
/// A store's id, as the config names it (Cloudflare's are 32 hex digits).
const STORE_ID_MAX_BYTES: usize = 128;
/// The most `send_email` bindings one config declares, and the addresses
/// each may list.
const SEND_EMAIL_BINDINGS_MAX: usize = 32;
const SEND_EMAIL_ADDRESSES_MAX: usize = 256;

/// The Durable Object class every D1 database runs as. It is supplied by the
/// runtime, not by the worker, so a config naming it in `durable_objects` or
/// `migrations` is refused: the harness registers this class in every isolate,
/// and a user binding onto it would silently reach a D1 database cell instead
/// of the user's class. A bare module export of this name is not refused —
/// the loader skips it rather than let it shadow the built-in.
pub const D1_CLASS: &str = "__D1Database";

/// The Durable Object class every workflow instance runs as. Like `D1_CLASS`,
/// it is supplied by the runtime and refused as a user class name.
pub const WORKFLOW_CLASS: &str = "__Workflow";

/// The Durable Object class every KV namespace runs as.
///
/// Fleet-wide, like `D1_CLASS` and unlike `workflow_class`: a namespace is a
/// resource several Workers bind, so two scripts naming one namespace mean to
/// reach one set of cells.
pub const KV_CLASS: &str = celld_logic::kv::RESERVED_CLASS;

/// The Durable Object class every Queue broker runs as.
pub const QUEUE_CLASS: &str = celld_logic::queue::RESERVED_CLASS;

/// Every runtime-supplied Durable Object class.
pub const RESERVED_CLASSES: &[&str] = &[D1_CLASS, WORKFLOW_CLASS, KV_CLASS, QUEUE_CLASS];

/// The Durable Object class a script's workflow instances run as.
///
/// Script-scoped, because a workflow instance already is. Its namespace key is
/// `cells:v1:<len>:<script>:__Workflow`, so two co-hosted scripts address
/// different cells — but both used to register the *same* class name, and a
/// deployment's class registry is one flat map, so the second script collided
/// with the first and the node refused to start at all. The name now says what
/// the namespace key always said.
///
/// D1 deliberately does not get this treatment. Its namespace is fleet-wide so
/// that several Workers can bind one database and a Worker rename cannot rename
/// it, which means a D1 cell genuinely is shared and one entry is correct.
///
/// `.` is the separator for three reasons, and all three are constraints
/// rather than taste. A JavaScript class name cannot contain one, so no user
/// export can collide. It is not `:`, which is what the cell-scope parser
/// splits a class from an id on. And it is inside
/// `celld_logic::cell::valid_cell_scope`'s charset, which is a security fence
/// on a name that becomes a path component and an object-store key — `@` is
/// not, and a scope carrying one is refused before it reaches storage. Cron
/// picked `.` for the first of those reasons already.
pub fn workflow_class(script_name: &str) -> String {
    format!("{WORKFLOW_CLASS}.{script_name}")
}

/// Whether a reserved class names cells that several scripts share on purpose.
///
/// Only D1. Its namespace key is fleet-wide precisely so that a database
/// outlives the name of any one Worker that binds it, so two scripts declaring
/// `d1_databases` mean to reach the same cells, and one registry entry serving
/// both is correct rather than merely tolerated. A workflow class carries its
/// script, so it is never shared and a collision there is a real one.
pub fn is_shared_reserved_class(class: &str) -> bool {
    class == D1_CLASS || class == KV_CLASS || class == QUEUE_CLASS
}

/// Whether a class name is a script-scoped workflow class.
///
/// One reading of the shape, because three call sites wanted it and three
/// copies of `strip_prefix(WORKFLOW_CLASS)` is how the separator comes to mean
/// two things.
pub fn is_workflow_class(class: &str) -> bool {
    class
        .strip_prefix(WORKFLOW_CLASS)
        .is_some_and(|rest| rest.starts_with('.'))
}

pub fn is_reserved_class(class: &str) -> bool {
    RESERVED_CLASSES.contains(&class) || is_workflow_class(class)
}

/// The reserved class a cell scope names, or `None` for an ordinary Durable
/// Object.
///
/// A scope is `<class>:<instance>` and the instance may itself contain a `:`,
/// so the class is everything before the first one — the same split
/// `Runtime::start_cell` makes when it resolves a cell to its Worker config.
pub fn reserved_class_of(scope: &str) -> Option<&str> {
    let (class, _) = scope.split_once(':')?;
    is_reserved_class(class).then_some(class)
}

/// Whether a cell scope names any runtime-supplied class.
///
/// This is what the unauthenticated `/do/` route refuses, and it is deliberately
/// one question rather than one question per class. `/do/` used to ask
/// one predicate per class, so every reserved class added a
/// third, a fourth, and a place to forget one — and a forgotten refusal is not
/// a missing feature, it is an unauthenticated route onto a cell whose whole
/// surface is an operator protocol. Adding a class to `RESERVED_CLASSES` now
/// closes that door with no new code.
pub fn is_reserved_scope(scope: &str) -> bool {
    reserved_class_of(scope).is_some()
}

/// What to tell an operator who reached a reserved class on the wrong route.
///
/// A hint, never a gate. The refusal is `is_reserved_scope`, which cannot be
/// forgotten; this only decides how helpful the message is, so a class with no
/// entry here is still refused and simply gets the general answer.
pub fn operator_hint(class: &str) -> &'static str {
    if class == D1_CLASS {
        "use `celld d1`"
    } else if class == KV_CLASS {
        "use `celld kv`"
    } else if class == QUEUE_CLASS {
        "use `celld queue`"
    } else if is_workflow_class(class) {
        "use the workflow binding"
    } else {
        "reach it through its binding"
    }
}

const MAX_ASSET_FILES: usize = 20_000;
const MAX_ASSET_BYTES: u64 = 1024 * 1024 * 1024;
const MAX_ASSET_DIRECTIVE_BYTES: u64 = 100 * 1024;
const ASSET_UPLOAD_CONCURRENCY: usize = 16;

/// Wrangler's Worker-name bound. The charset below is ASCII, so the byte and
/// character counts are identical. This also keeps a generated Workflow class
/// far below the cell-scope limit.
const MAX_SCRIPT_NAME_BYTES: usize = 63;
const _: () =
    assert!(WORKFLOW_CLASS.len() + 1 + MAX_SCRIPT_NAME_BYTES <= celld_logic::cell::MAX_CELL_SCOPE);

pub struct Options {
    pub config: Option<PathBuf>,
    pub bucket: Option<String>,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub dry_run: bool,
    pub json: bool,
    /// Worker variables that override the `vars` of the config. `celld dev`
    /// reads them from `.dev.vars` or the dotenv files; `celld deploy`
    /// supplies none, so a local credential cannot reach a fleet.
    pub vars: VarOverrides,
    /// Keep container images in the local engine instead of saving them to
    /// the bucket. `celld dev` runs its node on the same engine that built
    /// them; a fleet needs the tar.
    pub local_images: bool,
    /// fork: publish only the script's own pointer (`--named`), for another
    /// script's service binding to load; the fleet's application stays.
    pub named: bool,
}

/// Local Worker variables, tagged with the kind of file that supplied them.
/// The kind decides what an entry that cannot become a var binding does, so
/// it travels with the entries instead of beside them.
#[derive(Default)]
pub enum VarOverrides {
    #[default]
    None,
    /// `.dev.vars` exists only for the Worker, so an entry that cannot become
    /// a binding is a mistake, and it fails the build.
    DevVars(BTreeMap<String, String>),
    /// `.env` and `.env.local` also serve other tools, such as a bundler or an
    /// ORM. An entry with a name that is not a valid binding, or a name that
    /// another binding of the config uses, is skipped with a warning. Failing
    /// instead stops a `celld dev` that `wrangler dev` runs, and the only
    /// workaround is an empty `.dev.vars`.
    DotEnv(BTreeMap<String, String>),
}

pub fn print_help() {
    let text = "celld deploy — build a Worker with esbuild and write it to the fleet bucket\n\n\
USAGE:\n  celld deploy [PROJECT] --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]\n\n\
PROJECT is a directory or a Wrangler config; it defaults to the working\n\
directory, where celld looks for wrangler.jsonc or wrangler.json.\n\n\
OPTIONS:\n  --config PATH          Same as passing PROJECT positionally\n  --bucket [s3://|gs://|az://]NAME[/PREFIX]\n                         Fleet bucket and prefix; defaults to CELLD_BUCKET.\n                         gs:// selects a Google Cloud Storage bucket, az://\n                         an Azure Blob Storage container with its account in\n                         AZURE_STORAGE_ACCOUNT_NAME; celld then rejects\n                         --endpoint and ignores --region\n  --endpoint URL         S3-compatible endpoint; defaults to S3_ENDPOINT\n  --region REGION        Storage region; defaults to AWS_REGION\n  --dry-run              Bundle and print the version without writing\n  --named                Publish only this script's own pointer: a service\n                         binding of the fleet's application loads it, and the\n                         application stays the one deployed last without it\n  --json                 Print the deployment as one JSON object\n  -h, --help             Show this help\n\n\
Credentials come from the standard AWS credential chain, from Google\n\
Application Default Credentials for a gs:// bucket, or from an Azure storage\n\
account key, managed identity, or workload identity for an az:// bucket.\n\n\
Worker projects require `esbuild` on PATH; asset-only projects do not. Static\n\
assets, service bindings, and string vars are supported. Routes are not; use\n\
Wrangler for route configuration.\n\
A running node polls the deployment pointer and adopts the new version in\n\
place; nothing restarts."
    ;
    let text = format!(
        "{text}\nThe config `name` uses lowercase ASCII letters, digits, and internal hyphens. \
         It is at most {MAX_SCRIPT_NAME_BYTES} bytes."
    );
    let _ = crate::cli_output::Output::new(crate::cli_output::Format::Text).help(&text);
}

pub fn options_from_arguments(
    arguments: impl IntoIterator<Item = String>,
) -> anyhow::Result<Option<Options>> {
    let mut options = Options {
        config: None,
        bucket: None,
        endpoint: None,
        region: None,
        dry_run: false,
        local_images: false,
        json: false,
        vars: VarOverrides::None,
        named: false,
    };
    let mut arguments = arguments.into_iter();
    while let Some(argument) = arguments.next() {
        match argument.as_str() {
            "--help" | "-h" => return Ok(None),
            "--dry-run" => options.dry_run = true,
            "--json" => options.json = true,
            "--named" => options.named = true,
            "--config" => {
                options.config = Some(PathBuf::from(
                    arguments.next().context("--config requires a value")?,
                ));
            }
            "--bucket" => {
                let value = arguments.next().context("--bucket requires a value")?;
                options.bucket = Some(value);
            }
            "--endpoint" => {
                options.endpoint = Some(arguments.next().context("--endpoint requires a value")?);
            }
            "--region" => {
                options.region = Some(arguments.next().context("--region requires a value")?);
            }
            other if other.starts_with('-') => {
                bail!("unknown argument for `celld deploy`: {other}")
            }
            other if options.config.is_none() => options.config = Some(PathBuf::from(other)),
            other => bail!("`celld deploy` takes one project path, and already has one: {other}"),
        }
    }
    Ok(Some(options))
}

/// What a config resolves to once the allowlist has been applied.
struct Project {
    script_name: String,
    /// `no_bundle: true` uploads the entry file as written instead of running
    /// esbuild. A Vite build has already bundled the Worker, and bundling it
    /// twice is what breaks that output.
    no_bundle: bool,
    /// Entry relative to the project root. esbuild stamps this path into the
    /// bundle, so it must not depend on the working directory celld was
    /// invoked from — identical source would otherwise hash two ways.
    entry: Option<String>,
    /// What the config's `define` and `rules` add to the esbuild run.
    bundle: BundleConfig,
    assets: Option<ProjectAssets>,
    metadata: Value,
    do_classes: Vec<String>,
    sqlite_classes: Vec<String>,
    crons: Vec<String>,
    has_workflows: bool,
    has_kv: bool,
    queue_consumers: Vec<QueueConsumerConfig>,
    has_queues: bool,
    has_r2: bool,
    /// Its bindings of the Cloudflare services a node does not run.
    stand_ins: StandIns,
    containers: Vec<ContainerDecl>,
    /// Set when `main` is a `.py` file: the Python behavior its
    /// compatibility date and flags select.
    python: Option<python::PythonCompat>,
    /// fork: a `durable_objects` binding names another script's class.
    binds_other_scripts_objects: bool,
}

/// The two Wrangler bundling knobs that celld forwards to esbuild.
///
/// Both are pass-throughs, so celld validates their shape and leaves their
/// meaning to esbuild. They travel together because both are build inputs and
/// neither reaches the deployment metadata: a change to either changes the
/// bundle bytes, and the deployment version hashes those.
struct BundleConfig {
    /// `define` as `--define:KEY=VALUE`. Each value is a JavaScript
    /// expression, which is what Wrangler and esbuild both take.
    define: BTreeMap<String, String>,
    /// `rules` as `--loader:.EXT=LOADER`, plus celld's own default rule.
    loaders: BTreeMap<String, Loader>,
}

/// The esbuild loaders a Wrangler module rule can ask for.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Loader {
    /// Wrangler's `Text`. The file becomes a string in the bundle.
    Text,
    /// Wrangler's `Data`. The file becomes a byte array in the bundle.
    Binary,
    /// Wrangler's `CompiledWasm`. The file becomes a sibling module that the
    /// runtime serves as a compiled `WebAssembly.Module`.
    Copy,
}

impl Loader {
    fn esbuild_name(self) -> &'static str {
        match self {
            Loader::Text => "text",
            Loader::Binary => "binary",
            Loader::Copy => "copy",
        }
    }

    /// The `rules[].type` a config writes for this loader. An error names the
    /// config's own word, not celld's internal one.
    fn rule_type(self) -> &'static str {
        match self {
            Loader::Text => "Text",
            Loader::Binary => "Data",
            Loader::Copy => "CompiledWasm",
        }
    }
}

impl Default for BundleConfig {
    fn default() -> Self {
        // Wasm is a sibling module (Wrangler's built-in `CompiledWasm` rule).
        // The `copy` loader makes esbuild resolve each wasm import like any
        // other import (importer-relative, node_modules, deduplicated) and
        // rewrite the specifier to the copied file, so the bundle and the
        // emitted files agree on names. It lives in the same map as the
        // configured rules, so a config that gives `.wasm` a conflicting rule
        // is refused by the same check that catches two conflicting rules,
        // rather than emitting two `--loader` arguments for one extension.
        Self {
            define: BTreeMap::new(),
            loaders: BTreeMap::from([(".wasm".to_string(), Loader::Copy)]),
        }
    }
}

/// One `containers[]` entry as written, before its images are resolved.
#[derive(Clone, Debug, serde::Serialize)]
struct ContainerDecl {
    class_name: String,
    /// A Dockerfile path relative to the project, or an image reference.
    /// Required under the `default` scheduling policy.
    #[serde(skip_serializing_if = "Option::is_none")]
    image: Option<String>,
    /// The named images a Durable Object picks from in `start()`, under
    /// the `durable_object` scheduling policy.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    images: BTreeMap<String, ImageDecl>,
    #[serde(skip_serializing_if = "Option::is_none")]
    scheduling_policy: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    instance_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_instances: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    runtime: Option<String>,
}

/// One named image of `containers[].images`: a Dockerfile to build, or a
/// reference to pull, as Wrangler takes it.
#[derive(Clone, Debug, serde::Serialize)]
struct ImageDecl {
    #[serde(skip_serializing_if = "Option::is_none")]
    dockerfile: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    image: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    build_context: Option<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    build_vars: BTreeMap<String, String>,
}

struct ProjectAssets {
    directory: PathBuf,
    config: AssetConfig,
    raw_metadata: Value,
}

pub struct BuiltAssets {
    pub index: Vec<u8>,
    pub blobs: BTreeMap<String, Vec<u8>>,
    pub file_count: u32,
    pub total_bytes: u64,
}

/// The built deployment, before anything is written.
pub struct Built {
    pub script_name: String,
    pub version: String,
    pub prefix: String,
    pub manifest: Manifest,
    pub modules: Vec<(String, Vec<u8>)>,
    pub assets: Option<BuiltAssets>,
    pub bundled_in: Duration,
    /// The resolved image ids of `containers[]`, in config order.
    pub images: Vec<String>,
    /// Save each image to the bucket. `celld dev` leaves them in the local
    /// engine, which is where the node loads them from.
    /// See `Manifest::fence_image`; saved beside `images`, reported apart.
    pub fence_image: Option<String>,
    pub upload_images: bool,
}

impl Built {
    pub fn bytes(&self) -> usize {
        self.modules.iter().map(|(_, body)| body.len()).sum()
    }

    /// What the deployment weighs, the bindings it will have, and nothing we
    /// cannot stand behind: no URL, because celld routes nothing, and no
    /// startup time, because deploying does not start an isolate.
    pub fn report(&self) {
        note!(" celld {}", env!("CARGO_PKG_VERSION"));
        note!("{}", "─".repeat(47));
        note!(
            "Total Upload: {} / gzip: {}",
            kib(self.bytes()),
            kib(gzipped(&self.modules)),
        );
        if let Some(assets) = &self.assets {
            note!(
                "Static Assets: {} files / {} ({} unique bodies)",
                assets.file_count,
                kib(assets.total_bytes as usize),
                assets.blobs.len(),
            );
        }
        if !self.images.is_empty() {
            note!("Containers: {} image(s)", self.images.len());
        }
        let bindings = self.bindings();
        if bindings.is_empty() {
            note!("Your Worker has no bindings.");
        } else {
            let width = bindings
                .iter()
                .map(|(binding, _)| binding.len())
                .chain(std::iter::once("Binding".len()))
                .max()
                .unwrap_or_default()
                + 6;
            note!("Your Worker has access to the following bindings:");
            note!("{:width$}Resource", "Binding");
            for (binding, resource) in bindings {
                note!("{binding:width$}{resource}");
            }
        }
        note!(
            "Bundled {} ({})",
            self.script_name,
            seconds(self.bundled_in)
        );
    }

    /// `env.NAME (Class)` against the resource it resolves to, the way
    /// Wrangler renders it.
    fn bindings(&self) -> Vec<(String, String)> {
        self.manifest
            .raw_metadata
            .get("bindings")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or_default()
            .iter()
            .filter_map(|binding| {
                let name = binding.get("name").and_then(Value::as_str)?;
                match binding.get("type").and_then(Value::as_str) {
                    Some("assets") => {
                        Some((format!("env.{name} (Assets)"), "Static Assets".to_string()))
                    }
                    Some("durable_object_namespace") => {
                        let class = binding.get("class_name").and_then(Value::as_str)?;
                        let sqlite = self.manifest.sqlite_classes.iter().any(|c| c == class);
                        Some((
                            format!("env.{name} ({class})"),
                            match binding.get("script_name").and_then(Value::as_str) {
                                Some(owner) => format!("Durable Object (defined in {owner})"),
                                None if sqlite => "Durable Object (SQLite)".to_string(),
                                None => "Durable Object".to_string(),
                            },
                        ))
                    }
                    Some("service") => {
                        let service = binding.get("service").and_then(Value::as_str)?;
                        let target = binding
                            .get("entrypoint")
                            .and_then(Value::as_str)
                            .map_or_else(
                                || service.to_string(),
                                |entrypoint| format!("{service}#{entrypoint}"),
                            );
                        Some((format!("env.{name} (Service)"), target))
                    }
                    Some("d1") => {
                        let database = binding.get("database_name").and_then(Value::as_str)?;
                        Some((format!("env.{name} (D1)"), database.to_string()))
                    }
                    Some("workflow") => {
                        let workflow = binding.get("workflow_name").and_then(Value::as_str)?;
                        Some((format!("env.{name} (Workflow)"), workflow.to_string()))
                    }
                    Some("kv") => {
                        let id = binding.get("id").and_then(Value::as_str)?;
                        Some((format!("env.{name} (KV)"), id.to_string()))
                    }
                    Some("queue") => {
                        let queue = binding.get("queue").and_then(Value::as_str)?;
                        Some((format!("env.{name} (Queue)"), queue.to_string()))
                    }
                    Some("r2_bucket") => {
                        let bucket = binding.get("bucket_name").and_then(Value::as_str)?;
                        Some((format!("env.{name} (R2)"), bucket.to_string()))
                    }
                    Some("worker_loader") => Some((
                        format!("env.{name} (Worker Loader)"),
                        "Dynamic Workers".to_string(),
                    )),
                    Some("plain_text") => Some((
                        format!("env.{name} (Text)"),
                        "Environment Variable".to_string(),
                    )),
                    _ => None,
                }
            })
            .collect()
    }
}

fn kib(bytes: usize) -> String {
    format!("{:.2} KiB", bytes as f64 / 1024.0)
}

fn seconds(elapsed: Duration) -> String {
    format!("{:.2} sec", elapsed.as_secs_f64())
}

fn gzipped(modules: &[(String, Vec<u8>)]) -> usize {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    for (_, body) in modules {
        encoder.write_all(body).ok();
    }
    encoder.finish().map(|out| out.len()).unwrap_or_default()
}

pub async fn build(options: &Options) -> anyhow::Result<Built> {
    let config_path = resolve_config(options.config.clone())?;
    let root = config_path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    let mut project = read_project(&config_path, &root, &options.vars)?;
    // Resolve every image before the version is computed: the id is part of
    // the deployment's identity, so a rebuilt image is a new deployment.
    // A fleet deploy builds for the platform the nodes run, which Wrangler
    // also fixes at linux/amd64; a machine that builds for itself, as
    // `celld dev` does, passes none.
    let platform = (!options.local_images).then(|| {
        std::env::var("CELLD_CONTAINER_PLATFORM").unwrap_or_else(|_| "linux/amd64".to_string())
    });
    // A deployment for nodes that run no container
    // (`CELLD_CONTAINER_ENGINE=none`) keeps its classes, whose objects get a
    // `ctx.container` that never runs, and builds, pulls and saves no image:
    // `ctx.container.images` is empty there.
    let runs_containers = crate::container::runs_containers();
    let mut builder = ImageBuilder::for_build(options.local_images);
    let resolved = resolve_declared(&project.containers, &root, platform.as_deref(), runs_containers, &mut builder).await;
    // The builder's VM goes whether or not a build failed.
    let finished = builder.finish().await;
    let resolved = resolved?;
    finished?;
    let mut container_specs: Vec<ContainerSpec> = Vec::new();
    for (decl, (image, images)) in project.containers.iter().zip(resolved) {
        container_specs.push(ContainerSpec {
            class_name: decl.class_name.clone(),
            image,
            images,
            scheduling_policy: decl.scheduling_policy.clone(),
            instance_type: decl.instance_type.clone(),
            max_instances: decl.max_instances,
            runtime: decl.runtime.clone(),
        });
    }
    // Every image a node may be asked to start, each saved once, but one
    // the config names by its content key: that image was built and loaded
    // into the nodes' engines by another machine (`already_resolved`), so
    // this deploy, which may have no Docker CLI, has nothing to save.
    let images = images_to_save(&container_specs, &preloaded_images(&project.containers, &container_specs));
    if !container_specs.is_empty() {
        project.metadata["containers"] = json!(container_specs);
    }
    // The fence image rides with every deployment that has containers: a
    // node runs it once, privileged, to fence its bridges before the first
    // container starts. Built like an app image, keyed by content, so every
    // deployment made by one celld shares one tar.
    // The krun engine fences each VM itself (its own network namespace and
    // egress proxy), so a deployment for its nodes carries no fence.
    let krun = matches!(
        crate::container::EngineChoice::parse(std::env::var("CELLD_CONTAINER_ENGINE").ok().as_deref()),
        Ok(crate::container::EngineChoice::Krun(_))
    );
    let fence_image = (!container_specs.is_empty() && !krun && runs_containers)
        .then(|| resolve_fence_image(platform.as_deref()))
        .transpose()?;
    let started = Instant::now();
    let built_assets = project.assets.as_ref().map(build_assets).transpose()?;
    let bundle = project
        .entry
        .as_deref()
        .map(|entry| {
            if let Some(compat) = &project.python {
                let (output, descriptor) = python::build(&root, entry, compat)?;
                project.metadata["python_runtime"] = descriptor;
                Ok(output)
            } else if project.no_bundle {
                // Already bundled by the caller's toolchain. Read it as it is;
                // running esbuild over a Vite build is what corrupts it.
                let path = root.join(entry);
                let bundle = std::fs::read(&path)
                    .with_context(|| format!("read entry point {}", path.display()))?;
                let mut wasm = Vec::new();
                collect_unbundled_wasm(
                    path.parent().context("entry has no directory")?,
                    "",
                    &path,
                    &mut wasm,
                )?;
                // Directory iteration order must not change deployment identity.
                wasm.sort_by(|a, b| a.0.cmp(&b.0));
                Ok(BundleOutput { bundle, wasm })
            } else {
                run_esbuild(&root, entry, &project.bundle)
            }
        })
        .transpose()?;
    let bundled_in = started.elapsed();

    // Both build paths emit one JS module and its sibling wasm modules.
    let module_name = "index.js".to_string();
    let (mut modules, wasm_modules) = match bundle {
        Some(output) => (vec![(module_name.clone(), output.bundle)], output.wasm),
        None => (Vec::new(), Vec::new()),
    };
    let wasm_names: BTreeSet<String> = wasm_modules.iter().map(|(name, _)| name.clone()).collect();
    modules.extend(wasm_modules);
    // Identity is over the exact metadata bytes the manifest retains, so the
    // serialization happens once and is reused for both.
    let metadata_json = serde_json::to_vec(&project.metadata)?;
    let version = crate::protocol::deployment_version(
        &modules,
        &metadata_json,
        built_assets.as_ref().map(|assets| assets.index.as_slice()),
    );
    let prefix = format!("deploy/{}/{}", project.script_name, version);
    let asset_reference = built_assets.as_ref().map(|assets| AssetManifestRef {
        index: "assets.json".to_string(),
        sha256: format!("{:x}", Sha256::digest(&assets.index)),
        file_count: assets.file_count,
        total_bytes: assets.total_bytes,
    });
    let sqlite_vec = project
        .metadata
        .get("compatibility_flags")
        .and_then(Value::as_array)
        .is_some_and(|flags| flags.iter().any(|flag| flag.as_str() == Some("sqlite_vec")));
    let uses_d1 = project.do_classes.iter().any(|class| class == D1_CLASS);
    let python_runtime = project.python.is_some();
    let manifest = Manifest {
        schema_version: if asset_reference.is_some() { 2 } else { 1 },
        version: version.clone(),
        script_name: project.script_name.clone(),
        main_module: project.entry.as_ref().map(|_| module_name.clone()),
        do_classes: project.do_classes,
        sqlite_classes: project.sqlite_classes,
        modules: modules
            .iter()
            .map(|(name, bytes)| ModuleRef {
                name: name.clone(),
                bytes: bytes.len(),
                sha256: format!("{:x}", Sha256::digest(bytes)),
                kind: wasm_names.contains(name).then_some(ModuleKind::Wasm),
            })
            .collect(),
        assets: asset_reference,
        crons: project.crons.clone(),
        containers: container_specs.clone(),
        fence_image: fence_image.clone(),
        queue_consumers: project.queue_consumers,
        // Each capability the manifest depends on is named here, so a node
        // that predates it rejects the deployment up front instead of
        // partially deserializing the manifest and failing at worker load.
        required_features: {
            let mut features = Vec::new();
            if built_assets.is_some() {
                features.push(FEATURE_ASSETS_V1.to_string());
            }
            if !project.crons.is_empty() {
                features.push(FEATURE_CRON_V1.to_string());
            }
            if !container_specs.is_empty() {
                features.push(FEATURE_CONTAINERS_V1.to_string());
            }
            if uses_d1 {
                features.push(FEATURE_D1_V1.to_string());
            }
            if project.has_workflows {
                features.push(FEATURE_WORKFLOWS_V1.to_string());
            }
            if project.has_kv {
                features.push(FEATURE_KV_V1.to_string());
            }
            if project.has_queues {
                features.push(FEATURE_QUEUES_V1.to_string());
            }
            if project.has_r2 {
                features.push(FEATURE_R2_V1.to_string());
            }
            if sqlite_vec {
                features.push(FEATURE_SQLITE_VEC_V1.to_string());
            }
            if !wasm_names.is_empty() {
                features.push(FEATURE_WASM_V1.to_string());
            }
            if python_runtime {
                features.push(FEATURE_PYTHON_WORKERS_V1.to_string());
            }
            if project.stand_ins.secrets > 0 {
                features.push(FEATURE_SECRETS_STORE_V1.to_string());
            }
            if project.stand_ins.services > 0 {
                features.push(FEATURE_SERVICE_STAND_INS_V1.to_string());
            }
            if project.binds_other_scripts_objects {
                features.push(FEATURE_DURABLE_OBJECT_SCRIPT_NAME_V1.to_string());
            }
            features
        },
        raw_metadata: project.metadata,
    };
    Ok(Built {
        script_name: project.script_name,
        version,
        prefix,
        manifest,
        modules,
        assets: built_assets,
        bundled_in,
        images,
        fence_image,
        upload_images: !options.local_images,
    })
}

/// Whether `image` names a Dockerfile in the project rather than an image
/// reference: the file exists. Wrangler draws the same line.
fn is_dockerfile(root: &Path, image: &str) -> bool {
    std::fs::symlink_metadata(root.join(image)).is_ok_and(|metadata| metadata.is_file())
}

pub(crate) fn engine_cli() -> String {
    std::env::var("CELLD_DOCKER").unwrap_or_else(|_| "docker".to_string())
}

fn run_engine(args: &[&str], what: &str) -> anyhow::Result<String> {
    let output = Command::new(engine_cli())
        .args(args)
        .stdin(std::process::Stdio::null())
        .output()
        .with_context(|| {
            format!(
                "{what}: run `{}`; is a Docker or Podman CLI on PATH?",
                engine_cli()
            )
        })?;
    if !output.status.success() {
        bail!(
            "{what} failed:\n{}",
            String::from_utf8_lossy(&output.stderr).trim_end()
        );
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

/// fork: what builds a deployment's images: Docker's CLI, as upstream; or,
/// for a dev node on the krun engine (`celld dev` with
/// `CELLD_CONTAINER_ENGINE=krun:<socket>`), BuildKit in a microVM of that
/// engine, which loads each image into it (`krun_build`), so the machine
/// needs no Docker. A fleet deploy saves each image's tar to the bucket,
/// which only Docker's build writes here.
enum ImageBuilder {
    Docker,
    Krun(Box<crate::krun_build::Builder>),
}

impl ImageBuilder {
    fn for_build(local_images: bool) -> Self {
        match crate::container::EngineChoice::parse(std::env::var("CELLD_CONTAINER_ENGINE").ok().as_deref()) {
            Ok(crate::container::EngineChoice::Krun(socket)) if local_images => {
                Self::Krun(Box::new(crate::krun_build::Builder::new(&socket)))
            }
            _ => Self::Docker,
        }
    }

    async fn finish(self) -> anyhow::Result<()> {
        match self {
            Self::Docker => Ok(()),
            Self::Krun(builder) => builder.finish().await,
        }
    }

    async fn build(&mut self, label: &str, spec: &crate::krun_build::Spec) -> anyhow::Result<String> {
        match self {
            Self::Docker => content_reference(&docker_build(spec)?),
            Self::Krun(builder) => builder.build(label, spec).await,
        }
    }

    async fn pull(&mut self, image: &str, platform: Option<&str>) -> anyhow::Result<String> {
        if let Some(resolved) = already_resolved(image) {
            return Ok(resolved);
        }
        match self {
            Self::Docker => docker_pull(image, platform),
            Self::Krun(builder) => builder.pull(image).await,
        }
    }
}

/// Each container class's images, resolved (`resolve_image`,
/// `resolve_named_image`): none for nodes that run no container. fork:
/// registry images first, then builds: on the krun engine a pull runs a VM
/// of the engine's own, which an engine with room for the builder alone
/// would refuse beside it.
async fn resolve_declared(
    containers: &[ContainerDecl],
    root: &Path,
    platform: Option<&str>,
    runs_containers: bool,
    builder: &mut ImageBuilder,
) -> anyhow::Result<Vec<(Option<String>, BTreeMap<String, String>)>> {
    let mut resolved: Vec<(Option<String>, BTreeMap<String, String>)> = vec![(None, BTreeMap::new()); containers.len()];
    if !runs_containers {
        return Ok(resolved);
    }
    for pulls in [true, false] {
        for (decl, (image, images)) in containers.iter().zip(resolved.iter_mut()) {
            if let Some(declared) = decl.image.as_deref().filter(|d| pulls != is_dockerfile(root, d)) {
                *image = Some(resolve_image(root, declared, platform, builder).await?);
            }
            for (name, declared) in decl.images.iter().filter(|(_, d)| pulls == d.dockerfile.is_none()) {
                images.insert(name.clone(), resolve_named_image(root, name, declared, platform, builder).await?);
            }
        }
    }
    Ok(resolved)
}

/// The fleet reference of the image a `containers[].image` names: build
/// the Dockerfile, or pull the reference, then tag the result by its
/// content. A platform pins the build and the pull to the nodes'
/// architecture; without one the engine's own is used, and a reference the
/// engine already holds is not pulled again.
///
/// The engine's own image id is not the identity. Docker's containerd
/// image store mints a new id for every build of identical content, so an
/// id would make each deploy a new deployment version and a new tar in the
/// bucket. The layer digests and the image config are stable across such
/// builds, so their hash names the image everywhere: in the manifest, in
/// the bucket key, and as the tag every engine holds it under.
async fn resolve_image(
    root: &Path,
    image: &str,
    platform: Option<&str>,
    builder: &mut ImageBuilder,
) -> anyhow::Result<String> {
    if let Some(resolved) = already_resolved(image) {
        return Ok(resolved);
    }
    if is_dockerfile(root, image) {
        let spec = build_spec(root, image, None, &BTreeMap::new(), platform);
        return builder.build(image, &spec).await;
    }
    builder.pull(image, platform).await
}

/// One named image of `containers[].images`.
async fn resolve_named_image(
    root: &Path,
    name: &str,
    image: &ImageDecl,
    platform: Option<&str>,
    builder: &mut ImageBuilder,
) -> anyhow::Result<String> {
    match (&image.dockerfile, &image.image) {
        (Some(dockerfile), None) => {
            let spec = build_spec(root, dockerfile, image.build_context.as_deref(), &image.build_vars, platform);
            builder.build(name, &spec).await
        }
        (None, Some(reference)) => builder.pull(reference, platform).await,
        _ => bail!("a named image is one of `dockerfile` and `image`"),
    }
}

/// The build of `dockerfile` (relative to the project) in `context`
/// (relative to the project; the Dockerfile's directory by default), with
/// `vars` as build arguments.
fn build_spec(
    root: &Path,
    dockerfile: &str,
    context: Option<&str>,
    vars: &BTreeMap<String, String>,
    platform: Option<&str>,
) -> crate::krun_build::Spec {
    let path = root.join(dockerfile);
    let context = match context {
        Some(context) => root.join(context),
        None => path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .map(Path::to_path_buf)
            .unwrap_or_else(|| root.to_path_buf()),
    };
    crate::krun_build::Spec {
        dockerfile: path,
        context,
        vars: vars.clone(),
        platform: platform.map(str::to_string),
    }
}

/// `docker build` of `spec`; the built image's id.
fn docker_build(spec: &crate::krun_build::Spec) -> anyhow::Result<String> {
    let path = spec.dockerfile.display().to_string();
    let context = spec.context.display().to_string();
    let build_args: Vec<String> = spec
        .vars
        .iter()
        .flat_map(|(name, value)| ["--build-arg".to_string(), format!("{name}={value}")])
        .collect();
    let mut args = vec!["build", "-q"];
    if let Some(platform) = &spec.platform {
        args.extend(["--platform", platform]);
    }
    args.extend(build_args.iter().map(String::as_str));
    args.extend(["-f", &path, &context]);
    run_engine(&args, "build container image")
}

/// An image reference pulled (unless already held for this machine) and
/// named by its content.
fn docker_pull(image: &str, platform: Option<&str>) -> anyhow::Result<String> {
    let platform_args = platform
        .map(|platform| vec!["--platform", platform])
        .unwrap_or_default();
    let id = {
        let inspect = ["image", "inspect", "--format", "{{.Id}}", image];
        let held = platform.is_none() && run_engine(&inspect, "inspect container image").is_ok();
        if !held {
            let mut args = vec!["pull"];
            args.extend(&platform_args);
            args.push(image);
            run_engine(&args, "pull container image")?;
        }
        run_engine(&inspect, "inspect container image")?
    };
    content_reference(&id)
}

/// The images a deployment saves to the bucket: each image its classes
/// may start, once, in config order, less those named by a content key
/// (`preloaded`), which their builder loaded into the engines.
fn images_to_save(specs: &[crate::container::ContainerSpec], preloaded: &BTreeSet<String>) -> Vec<String> {
    let mut images: Vec<String> = Vec::new();
    for spec in specs {
        for image in spec.image.iter().chain(spec.images.values()) {
            if !images.contains(image) && !preloaded.contains(image) {
                images.push(image.clone());
            }
        }
    }
    images
}

/// The images a deployment need not save: each named by its content key
/// (`already_resolved`) and by no declaration this deploy builds or pulls.
/// One that another class builds or pulls here is saved, though a class
/// names it by its key: a node that lacks it loads it from the bucket.
fn preloaded_images(decls: &[ContainerDecl], specs: &[ContainerSpec]) -> BTreeSet<String> {
    let (mut by_key, mut made_here) = (BTreeSet::new(), BTreeSet::new());
    for (decl, spec) in decls.iter().zip(specs) {
        // Each declared reference beside what it resolved to; a Dockerfile
        // declares no reference.
        let default = decl.image.as_deref().zip(spec.image.as_ref());
        let named = decl
            .images
            .iter()
            .filter_map(|(name, declared)| Some((declared.image.as_deref().unwrap_or_default(), spec.images.get(name)?)));
        for (declared, resolved) in default.into_iter().chain(named) {
            match already_resolved(declared) {
                Some(_) => by_key.insert(resolved.clone()),
                None => made_here.insert(resolved.clone()),
            };
        }
    }
    by_key.difference(&made_here).cloned().collect()
}

/// A reference that is already a content key (`celld-image:<sha256>`), as
/// a node without a Docker CLI takes one: its engine was loaded with the
/// image another machine built, so nothing here builds, pulls, or tags.
fn already_resolved(image: &str) -> Option<String> {
    let key = image.strip_prefix("celld-image:")?;
    (key.len() == 64 && key.bytes().all(|b| b.is_ascii_hexdigit())).then(|| image.to_string())
}

/// The content key of an image the engine holds, tagged on it; see
/// `crate::container::image_reference`.
fn content_reference(id: &str) -> anyhow::Result<String> {
    let content = run_engine(
        &[
            "image",
            "inspect",
            "--format",
            "{{json .RootFS.Layers}}{{json .Config}}",
            id,
        ],
        "inspect container image",
    )?;
    let reference = crate::container::image_reference(&format!("{:x}", Sha256::digest(&content)));
    run_engine(&["tag", id, &reference], "tag container image")?;
    Ok(reference)
}

/// The image the node fences its bridges with: `nft` and nothing else.
/// Pinned so the content key, and with it the tar in the bucket, is
/// stable across deployments.
const FENCE_DOCKERFILE: &str = "FROM alpine:3.20\nRUN apk add --no-cache nftables\n";

/// Build the fence image for `platform` and tag it by content, as
/// `resolve_image` does for an application image.
fn resolve_fence_image(platform: Option<&str>) -> anyhow::Result<String> {
    let context = tempfile::tempdir().context("fence image build context")?;
    std::fs::write(context.path().join("Dockerfile"), FENCE_DOCKERFILE)
        .context("write fence Dockerfile")?;
    let spec = build_spec(context.path(), "Dockerfile", None, &BTreeMap::new(), platform);
    docker_build(&spec)
        .and_then(|id| content_reference(&id))
        .context("build the celld-fence image")
}

/// Save the image to the bucket under its content key unless it is there.
/// Saving by the reference writes the tag into the tar, so a node's load
/// holds the image under the same name.
async fn ensure_image_tar(bucket: &Bucket, image: &str) -> anyhow::Result<()> {
    let key = crate::container::image_key(image);
    if bucket.head(&key).await?.is_some() {
        return Ok(());
    }
    let output = Command::new(engine_cli())
        .args(["save", image])
        .stdin(std::process::Stdio::null())
        .output()
        .context("save container image")?;
    if !output.status.success() {
        bail!(
            "save container image failed:\n{}",
            String::from_utf8_lossy(&output.stderr).trim_end()
        );
    }
    bucket.put(&key, output.stdout).await
}

pub async fn write(bucket: &Bucket, built: &Built) -> anyhow::Result<()> {
    write_as(bucket, built, true).await
}

/// fork: writes a deployment and its named pointer only. A service binding
/// of the fleet's application loads it, and the fleet-wide pointer, the
/// application selector, does not move (`celld deploy --named`, `celld dev
/// --with`).
pub async fn write_named(bucket: &Bucket, built: &Built) -> anyhow::Result<()> {
    write_as(bucket, built, false).await
}

async fn write_as(bucket: &Bucket, built: &Built, fleet: bool) -> anyhow::Result<()> {
    // Read every attachment before uploading immutable deployment objects.
    // A competing consumer is a deploy refusal, so it must not leave a new
    // version in the bucket that an operator can mistake for a published one.
    let queue_attachments = prepare_queue_attachments(bucket, &built.manifest).await?;

    // Images are fleet-wide and content-addressed like asset bodies, and
    // they are what a node loads before a container class can start.
    if built.upload_images {
        for image in built.images.iter().chain(&built.fence_image) {
            ensure_image_tar(bucket, image).await?;
        }
    }
    // Asset bodies are fleet-wide and content-addressed. Finish every body
    // before publishing the deployment-local index or manifest so a reader
    // can never observe a pointer whose assets are incomplete.
    if let Some(assets) = &built.assets {
        stream::iter(&assets.blobs)
            .map(|(sha256, body)| ensure_asset_blob(bucket, sha256, body))
            .buffer_unordered(ASSET_UPLOAD_CONCURRENCY)
            .try_collect::<Vec<_>>()
            .await?;
    }
    for (name, bytes) in &built.modules {
        bucket
            .put(&format!("{}/{name}", built.prefix), bytes.clone())
            .await?;
    }
    if let Some(assets) = &built.assets {
        bucket
            .put(
                &format!("{}/assets.json", built.prefix),
                assets.index.clone(),
            )
            .await?;
    }
    bucket
        .put(
            &format!("{}/manifest.json", built.prefix),
            serde_json::to_vec_pretty(&built.manifest)?,
        )
        .await?;

    // An attachment names this exact immutable prefix. Publish it only after
    // the prefix is complete, so a node can never resolve a consumer to a
    // half-uploaded deployment. The named and fleet pointers can move later
    // without tearing this queue-to-consumer relationship.
    publish_queue_attachments(bucket, &built.manifest, &built.prefix, queue_attachments).await?;

    let pointer = DeployPointer {
        script_name: Some(built.script_name.clone()),
        version: built.version.clone(),
        prefix: built.prefix.clone(),
        rollout: Rollout { percent: 100 },
    };
    let encoded = serde_json::to_vec_pretty(&pointer)?;
    // The named pointer resolves service-binding components; the fleet-wide
    // one is the sole application selector, so it moves last. A concurrent
    // deploy must produce a loser, not a lost write.
    put_pointer(
        bucket,
        &format!("deploy/{}/current.json", built.script_name),
        encoded.clone(),
    )
    .await?;
    if fleet {
        put_pointer(bucket, "deploy/current.json", encoded).await?;
    }
    Ok(())
}

pub(crate) struct QueueAttachmentState {
    queue: String,
    key: String,
    current: Option<QueueConsumerAttachment>,
    token: Option<String>,
    desired: bool,
}

pub(crate) async fn prepare_queue_attachments(
    bucket: &Bucket,
    manifest: &Manifest,
) -> anyhow::Result<Vec<QueueAttachmentState>> {
    let desired = manifest
        .queue_consumers
        .iter()
        .map(|consumer| consumer.queue.clone())
        .collect::<BTreeSet<_>>();
    let previous = current_queue_consumers(bucket, &manifest.script_name).await?;
    let queues = desired.union(&previous).cloned().collect::<Vec<_>>();
    let mut states = Vec::with_capacity(queues.len());

    for queue in queues {
        let key = crate::protocol::queue_consumer_attachment_key(&queue)
            .expect("deploy validated the queue name");
        let (current, token) = match bucket.get(&key).await? {
            Some((body, token)) => {
                let attachment: QueueConsumerAttachment = serde_json::from_slice(&body)
                    .with_context(|| format!("decode queue consumer attachment {key}"))?;
                crate::protocol::validate_queue_consumer_attachment(&queue, &attachment)?;
                (Some(attachment), Some(token))
            }
            None => (None, None),
        };
        let is_desired = desired.contains(&queue);
        if is_desired {
            if let Some(owner) = current
                .as_ref()
                .and_then(|attachment| attachment.consumer.as_ref())
                .filter(|consumer| consumer.script_name != manifest.script_name)
            {
                bail!(
                    "queue {:?} already has consumer script {:?}; remove that consumer before deploying {}",
                    queue,
                    owner.script_name,
                    manifest.script_name
                );
            }
        }
        states.push(QueueAttachmentState {
            queue,
            key,
            current,
            token,
            desired: is_desired,
        });
    }
    Ok(states)
}

async fn current_queue_consumers(
    bucket: &Bucket,
    script_name: &str,
) -> anyhow::Result<BTreeSet<String>> {
    let pointer_key = format!("deploy/{script_name}/current.json");
    let Some((pointer_body, _)) = bucket.get(&pointer_key).await? else {
        return Ok(BTreeSet::new());
    };
    let pointer: DeployPointer =
        serde_json::from_slice(&pointer_body).with_context(|| format!("decode {pointer_key}"))?;
    anyhow::ensure!(
        pointer.script_name.as_deref() == Some(script_name),
        "named deployment pointer {pointer_key} does not identify script {script_name:?}"
    );
    let manifest_key = format!("{}/manifest.json", pointer.prefix);
    let (manifest_body, _) = bucket
        .get(&manifest_key)
        .await?
        .with_context(|| format!("read {manifest_key}"))?;
    let manifest: Manifest =
        serde_json::from_slice(&manifest_body).with_context(|| format!("decode {manifest_key}"))?;
    anyhow::ensure!(
        manifest.script_name == script_name,
        "named deployment pointer {pointer_key} resolved script {:?}",
        manifest.script_name
    );
    Ok(manifest
        .queue_consumers
        .into_iter()
        .map(|consumer| consumer.queue)
        .collect())
}

pub(crate) async fn publish_queue_attachments(
    bucket: &Bucket,
    manifest: &Manifest,
    prefix: &str,
    states: Vec<QueueAttachmentState>,
) -> anyhow::Result<()> {
    let consumer = QueueConsumerDeployment {
        script_name: manifest.script_name.clone(),
        version: manifest.version.clone(),
        prefix: prefix.to_string(),
    };
    for state in states {
        let next_consumer = if state.desired {
            Some(consumer.clone())
        } else if state
            .current
            .as_ref()
            .and_then(|attachment| attachment.consumer.as_ref())
            .is_some_and(|owner| owner.script_name == manifest.script_name)
        {
            None
        } else {
            continue;
        };
        let next = QueueConsumerAttachment {
            schema_version: QUEUE_CONSUMER_ATTACHMENT_SCHEMA_VERSION,
            queue: state.queue,
            consumer: next_consumer,
        };
        if state.current.as_ref() == Some(&next) {
            continue;
        }
        let body = serde_json::to_vec_pretty(&next)?;
        match bucket
            .put_cas(&state.key, body, state.token.as_deref())
            .await
        {
            Ok(Some(_)) => {}
            Ok(None) => {
                bail!(
                    "queue consumer attachment {} lost a race; another deploy may have landed first; re-run `celld deploy`",
                    state.key
                )
            }
            Err(error) => {
                return Err(error.context(
                    "a queue consumer attachment write may have committed; re-run `celld deploy`",
                ));
            }
        }
    }
    Ok(())
}

async fn ensure_asset_blob(bucket: &Bucket, sha256: &str, body: &[u8]) -> anyhow::Result<()> {
    let key = asset_blob_key(sha256).expect("built asset digest is valid");
    if let Ok(Some((size, meta))) = bucket.head_with_meta(&key, "sha256").await {
        if size == body.len() as u64 && meta.as_deref() == Some(sha256) {
            return Ok(());
        }
    }
    bucket
        .put_with_meta(&key, body.to_vec(), &[("sha256", sha256)])
        .await
}

/// Compare-and-swap on a pointer: create it if absent, otherwise replace
/// exactly the value we read.
async fn put_pointer(bucket: &Bucket, key: &str, body: Vec<u8>) -> anyhow::Result<()> {
    let etag = bucket.head(key).await.ok().flatten().map(|(_, etag)| etag);
    match bucket.put_cas(key, body, etag.as_deref()).await {
        Ok(Some(_)) => Ok(()),
        Ok(None) => Err(anyhow!(
            "write {}://{}/{key} lost a race\n\
             Another deploy may have landed first; re-run `celld deploy`.",
            bucket.scheme(),
            bucket.name
        )),
        Err(error) => {
            Err(error.context("Another deploy may have landed first; re-run `celld deploy`."))
        }
    }
}

/// What `celld d1` needs out of a project: the declared databases, so a name
/// the project never declared fails here instead of creating an empty one.
pub struct D1Project {
    /// One entry per declaration, in config order.
    pub databases: Vec<D1Declaration>,
}

pub struct D1Declaration {
    pub database_name: String,
    /// Cloudflare's stable resource ID when present, otherwise the database
    /// name for a celld-only project.
    pub database_identity: String,
    /// Wrangler scopes `migrations_dir` to the binding, so this is per
    /// database and never shared. A single shared directory would apply one
    /// database's migrations to another.
    pub migrations_dir: PathBuf,
    /// The bookkeeping table, per binding as on wrangler
    /// (`migrations_table`). Hard-coding `d1_migrations` here made celld
    /// read an empty table on a project that had renamed it, and every
    /// already-applied migration re-ran.
    pub migrations_table: String,
}

/// Read a project's D1 declarations. This reads the same config `build` reads,
/// but it does not bundle: `celld d1` acts on a database that is already
/// deployed, and a project that fails to build must still be migratable.
pub fn read_d1_project(given: Option<PathBuf>) -> anyhow::Result<D1Project> {
    let path = resolve_config(given)?;
    let root = path.parent().unwrap_or(Path::new(".")).to_path_buf();
    let source =
        std::fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))?;
    let config: Value = serde_json::from_str(&strip_jsonc(&source))
        .with_context(|| format!("parse {}", path.display()))?;
    let object = config
        .as_object()
        .ok_or_else(|| anyhow!("{} is not a JSON object", path.display()))?;
    object
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("{} has no `name`", path.display()))?;
    let mut databases = Vec::new();
    if let Some(Value::Array(entries)) = object.get("d1_databases") {
        for entry in entries {
            let Some(name) = entry.get("database_name").and_then(Value::as_str) else {
                continue;
            };
            // Wrangler discovers migrations through more knobs than the two
            // celld reads. An unread knob must be a refusal, not a silent
            // default: honoring half of a project's migration config applies
            // the wrong files in the wrong order.
            if entry.get("migrations_pattern").is_some() {
                bail!(
                    "d1 database {name:?} sets `migrations_pattern`, which celld \
                     does not support; celld reads `*.sql` from `migrations_dir`"
                );
            }
            let migrations_table = match entry.get("migrations_table") {
                None => "d1_migrations".to_string(),
                Some(Value::String(table)) => table.clone(),
                Some(_) => bail!("d1 database {name:?} has a non-string `migrations_table`"),
            };
            // The table name is joined into SQL as an identifier, both here
            // and in the cell, so anything but a plain identifier is refused
            // before it can reach either.
            let mut characters = migrations_table.chars();
            let plain = characters
                .next()
                .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
                && characters.all(|c| c.is_ascii_alphanumeric() || c == '_');
            if !plain {
                bail!(
                    "d1 database {name:?} has a `migrations_table` that is not a \
                     plain identifier: {migrations_table:?}"
                );
            }
            let database_identity = match entry.get("database_id") {
                None => name.to_string(),
                Some(Value::String(identity)) if !identity.is_empty() => identity.clone(),
                Some(_) => bail!("d1 database {name:?} has an invalid `database_id`"),
            };
            let migrations_dir = match entry.get("migrations_dir") {
                None => root.join("migrations"),
                Some(Value::String(directory)) => {
                    root.join(project_relative_path(directory, "migrations_dir")?)
                }
                Some(_) => bail!("d1 database {name:?} has a non-string `migrations_dir`"),
            };
            databases.push(D1Declaration {
                database_name: name.to_string(),
                database_identity,
                migrations_dir,
                migrations_table,
            });
        }
    }
    let mut unique = Vec::<D1Declaration>::new();
    for declaration in databases {
        if let Some(previous) = unique
            .iter()
            .find(|candidate| candidate.database_name == declaration.database_name)
        {
            if previous.database_identity != declaration.database_identity
                || previous.migrations_dir != declaration.migrations_dir
                || previous.migrations_table != declaration.migrations_table
            {
                bail!(
                    "d1 database {:?} has ambiguous aliases with different database_id, \
                     migrations_dir, or migrations_table values",
                    declaration.database_name
                );
            }
            continue;
        }
        if let Some(previous) = unique
            .iter()
            .find(|candidate| candidate.database_identity == declaration.database_identity)
        {
            if previous.migrations_dir != declaration.migrations_dir
                || previous.migrations_table != declaration.migrations_table
            {
                bail!(
                    "d1 database identity {:?} has ambiguous aliases {:?} and {:?} with \
                     different migrations_dir or migrations_table values",
                    declaration.database_identity,
                    previous.database_name,
                    declaration.database_name
                );
            }
        }
        unique.push(declaration);
    }
    Ok(D1Project { databases: unique })
}

/// A path may name the config itself or the directory holding it; with no
/// path at all, the working directory.
pub(crate) fn resolve_config(given: Option<PathBuf>) -> anyhow::Result<PathBuf> {
    let directory = match given {
        Some(path) if path.is_dir() => path,
        Some(path) if path.exists() => return Ok(path),
        Some(path) => bail!(
            "no Wrangler config or project directory at {}",
            path.display()
        ),
        None => PathBuf::from("."),
    };
    for candidate in ["wrangler.jsonc", "wrangler.json"] {
        let path = directory.join(candidate);
        if path.exists() {
            return Ok(path);
        }
    }
    if directory.join("wrangler.toml").exists() {
        bail!("wrangler.toml is not supported; convert it to wrangler.jsonc");
    }
    bail!(
        "no wrangler.jsonc or wrangler.json in {}",
        directory.display()
    )
}

fn read_project(path: &Path, root: &Path, overrides: &VarOverrides) -> anyhow::Result<Project> {
    let source =
        std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    let config: Value = serde_json::from_str(&strip_jsonc(&source))
        .with_context(|| format!("parse {}", path.display()))?;
    let object = config
        .as_object()
        .ok_or_else(|| anyhow!("{} is not a JSON object", path.display()))?;

    let unsupported = object
        .keys()
        .filter(|key| !SUPPORTED_KEYS.contains(&key.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    if !unsupported.is_empty() {
        bail!(
            "`celld deploy` does not support these config keys: {}.\n\
             Deploy this project with Wrangler instead, or remove them.",
            unsupported.join(", ")
        );
    }

    let script_name = object
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("config has no `name`"))?
        .to_string();
    if !valid_script_name(&script_name) {
        bail!(
            "config `name` must contain 1 to {MAX_SCRIPT_NAME_BYTES} bytes of lowercase \
             ASCII letters, digits, or internal hyphens: {script_name:?}"
        );
    }
    let main = object
        .get("main")
        .map(|value| {
            value
                .as_str()
                .ok_or_else(|| anyhow!("config `main` must be a string"))
                .and_then(|value| project_relative_path(value, "main"))
        })
        .transpose()?;
    if let Some(main) = &main {
        let entry = root.join(main);
        let metadata = std::fs::symlink_metadata(&entry)
            .with_context(|| format!("inspect entry point {}", entry.display()))?;
        if !metadata.file_type().is_file() {
            bail!("entry point {} is not a regular file", entry.display());
        }
    }
    let no_bundle = match object.get("no_bundle") {
        None => false,
        Some(Value::Bool(value)) => *value,
        Some(_) => bail!("config `no_bundle` must be a boolean"),
    };
    if no_bundle && main.is_none() {
        bail!("config sets `no_bundle` without `main`");
    }
    let python = main
        .as_deref()
        .filter(|main| main.ends_with(".py"))
        .map(|_| {
            python::check_supported_events(object)?;
            python::python_compat(object)
        })
        .transpose()?;
    let bundle = read_bundle_config(object)?;
    // `define` and `rules` describe the esbuild run, and `no_bundle` is the
    // absence of one. Accepting both would produce a deployment that silently
    // omits every substitution the config asks for, which is the failure the
    // caller wrote those keys to prevent.
    if no_bundle {
        let ignored: Vec<&str> = ["define", "rules"]
            .into_iter()
            .filter(|key| object.contains_key(*key))
            .collect();
        if !ignored.is_empty() {
            bail!(
                "config sets `no_bundle` with `{}`; those keys only change the \
                 esbuild run, and `no_bundle` does not run esbuild",
                ignored.join("` and `")
            );
        }
    }
    let assets = object
        .get("assets")
        .map(|value| read_asset_project(value, root, object))
        .transpose()?;
    if main.is_none() && assets.is_none() {
        bail!("config has neither `main` nor `assets`");
    }
    if main.is_none()
        && assets.as_ref().is_some_and(|assets| {
            matches!(
                &assets.config.run_worker_first,
                RunWorkerFirst::Bool(true) | RunWorkerFirst::Routes(_)
            )
        })
    {
        bail!("an asset-only project cannot set `assets.run_worker_first`");
    }

    let mut sqlite_classes = read_sqlite_classes(object)?;
    if let Some(class) = sqlite_classes.iter().find(|class| is_reserved_class(class)) {
        bail!("`{class}` is a runtime class; remove it from `migrations`");
    }
    let crons = read_crons(object)?;
    if !crons.is_empty() && main.is_none() {
        bail!("config sets `triggers.crons` without `main`; a cron trigger needs a `scheduled` handler to call");
    }

    // Wrangler-shaped upload metadata, so a manifest written here and one
    // written by the control plane describe a deployment the same way.
    let mut bindings = Vec::new();
    let mut do_classes = Vec::new();
    // fork: the classes this script binds from another script (`script_name`),
    // each with the script that declares it. Their objects are that script's:
    // this one hosts none and never runs their code, so they stay out of
    // `do_classes`, and the node resolves each owner when it loads the
    // deployment (`generation::check_cross_script_classes`).
    let mut cross_script: BTreeMap<String, String> = BTreeMap::new();
    for binding in object
        .get("durable_objects")
        .and_then(|value| value.get("bindings"))
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default()
    {
        let name = binding
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("durable object binding has no `name`"))?;
        let class_name = binding
            .get("class_name")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("durable object binding {name} has no `class_name`"))?;
        let owner = match binding.get("script_name") {
            None => None,
            // Wrangler's own name for the script: its own class, as on Cloudflare.
            Some(Value::String(owner)) if *owner == script_name => None,
            Some(Value::String(owner)) if valid_script_name(owner) => Some(owner.clone()),
            Some(Value::String(owner)) => bail!(
                "durable object binding {name} names script {owner:?}, which is not a script \
                 name: 1 to {MAX_SCRIPT_NAME_BYTES} bytes of lowercase ASCII letters, digits, \
                 or internal hyphens"
            ),
            Some(_) => bail!("durable object binding {name} `script_name` must be a string"),
        };
        let Some(owner) = owner else {
            do_classes.push(class_name.to_string());
            bindings.push(json!({
                "type": "durable_object_namespace",
                "name": name,
                "class_name": class_name,
            }));
            continue;
        };
        // A cell is addressed by its class alone (`{class}:{id}`), so one
        // deployment has one script per class name.
        if let Some(other) = cross_script.insert(class_name.to_string(), owner.clone()) {
            if other != owner {
                bail!(
                    "durable object class {class_name} is bound from both script {other:?} and \
                     script {owner:?}; celld addresses an object by its class, so one deployment \
                     declares each class name once"
                );
            }
        }
        bindings.push(json!({
            "type": "durable_object_namespace",
            "name": name,
            "class_name": class_name,
            "script_name": owner,
        }));
    }
    if let Some((class, owner)) = cross_script
        .iter()
        .find(|(class, _)| do_classes.contains(*class))
    {
        bail!(
            "durable object class {class} is bound both as this Worker's own and from script \
             {owner:?}; celld addresses an object by its class, so one deployment declares each \
             class name once"
        );
    }
    if let Some((class, owner)) = cross_script
        .iter()
        .find(|(class, _)| sqlite_classes.contains(*class))
    {
        bail!(
            "`migrations` names {class}, which this Worker binds from script {owner:?}; that \
             script's migrations declare its objects"
        );
    }
    let services = match object.get("services") {
        None => &[][..],
        Some(Value::Array(services)) => services.as_slice(),
        Some(_) => bail!("config `services` must be an array"),
    };
    let mut service_count = 0_usize;
    for service in services {
        let binding = service
            .get("binding")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("service binding has no `binding`"))?;
        if !valid_binding(binding) {
            bail!("invalid service binding name: {binding:?}");
        }
        let target = service
            .get("service")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("service binding {binding} has no `service`"))?;
        let entrypoint = service
            .get("entrypoint")
            .map(|value| {
                value.as_str().ok_or_else(|| {
                    anyhow!("service binding {binding} `entrypoint` must be a string")
                })
            })
            .transpose()?;
        let mut encoded = json!({
            "type": "service",
            "name": binding,
            "service": target,
        });
        if let Some(entrypoint) = entrypoint {
            encoded["entrypoint"] = json!(entrypoint);
        }
        bindings.push(encoded);
        service_count += 1;
    }
    let d1_databases = match object.get("d1_databases") {
        None => &[][..],
        Some(Value::Array(databases)) => databases.as_slice(),
        Some(_) => bail!("config `d1_databases` must be an array"),
    };
    // The reserved class must be refused whether or not the project declares
    // any `d1_databases`: the harness registers its own `__D1Database` class
    // in every isolate, so a durable_objects binding naming it would silently
    // resolve to the D1 database cell instead of the user's class.
    if let Some(class) = do_classes
        .iter()
        .chain(cross_script.keys())
        .find(|class| is_reserved_class(class))
    {
        bail!("`{class}` is a runtime class; rename the Durable Object class");
    }
    for database in d1_databases {
        let binding = database
            .get("binding")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("d1 database has no `binding`"))?;
        if !valid_binding(binding) {
            bail!("invalid d1 binding name: {binding:?}");
        }
        let database_name = database
            .get("database_name")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                anyhow!("d1 binding {binding} has no `database_name`; celld uses the name to select the database from the CLI")
            })?;
        if database_name.is_empty() {
            bail!("d1 binding {binding} has an empty `database_name`");
        }
        let mut encoded = json!({
            "type": "d1",
            "name": binding,
            "database_name": database_name,
        });
        if let Some(database_id) = database.get("database_id") {
            let database_id = database_id
                .as_str()
                .filter(|database_id| !database_id.is_empty())
                .ok_or_else(|| anyhow!("d1 binding {binding} has an invalid `database_id`"))?;
            encoded["database_id"] = json!(database_id);
        }
        bindings.push(encoded);
    }
    if !d1_databases.is_empty() {
        // A D1 database is a cell of a runtime-supplied class. Declaring it
        // here is what registers its namespace key and marks it SQLite-backed;
        // it is never a worker export, so it stays out of `ctx.exports`.
        do_classes.push(D1_CLASS.to_string());
        sqlite_classes.push(D1_CLASS.to_string());
    }
    let kv_namespaces = match object.get("kv_namespaces") {
        None => &[][..],
        Some(Value::Array(namespaces)) => namespaces.as_slice(),
        Some(_) => bail!("config `kv_namespaces` must be an array"),
    };
    let mut kv_ids = BTreeSet::new();
    for namespace in kv_namespaces {
        // Every key celld does not model stops the deploy, per the loud-gap
        // rule. `preview_id` is the exception and is accepted below: it selects
        // a different namespace under `wrangler dev`, which celld does not run,
        // so ignoring it costs a developer nothing at deploy time.
        let unsupported = namespace
            .as_object()
            .map(|object| {
                object
                    .keys()
                    .filter(|key| !matches!(key.as_str(), "binding" | "id" | "preview_id"))
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        if let Some(key) = unsupported.first() {
            bail!(
                "kv namespace declares `{key}`, which celld does not model; \
                 celld models `binding`, `id`, and `preview_id`"
            );
        }
        let binding = namespace
            .get("binding")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("kv namespace has no `binding`"))?;
        if !valid_binding(binding) {
            bail!("invalid kv binding name: {binding:?}");
        }
        // `id` is the namespace identity, verbatim, and celld invents no
        // `namespace_name` key beside it. Upstream's `kv_namespaces` carries no
        // human-readable name at all -- only `binding`, `id` and `preview_id` --
        // and celld's accepted configuration is a strict subset of Wrangler's:
        // a key celld accepts and Wrangler diagnoses would make the file
        // unportable, which is the one property the deploy story rests on. A
        // project ported from Cloudflare therefore keeps its hex id and works;
        // a project that was never there writes a readable string.
        let id = namespace.get("id").and_then(Value::as_str).ok_or_else(|| {
            anyhow!(
                "kv binding {binding} has no `id`; celld uses the id as the \
                     namespace identity, so any stable string serves"
            )
        })?;
        if id.is_empty() {
            bail!("kv binding {binding} has an empty `id`");
        }
        // The id becomes a cell name and therefore a path component and an
        // object-store key, so it answers to the same charset fence every cell
        // scope does rather than to a looser one invented here.
        if !celld_logic::cell::valid_cell_scope(id) {
            bail!(
                "kv binding {binding} has an `id` that cannot name a cell: {id:?}; \
                 use ASCII letters, digits, and `_ - . : $`"
            );
        }
        if !kv_ids.insert(id.to_string()) {
            bail!("duplicate kv namespace id: {id:?}");
        }
        bindings.push(json!({
            "type": "kv",
            "name": binding,
            "id": id,
        }));
    }
    if !kv_namespaces.is_empty() {
        // A KV namespace is a cell of a runtime-supplied class, declared here
        // so its namespace key is minted and its cells are SQLite-backed. Like
        // D1's, it is never a worker export and stays out of `ctx.exports`.
        do_classes.push(KV_CLASS.to_string());
        sqlite_classes.push(KV_CLASS.to_string());
    }
    let queues = match object.get("queues") {
        None => None,
        Some(Value::Object(queues)) => Some(queues),
        Some(_) => bail!("config `queues` must be an object"),
    };
    if let Some(key) = queues
        .into_iter()
        .flat_map(|queues| queues.keys())
        .find(|key| !matches!(key.as_str(), "producers" | "consumers"))
    {
        bail!("config `queues` declares `{key}`, which celld does not model");
    }
    let queue_producers = match queues.and_then(|queues| queues.get("producers")) {
        None => &[][..],
        Some(Value::Array(producers)) => producers.as_slice(),
        Some(_) => bail!("config `queues.producers` must be an array"),
    };
    for producer in queue_producers {
        reject_queue_keys(
            producer,
            &["binding", "queue", "delivery_delay"],
            "producer",
        )?;
        let binding = producer
            .get("binding")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("queue producer has no `binding`"))?;
        if !valid_binding(binding) {
            bail!("invalid queue binding name: {binding:?}");
        }
        let queue = queue_name(producer, "producer")?;
        let delivery_delay = optional_queue_u32(producer, "delivery_delay")?.unwrap_or(0);
        if delivery_delay > celld_logic::queue::MAX_DELAY_SECONDS {
            bail!("queue producer delivery_delay must be between 0 and 86400 seconds");
        }
        let mut encoded = json!({
            "type": "queue",
            "name": binding,
            "queue": queue,
        });
        if producer.get("delivery_delay").is_some() {
            encoded["delivery_delay"] = json!(delivery_delay);
        }
        bindings.push(encoded);
    }
    let queue_consumers_raw = match queues.and_then(|queues| queues.get("consumers")) {
        None => &[][..],
        Some(Value::Array(consumers)) => consumers.as_slice(),
        Some(_) => bail!("config `queues.consumers` must be an array"),
    };
    let mut queue_consumers = Vec::new();
    let mut consumed_queues = BTreeSet::new();
    for consumer in queue_consumers_raw {
        if consumer.get("script_name").is_some() {
            bail!("queue consumer declares `script_name`; celld attaches it to the current script");
        }
        reject_queue_keys(
            consumer,
            &[
                "queue",
                "max_batch_size",
                "max_batch_timeout",
                "max_retries",
                "dead_letter_queue",
                "max_concurrency",
                "retry_delay",
            ],
            "consumer",
        )?;
        let queue = queue_name(consumer, "consumer")?.to_string();
        if !consumed_queues.insert(queue.clone()) {
            bail!("duplicate queue consumer: {queue:?}");
        }
        let dead_letter_queue = consumer
            .get("dead_letter_queue")
            .map(|value| {
                let name = value
                    .as_str()
                    .ok_or_else(|| anyhow!("queue consumer dead_letter_queue must be a string"))?;
                validate_queue_name(name, "dead-letter queue")?;
                anyhow::ensure!(
                    name != queue,
                    "a queue cannot use itself as its dead-letter queue"
                );
                Ok::<_, anyhow::Error>(name.to_string())
            })
            .transpose()?;
        let config = QueueConsumerConfig {
            queue,
            max_batch_size: optional_queue_u16(consumer, "max_batch_size")?
                .unwrap_or(celld_logic::queue::DEFAULT_MAX_BATCH_SIZE),
            max_batch_timeout: optional_queue_u16(consumer, "max_batch_timeout")?
                .unwrap_or(celld_logic::queue::DEFAULT_MAX_BATCH_TIMEOUT_SECONDS),
            max_retries: optional_queue_u16(consumer, "max_retries")?
                .unwrap_or(celld_logic::queue::DEFAULT_MAX_RETRIES),
            dead_letter_queue,
            max_concurrency: optional_queue_u16(consumer, "max_concurrency")?,
            retry_delay: optional_queue_u32(consumer, "retry_delay")?,
        };
        celld_logic::queue::validate_config(&celld_logic::queue::QueueConfig {
            max_batch_size: config.max_batch_size,
            max_batch_timeout_seconds: config.max_batch_timeout,
            max_retries: config.max_retries,
            max_concurrency: config.max_concurrency,
            delivery_delay_seconds: 0,
            retry_delay_seconds: config.retry_delay,
        })
        .map_err(anyhow::Error::new)?;
        queue_consumers.push(config);
    }
    if !queue_producers.is_empty() || !queue_consumers.is_empty() {
        if !queue_consumers.is_empty() && main.is_none() {
            bail!("config declares a queue consumer without `main`; a consumer needs a Worker module with a queue handler");
        }
        do_classes.push(QUEUE_CLASS.to_string());
        sqlite_classes.push(QUEUE_CLASS.to_string());
    }
    let workflows = match object.get("workflows") {
        None => &[][..],
        Some(Value::Array(workflows)) => workflows.as_slice(),
        Some(_) => bail!("config `workflows` must be an array"),
    };
    let mut workflow_names = BTreeSet::new();
    for workflow in workflows {
        // Any key celld does not model stops the deploy, per the loud-gap
        // rule: an unread knob (`schedules` is the notable one) must be a
        // refusal, never a workflow that silently lacks the behavior it
        // declares.
        let unsupported = workflow
            .as_object()
            .map(|object| {
                object
                    .keys()
                    .filter(|key| {
                        !matches!(
                            key.as_str(),
                            "name" | "binding" | "class_name" | "script_name"
                        )
                    })
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        if !unsupported.is_empty() {
            bail!(
                "`celld deploy` does not support these workflow keys: {}.\n\
                 celld models `name`, `binding`, `class_name`, and `script_name`; \
                 remove the rest (`schedules` included).",
                unsupported.join(", ")
            );
        }
        let binding = workflow
            .get("binding")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("workflow has no `binding`"))?;
        if !valid_binding(binding) {
            bail!("invalid workflow binding name: {binding:?}");
        }
        let workflow_name = workflow
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("workflow binding {binding} has no `name`"))?;
        if !valid_resource_name(workflow_name) {
            bail!(
                "invalid workflow name {workflow_name:?}: use letters, digits, `-` and `_` \
                 (not starting with `-`), at most 64 characters"
            );
        }
        if !workflow_names.insert(workflow_name.to_string()) {
            bail!("duplicate workflow name: {workflow_name:?}");
        }
        let class_name = workflow
            .get("class_name")
            .and_then(Value::as_str)
            .filter(|class| !class.is_empty())
            .ok_or_else(|| anyhow!("workflow binding {binding} has no `class_name`"))?;
        if is_reserved_class(class_name) {
            bail!(
                "workflow {workflow_name:?} names the reserved class {class_name:?} as its \
                 `class_name`; export a WorkflowEntrypoint subclass of your own"
            );
        }
        if let Some(script) = workflow.get("script_name").and_then(Value::as_str) {
            if script != script_name {
                bail!(
                    "workflow {workflow_name:?} sets `script_name` {script:?}; celld runs a \
                     workflow only in the script that declares it"
                );
            }
        }
        bindings.push(json!({
            "type": "workflow",
            "name": binding,
            "workflow_name": workflow_name,
            "class_name": class_name,
        }));
    }
    if !workflows.is_empty() {
        if main.is_none() {
            bail!("config declares `workflows` without `main`; a workflow needs a Worker module to export its class");
        }
        do_classes.push(workflow_class(&script_name));
        sqlite_classes.push(workflow_class(&script_name));
    }
    let r2_buckets = match object.get("r2_buckets") {
        None => &[][..],
        Some(Value::Array(buckets)) => buckets.as_slice(),
        Some(_) => bail!("config `r2_buckets` must be an array"),
    };
    let mut r2_binding_names = BTreeSet::new();
    let mut r2_bucket_names = BTreeSet::new();
    for bucket in r2_buckets {
        let binding = bucket
            .get("binding")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("r2 bucket has no `binding`"))?;
        if !valid_binding(binding) {
            bail!("invalid r2 binding name: {binding:?}");
        }
        if !r2_binding_names.insert(binding.to_string()) {
            bail!("duplicate r2 binding name: {binding:?}");
        }
        let bucket_name = bucket
            .get("bucket_name")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                anyhow!("r2 binding {binding} has no `bucket_name`; celld uses the name to place the bucket's keys in the fleet bucket")
            })?;
        if !valid_resource_name(bucket_name) {
            bail!(
                "invalid r2 bucket name {bucket_name:?}: use letters, digits, `-` and `_` \
                 (not starting with `-`), at most 64 characters"
            );
        }
        if !r2_bucket_names.insert(bucket_name.to_string()) {
            bail!("two r2 bindings name the same bucket: {bucket_name:?}");
        }
        // Cloudflare scopes a jurisdiction to an account's R2; celld has
        // neither, and silently ignoring it would put the keys somewhere
        // the operator did not ask for.
        if bucket.get("jurisdiction").is_some() {
            bail!("r2 binding {binding} sets `jurisdiction`, which celld does not have");
        }
        bindings.push(json!({
            "type": "r2_bucket",
            "name": binding,
            "bucket_name": bucket_name,
        }));
    }
    // `worker_loaders` is how a Dynamic Workers project asks for a Worker
    // Loader. workerd declares the loaders in a `List(Binding)`, so a config
    // can name more than one, and each one holds its own cache of the Workers
    // it loaded. Two loaders are therefore two cache namespaces and not a
    // duplicate of one namespace, so celld binds every entry. The shared
    // binding-name check below refuses two entries that carry the same name.
    let worker_loaders = match object.get("worker_loaders") {
        None => &[][..],
        Some(Value::Array(loaders)) => loaders.as_slice(),
        Some(_) => bail!("config `worker_loaders` must be an array"),
    };
    for loader in worker_loaders {
        let Value::Object(loader) = loader else {
            bail!("worker loader must be an object with a `binding` name");
        };
        let binding = match loader.get("binding") {
            None => bail!("worker loader has no `binding` name"),
            Some(Value::String(binding)) => binding.as_str(),
            Some(_) => bail!("worker loader `binding` must be a string"),
        };
        if !valid_binding(binding) {
            bail!("invalid worker loader binding name: {binding:?}");
        }
        // Wrangler's worker_loaders entries contain only a binding name.
        // Resource limits and tail Fetchers belong to WorkerCode, because the
        // loader can create Workers with different limits and tail targets.
        // Refuse misplaced options instead of deploying without their effect.
        for key in loader.keys() {
            if key != "binding" {
                match key.as_str() {
                    "limits" => bail!("worker loader {binding} sets `limits`; set limits in WorkerCode or getEntrypoint()"),
                    "tails" => bail!("worker loader {binding} sets `tails`; set tails in WorkerCode"),
                    "allowExperimental" => bail!("worker loader {binding} sets `allowExperimental`, which celld does not support"),
                    _ => bail!("worker loader {binding} sets `{key}`, which is not a supported worker_loaders option"),
                }
            }
        }
        bindings.push(json!({
            "type": "worker_loader",
            "name": binding,
        }));
    }
    let stand_ins = read_stand_ins(object, &mut bindings)?;
    let mut vars = BTreeMap::new();
    match object.get("vars") {
        None => {}
        Some(Value::Object(object)) => {
            for (name, value) in object {
                let value = value
                    .as_str()
                    .ok_or_else(|| anyhow!("var binding {name} must be a string"))?;
                vars.insert(name.as_str(), value);
            }
        }
        Some(_) => bail!("config `vars` must be an object"),
    }
    // An asset-only project has no Worker to hand a variable to, so a
    // `.dev.vars` or `.env` beside it is residue, not a binding the guard below
    // should refuse in the config's name.
    let declared_vars = !vars.is_empty();
    if main.is_some() {
        match overrides {
            VarOverrides::None => {}
            VarOverrides::DevVars(entries) => vars.extend(
                entries
                    .iter()
                    .map(|(name, value)| (name.as_str(), value.as_str())),
            ),
            VarOverrides::DotEnv(entries) => {
                // A config var of the same name is the override the entry
                // exists for; every other binding owns its name.
                let taken = bindings
                    .iter()
                    .filter_map(|binding| binding.get("name").and_then(Value::as_str))
                    .chain(
                        assets
                            .as_ref()
                            .and_then(|assets| assets.config.binding.as_deref()),
                    )
                    .collect::<BTreeSet<_>>();
                for (name, value) in entries {
                    if !valid_binding(name) {
                        note!("warning: skipped the dotenv entry {name:?}, which is not a valid binding name");
                    } else if taken.contains(name.as_str()) {
                        note!("warning: skipped the dotenv entry {name:?}, whose name another binding uses");
                    } else {
                        vars.insert(name, value);
                    }
                }
            }
        }
    }
    for (name, value) in &vars {
        if !valid_binding(name) {
            bail!("invalid var binding name: {name:?}");
        }
        bindings.push(json!({
            "type": "plain_text",
            "name": name,
            "text": value,
        }));
    }
    if main.is_none()
        && (!do_classes.is_empty()
            || !cross_script.is_empty()
            || !sqlite_classes.is_empty()
            || service_count > 0
            || declared_vars
            || !r2_binding_names.is_empty()
            || !worker_loaders.is_empty()
            || stand_ins.secrets > 0
            || stand_ins.services > 0)
    {
        bail!("an asset-only project cannot declare Worker bindings");
    }
    if let Some(binding) = assets
        .as_ref()
        .and_then(|assets| assets.config.binding.as_ref())
    {
        bindings.push(json!({
            "type": "assets",
            "name": binding,
        }));
    }
    // build_env installs every binding into one JavaScript object. Validate
    // that structural invariant once here, after every binding source has
    // contributed, so a new binding kind cannot silently shadow an old one.
    let mut binding_names = BTreeMap::new();
    for binding in &bindings {
        let name = binding.get("name").and_then(Value::as_str).unwrap_or("");
        let kind = binding.get("type").and_then(Value::as_str).unwrap_or("");
        if let Some(previous) = binding_names.insert(name, kind) {
            bail!(
                "binding name {name:?} is declared by both a {previous} and a {kind} \
                 binding; every name in `env` must be unique"
            );
        }
    }
    let mut metadata = Map::new();
    if main.is_some() {
        metadata.insert("main_module".into(), json!("index.js"));
    }
    if let Some(assets) = &assets {
        metadata.insert("assets".into(), assets.raw_metadata.clone());
    }
    if let Some(date) = object.get("compatibility_date") {
        metadata.insert("compatibility_date".into(), date.clone());
    }
    if let Some(flags) = object.get("compatibility_flags") {
        metadata.insert("compatibility_flags".into(), flags.clone());
    }
    metadata.insert("bindings".into(), Value::Array(bindings));
    if !queue_consumers.is_empty() {
        // Include consumer policy in deployment identity. The typed manifest
        // field below is the runtime contract; this copy keeps a settings-only
        // deploy from reusing the previous code-and-bindings version.
        metadata.insert("queue_consumers".into(), json!(queue_consumers));
    }
    if !sqlite_classes.is_empty() {
        metadata.insert(
            "migrations".into(),
            json!({ "new_sqlite_classes": sqlite_classes }),
        );
    }

    let containers = read_containers(object, &do_classes, &sqlite_classes)?;
    Ok(Project {
        script_name,
        no_bundle,
        entry: main,
        bundle,
        assets,
        metadata: Value::Object(metadata),
        do_classes,
        sqlite_classes,
        crons,
        has_workflows: !workflows.is_empty(),
        has_kv: !kv_namespaces.is_empty(),
        has_queues: !queue_producers.is_empty() || !queue_consumers.is_empty(),
        queue_consumers,
        has_r2: !r2_buckets.is_empty(),
        stand_ins,
        containers,
        python,
        binds_other_scripts_objects: !cross_script.is_empty(),
    })
}

/// How many bindings of the Cloudflare services celld does not run a config
/// declares (`read_stand_ins`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct StandIns {
    /// `secrets_store_secrets`: read from the node's secrets backend.
    secrets: usize,
    /// `send_email`, `images`, `browser` and `ai`: bound, rejecting.
    services: usize,
}

/// The keys of an entry that celld models, or the first one it does not.
fn only_keys(entry: &Map<String, Value>, keys: &[&str], what: &str) -> anyhow::Result<()> {
    if let Some(key) = entry.keys().find(|key| !keys.contains(&key.as_str())) {
        bail!("{what} declares `{key}`, which celld does not model; celld models `{}`", keys.join("`, `"));
    }
    Ok(())
}

/// A string field of `entry`, present and not empty.
fn required_string<'a>(entry: &'a Map<String, Value>, key: &str, what: &str) -> anyhow::Result<&'a str> {
    entry
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| anyhow!("{what} has no `{key}` string"))
}

/// The bindings of Cloudflare services a node has no part of, declared as
/// Wrangler declares them, each pushed onto `bindings` as Wrangler's upload
/// metadata spells it, so a Worker written for Cloudflare deploys here as it
/// is:
///
/// - `secrets_store_secrets`: each `{binding, store_id, secret_name}`, read
///   from the node's secrets backend by `secret_name` (secrets.rs). The
///   store id is kept, and a node has one store.
/// - `send_email`, `images`, `browser` and `ai`: bound with workerd's
///   classes, every call rejecting, saying the node has no such service
///   (harness.js).
///
/// Each key celld does not model stops the deploy, per the loud-gap rule.
fn read_stand_ins(object: &Map<String, Value>, bindings: &mut Vec<Value>) -> anyhow::Result<StandIns> {
    let mut counts = StandIns::default();
    let secrets = match object.get("secrets_store_secrets") {
        None => &[][..],
        Some(Value::Array(secrets)) => secrets.as_slice(),
        Some(_) => bail!("config `secrets_store_secrets` must be an array"),
    };
    if secrets.len() > SECRETS_STORE_SECRETS_MAX {
        bail!("config `secrets_store_secrets` binds {} secrets, more than {SECRETS_STORE_SECRETS_MAX}", secrets.len());
    }
    for (index, secret) in secrets.iter().enumerate() {
        let what = format!("config `secrets_store_secrets[{index}]`");
        let Value::Object(secret) = secret else {
            bail!("{what} must be an object");
        };
        only_keys(secret, &["binding", "store_id", "secret_name"], &what)?;
        let binding = required_string(secret, "binding", &what)?;
        if !valid_binding(binding) {
            bail!("invalid secrets store binding name: {binding:?}");
        }
        let store_id = required_string(secret, "store_id", &what)?;
        if store_id.len() > STORE_ID_MAX_BYTES || !store_id.bytes().all(|b| b.is_ascii_graphic()) {
            bail!("{what} `store_id` is at most {STORE_ID_MAX_BYTES} printable ASCII bytes: {store_id:?}");
        }
        let secret_name = required_string(secret, "secret_name", &what)?;
        if !crate::secrets::valid_secret_name(secret_name) {
            bail!(
                "{what} `secret_name` is at most {SECRET_NAME_MAX_BYTES} letters, digits, `-` and `_`: {secret_name:?}"
            );
        }
        bindings.push(json!({
            "type": "secrets_store_secret",
            "name": binding,
            "store_id": store_id,
            "secret_name": secret_name,
        }));
        counts.secrets += 1;
    }
    let emails = match object.get("send_email") {
        None => &[][..],
        Some(Value::Array(emails)) => emails.as_slice(),
        Some(_) => bail!("config `send_email` must be an array"),
    };
    if emails.len() > SEND_EMAIL_BINDINGS_MAX {
        bail!("config `send_email` declares {} bindings, more than {SEND_EMAIL_BINDINGS_MAX}", emails.len());
    }
    for (index, email) in emails.iter().enumerate() {
        let what = format!("config `send_email[{index}]`");
        let Value::Object(email) = email else {
            bail!("{what} must be an object");
        };
        only_keys(
            email,
            &["name", "destination_address", "allowed_destination_addresses", "allowed_sender_addresses"],
            &what,
        )?;
        let name = required_string(email, "name", &what)?;
        if !valid_binding(name) {
            bail!("invalid send_email binding name: {name:?}");
        }
        // The restrictions are kept for the node's mailer (a later change):
        // a node with none sends nothing, so none is in force yet.
        let mut encoded = json!({ "type": "send_email", "name": name });
        if let Some(address) = email.get("destination_address") {
            let address = address.as_str().ok_or_else(|| anyhow!("{what} `destination_address` must be a string"))?;
            encoded["destination_address"] = json!(address);
        }
        for key in ["allowed_destination_addresses", "allowed_sender_addresses"] {
            let Some(list) = email.get(key) else { continue };
            let addresses = list
                .as_array()
                .filter(|list| list.len() <= SEND_EMAIL_ADDRESSES_MAX && list.iter().all(Value::is_string))
                .ok_or_else(|| anyhow!("{what} `{key}` must be a list of at most {SEND_EMAIL_ADDRESSES_MAX} strings"))?;
            encoded[key] = json!(addresses);
        }
        bindings.push(encoded);
        counts.services += 1;
    }
    // One binding each, as Wrangler declares them: `{ "binding": NAME }`.
    for (key, kind) in [("images", "images"), ("browser", "browser"), ("ai", "ai")] {
        let Some(value) = object.get(key) else { continue };
        let what = format!("config `{key}`");
        let Value::Object(entry) = value else {
            bail!("{what} must be an object with a `binding` name");
        };
        only_keys(entry, &["binding"], &what)?;
        let binding = required_string(entry, "binding", &what)?;
        if !valid_binding(binding) {
            bail!("invalid {key} binding name: {binding:?}");
        }
        bindings.push(json!({ "type": kind, "name": binding }));
        counts.services += 1;
    }
    Ok(counts)
}

/// The config's `define` and `rules`, as esbuild arguments.
///
/// Wrangler owns the spelling of both keys, so celld reads them as written
/// rather than inventing a celld-only escape hatch: a project keeps one
/// config, and a later move back to Wrangler bundles the same way.
fn read_bundle_config(object: &Map<String, Value>) -> anyhow::Result<BundleConfig> {
    let mut bundle = BundleConfig::default();
    match object.get("define") {
        None => {}
        Some(Value::Object(entries)) => {
            for (key, value) in entries {
                let Some(value) = value.as_str() else {
                    bail!("config `define` value for {key:?} must be a string");
                };
                // esbuild takes one `--define:KEY=VALUE` argument and splits
                // it at the first `=`. A key carrying `=` would move that
                // split and define a different name than the config names,
                // and a key carrying whitespace or a control character cannot
                // be a JavaScript reference at all.
                if key.is_empty()
                    || key.contains('=')
                    || key.chars().any(|c| c.is_whitespace() || c.is_control())
                {
                    bail!("invalid `define` key: {key:?}");
                }
                bundle.define.insert(key.clone(), value.to_string());
            }
        }
        Some(_) => bail!("config `define` must be an object"),
    }
    let rules = match object.get("rules") {
        None => &[][..],
        Some(Value::Array(rules)) => rules.as_slice(),
        Some(_) => bail!("config `rules` must be an array"),
    };
    for rule in rules {
        let Value::Object(rule) = rule else {
            bail!("module rule must be an object with a `type` and `globs`");
        };
        for key in rule.keys() {
            if !matches!(key.as_str(), "type" | "globs") {
                bail!("module rule sets `{key}`, which celld does not have");
            }
        }
        let Some(rule_type) = rule.get("type").and_then(Value::as_str) else {
            bail!("module rule has no `type` string");
        };
        let loader = match rule_type {
            "Text" => Loader::Text,
            "Data" => Loader::Binary,
            "CompiledWasm" => Loader::Copy,
            other => bail!(
                "module rule type {other:?} is not supported; celld supports \
                 Text, Data, and CompiledWasm"
            ),
        };
        let Some(Value::Array(globs)) = rule.get("globs") else {
            bail!("module rule {rule_type} must have a `globs` array");
        };
        if globs.is_empty() {
            bail!("module rule {rule_type} has no globs");
        }
        for glob in globs {
            let Some(glob) = glob.as_str() else {
                bail!("module rule glob must be a string");
            };
            let extension = rule_extension(glob)?;
            // Two rules that claim one extension have no single answer, and
            // picking either silently loads half the files the config lists
            // the wrong way.
            if let Some(previous) = bundle.loaders.insert(extension.clone(), loader) {
                if previous != loader {
                    bail!(
                        "two module rules claim {extension:?}: {} and {}",
                        previous.rule_type(),
                        loader.rule_type()
                    );
                }
            }
        }
    }
    Ok(bundle)
}

/// The file extension a Wrangler module glob selects.
///
/// esbuild chooses a loader by extension, and Wrangler chooses one by glob, so
/// only a glob that is exactly an extension match crosses that gap. celld
/// refuses every other glob rather than load a different set of files than the
/// config asks for.
fn rule_extension(glob: &str) -> anyhow::Result<String> {
    let extension = glob
        .strip_prefix("**/*")
        .or_else(|| glob.strip_prefix('*'))
        .filter(|extension| {
            extension.strip_prefix('.').is_some_and(|name| {
                !name.is_empty() && !name.contains(['*', '?', '.', '/', '\\', '[', '{'])
            })
        })
        .ok_or_else(|| {
            anyhow!(
                "module rule glob {glob:?} is not an extension match; celld \
                 supports a glob of the form `**/*.ext`"
            )
        })?;
    Ok(extension.to_string())
}

/// The config's `containers[]`. Each entry attaches a container to one
/// SQLite-backed Durable Object class of this Worker, which is what
/// Cloudflare requires too.
fn read_containers(
    object: &Map<String, Value>,
    do_classes: &[String],
    sqlite_classes: &[String],
) -> anyhow::Result<Vec<ContainerDecl>> {
    let Some(value) = object.get("containers") else {
        return Ok(Vec::new());
    };
    let entries = value
        .as_array()
        .ok_or_else(|| anyhow!("config `containers` must be an array"))?;
    let mut declared: Vec<ContainerDecl> = Vec::new();
    for (index, entry) in entries.iter().enumerate() {
        let entry = entry
            .as_object()
            .ok_or_else(|| anyhow!("config `containers[{index}]` must be an object"))?;
        if let Some(key) = entry.keys().find(|key| {
            !matches!(
                key.as_str(),
                "class_name"
                    | "image"
                    | "images"
                    | "scheduling_policy"
                    | "name"
                    | "instance_type"
                    | "max_instances"
                    | "runtime"
            )
        }) {
            bail!("config `containers[{index}]` declares `{key}`, which celld does not model");
        }
        let class_name = entry
            .get("class_name")
            .and_then(Value::as_str)
            .filter(|class| !class.is_empty())
            .ok_or_else(|| anyhow!("config `containers[{index}].class_name` must be a string"))?;
        if !do_classes.iter().any(|class| class == class_name) {
            bail!(
                "config `containers[{index}].class_name` {class_name:?} is not a Durable Object \
                 class of this Worker; declare it in `durable_objects.bindings`"
            );
        }
        if !sqlite_classes.iter().any(|class| class == class_name) {
            bail!(
                "config `containers[{index}].class_name` {class_name:?} must be SQLite-backed; \
                 add it to `migrations[].new_sqlite_classes`"
            );
        }
        if declared.iter().any(|decl| decl.class_name == class_name) {
            bail!("config `containers` names class {class_name:?} twice");
        }
        let image = entry
            .get("image")
            .map(|value| {
                value
                    .as_str()
                    .filter(|image| !image.is_empty())
                    .map(str::to_string)
                    .ok_or_else(|| anyhow!("config `containers[{index}].image` must be a string"))
            })
            .transpose()?;
        let scheduling_policy = entry
            .get("scheduling_policy")
            .map(|value| match value.as_str() {
                Some(policy @ ("default" | "durable_object")) => Ok(policy.to_string()),
                _ => Err(anyhow!(
                    "config `containers[{index}].scheduling_policy` must be \"default\" or \"durable_object\""
                )),
            })
            .transpose()?;
        let images = match entry.get("images") {
            None => BTreeMap::new(),
            Some(value) => read_images(value, index)?,
        };
        if scheduling_policy.as_deref() == Some("durable_object") {
            if images.is_empty() {
                bail!(
                    "config `containers[{index}]` has the durable_object scheduling policy and no \
                     `images` for its Durable Objects to start"
                );
            }
        } else if image.is_none() {
            bail!("config `containers[{index}].image` must be a string");
        }
        let name = entry
            .get("name")
            .map(|value| {
                value
                    .as_str()
                    .map(str::to_string)
                    .ok_or_else(|| anyhow!("config `containers[{index}].name` must be a string"))
            })
            .transpose()?;
        let instance_type = entry
            .get("instance_type")
            .map(|value| {
                let name = value.as_str().ok_or_else(|| {
                    anyhow!("config `containers[{index}].instance_type` must be a string")
                })?;
                if crate::container::instance_resources(name).is_none() {
                    bail!(
                        "config `containers[{index}].instance_type` {name:?} is not an instance type"
                    );
                }
                Ok(name.to_string())
            })
            .transpose()?;
        let max_instances = entry
            .get("max_instances")
            .map(|value| {
                value.as_u64().ok_or_else(|| {
                    anyhow!(
                        "config `containers[{index}].max_instances` must be a non-negative integer"
                    )
                })
            })
            .transpose()?;
        let runtime = entry
            .get("runtime")
            .map(|value| {
                value
                    .as_str()
                    .filter(|runtime| !runtime.is_empty())
                    .map(str::to_string)
                    .ok_or_else(|| {
                        anyhow!(
                            "config `containers[{index}].runtime` must be a non-empty string, \
                             the name of an OCI runtime the node's daemon has, such as `runsc`"
                        )
                    })
            })
            .transpose()?;
        declared.push(ContainerDecl {
            class_name: class_name.to_string(),
            image,
            images,
            scheduling_policy,
            name,
            instance_type,
            max_instances,
            runtime,
        });
    }
    Ok(declared)
}

/// `containers[].images`: names to a Dockerfile or a reference each.
fn read_images(value: &Value, index: usize) -> anyhow::Result<BTreeMap<String, ImageDecl>> {
    let object = value
        .as_object()
        .ok_or_else(|| anyhow!("config `containers[{index}].images` must be an object"))?;
    let mut images = BTreeMap::new();
    for (name, entry) in object {
        let at = format!("config `containers[{index}].images.{name}`");
        if name.is_empty() {
            bail!("config `containers[{index}].images` names an image with an empty name");
        }
        let entry = entry
            .as_object()
            .ok_or_else(|| anyhow!("{at} must be an object"))?;
        if let Some(key) = entry.keys().find(|key| {
            !matches!(
                key.as_str(),
                "dockerfile" | "image" | "build_context" | "build_vars"
            )
        }) {
            bail!("{at} declares `{key}`, which celld does not model");
        }
        let text = |key: &str| -> anyhow::Result<Option<String>> {
            entry
                .get(key)
                .map(|value| {
                    value
                        .as_str()
                        .filter(|text| !text.is_empty())
                        .map(str::to_string)
                        .ok_or_else(|| anyhow!("{at}.{key} must be a non-empty string"))
                })
                .transpose()
        };
        let (dockerfile, image) = (text("dockerfile")?, text("image")?);
        if dockerfile.is_some() == image.is_some() {
            bail!("{at} names one of `dockerfile` and `image`");
        }
        let build_context = text("build_context")?;
        let mut build_vars = BTreeMap::new();
        if let Some(vars) = entry.get("build_vars") {
            let vars = vars
                .as_object()
                .ok_or_else(|| anyhow!("{at}.build_vars must be an object of strings"))?;
            for (key, value) in vars {
                let value = value
                    .as_str()
                    .ok_or_else(|| anyhow!("{at}.build_vars.{key} must be a string"))?;
                build_vars.insert(key.clone(), value.to_string());
            }
        }
        if image.is_some() && (build_context.is_some() || !build_vars.is_empty()) {
            bail!("{at} builds nothing from an `image`; `build_context` and `build_vars` go with a `dockerfile`");
        }
        images.insert(
            name.clone(),
            ImageDecl {
                dockerfile,
                image,
                build_context,
                build_vars,
            },
        );
    }
    Ok(images)
}

fn reject_queue_keys(value: &Value, accepted: &[&str], kind: &str) -> anyhow::Result<()> {
    let object = value
        .as_object()
        .ok_or_else(|| anyhow!("queue {kind} must be an object"))?;
    if let Some(key) = object.keys().find(|key| !accepted.contains(&key.as_str())) {
        bail!("queue {kind} declares `{key}`, which celld does not model");
    }
    Ok(())
}

fn queue_name<'a>(value: &'a Value, kind: &str) -> anyhow::Result<&'a str> {
    let name = value
        .get("queue")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("queue {kind} has no `queue` name"))?;
    validate_queue_name(name, kind)?;
    Ok(name)
}

fn validate_queue_name(name: &str, kind: &str) -> anyhow::Result<()> {
    anyhow::ensure!(!name.is_empty(), "queue {kind} has an empty queue name");
    anyhow::ensure!(
        celld_logic::cell::valid_cell_scope(name),
        "queue {kind} has a name that cannot name a cell: {name:?}; use ASCII letters, digits, and `_ - . : $`"
    );
    Ok(())
}

fn optional_queue_u64(value: &Value, field: &str) -> anyhow::Result<Option<u64>> {
    value
        .get(field)
        .map(|value| {
            value
                .as_u64()
                .ok_or_else(|| anyhow!("queue {field} must be a non-negative integer"))
        })
        .transpose()
}

fn optional_queue_u16(value: &Value, field: &str) -> anyhow::Result<Option<u16>> {
    optional_queue_u64(value, field)?
        .map(|value| {
            u16::try_from(value).map_err(|_| anyhow!("queue {field} is too large: {value}"))
        })
        .transpose()
}

fn optional_queue_u32(value: &Value, field: &str) -> anyhow::Result<Option<u32>> {
    optional_queue_u64(value, field)?
        .map(|value| {
            u32::try_from(value).map_err(|_| anyhow!("queue {field} is too large: {value}"))
        })
        .transpose()
}

/// The upstream workflow-name rule (`^[a-zA-Z0-9_][a-zA-Z0-9-_]*$`, at most 64
/// characters). Instance ids follow the same rule; the harness validates those
/// because they arrive at run time, not at deploy. An R2 `bucket_name` takes
/// the same rule for a second reason: the name becomes a key prefix inside the
/// fleet bucket, and this rule is what keeps it a single path segment, so a
/// binding cannot address the fleet's own deployment, cell, or lease keys.
pub(crate) fn valid_resource_name(name: &str) -> bool {
    name.len() <= 64
        && name
            .chars()
            .next()
            .is_some_and(|first| first == '_' || first.is_ascii_alphanumeric())
        && name
            .chars()
            .skip(1)
            .all(|value| value == '_' || value == '-' || value.is_ascii_alphanumeric())
}

/// The Wrangler-compatible Worker name that is safe in every place where
/// celld reuses it. Checking only the generated Workflow class would leave
/// deployment keys and operator output with a different accepted language.
fn valid_script_name(name: &str) -> bool {
    name.len() <= MAX_SCRIPT_NAME_BYTES
        && name
            .bytes()
            .next()
            .is_some_and(|first| first.is_ascii_lowercase() || first.is_ascii_digit())
        && name
            .bytes()
            .last()
            .is_some_and(|last| last.is_ascii_lowercase() || last.is_ascii_digit())
        && name
            .bytes()
            .all(|value| value.is_ascii_lowercase() || value.is_ascii_digit() || value == b'-')
}

/// `triggers.crons`, validated here so a malformed expression stops the deploy
/// the developer is watching instead of an activation an hour later. Wrangler
/// accepts `triggers` with other keys we do not model; only `crons` is read.
fn read_crons(project: &Map<String, Value>) -> anyhow::Result<Vec<String>> {
    let Some(value) = project.get("triggers") else {
        return Ok(Vec::new());
    };
    let triggers = value
        .as_object()
        .ok_or_else(|| anyhow!("config `triggers` must be an object"))?;
    let Some(value) = triggers.get("crons") else {
        return Ok(Vec::new());
    };
    let entries = value
        .as_array()
        .ok_or_else(|| anyhow!("config `triggers.crons` must be an array of strings"))?;
    let mut crons = Vec::new();
    for entry in entries {
        let expression = entry
            .as_str()
            .ok_or_else(|| anyhow!("config `triggers.crons` must be an array of strings"))?;
        celld_logic::cron::parse(expression).map_err(|error| anyhow!("{error}"))?;
        crons.push(expression.trim().to_string());
    }
    Ok(crons)
}

fn read_sqlite_classes(project: &Map<String, Value>) -> anyhow::Result<Vec<String>> {
    let Some(value) = project.get("migrations") else {
        return Ok(Vec::new());
    };
    let migrations = value
        .as_array()
        .ok_or_else(|| anyhow!("config `migrations` must be an array"))?;
    let mut tags = BTreeSet::new();
    let mut classes = BTreeSet::new();
    let mut result = Vec::new();
    for (index, migration) in migrations.iter().enumerate() {
        let migration = migration
            .as_object()
            .ok_or_else(|| anyhow!("config `migrations[{index}]` must be an object"))?;
        let unsupported = migration
            .keys()
            .filter(|key| !matches!(key.as_str(), "tag" | "new_sqlite_classes"))
            .cloned()
            .collect::<Vec<_>>();
        if !unsupported.is_empty() {
            bail!(
                "`celld deploy` does not support these migration keys: {}.\n\
                 Class rename, delete, transfer, and non-SQLite migration semantics need an explicit persisted-state contract before deployment.",
                unsupported.join(", ")
            );
        }
        let tag = migration
            .get("tag")
            .and_then(Value::as_str)
            .filter(|tag| !tag.is_empty())
            .ok_or_else(|| {
                anyhow!("config `migrations[{index}].tag` must be a non-empty string")
            })?;
        if !tags.insert(tag.to_string()) {
            bail!("config has duplicate migration tag {tag:?}");
        }
        let Some(value) = migration.get("new_sqlite_classes") else {
            continue;
        };
        let new_classes = value.as_array().ok_or_else(|| {
            anyhow!("config `migrations[{index}].new_sqlite_classes` must be an array")
        })?;
        for (class_index, class) in new_classes.iter().enumerate() {
            let class = class.as_str().filter(|class| !class.is_empty()).ok_or_else(|| {
                anyhow!(
                    "config `migrations[{index}].new_sqlite_classes[{class_index}]` must be a non-empty string"
                )
            })?;
            if !classes.insert(class.to_string()) {
                bail!("SQLite class {class:?} is introduced by more than one migration");
            }
            result.push(class.to_string());
        }
    }
    Ok(result)
}

fn read_asset_project(
    value: &Value,
    root: &Path,
    project: &Map<String, Value>,
) -> anyhow::Result<ProjectAssets> {
    let object = value
        .as_object()
        .ok_or_else(|| anyhow!("config `assets` must be an object"))?;
    let supported = [
        "directory",
        "binding",
        "html_handling",
        "not_found_handling",
        "run_worker_first",
    ];
    let unsupported = object
        .keys()
        .filter(|key| !supported.contains(&key.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    if !unsupported.is_empty() {
        bail!(
            "`celld deploy` does not support these assets keys: {}",
            unsupported.join(", ")
        );
    }
    let directory = object
        .get("directory")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("config `assets.directory` must be a string"))?;
    let directory = project_relative_path(directory, "assets.directory")?;
    let directory = root.join(directory);
    let metadata = std::fs::symlink_metadata(&directory)
        .with_context(|| format!("inspect asset directory {}", directory.display()))?;
    if metadata.file_type().is_symlink() || !metadata.file_type().is_dir() {
        bail!(
            "asset directory {} is not a regular directory",
            directory.display()
        );
    }

    let binding = object
        .get("binding")
        .map(|value| {
            value
                .as_str()
                .ok_or_else(|| anyhow!("config `assets.binding` must be a string"))
                .and_then(|binding| {
                    if valid_binding(binding) {
                        Ok(binding.to_string())
                    } else {
                        bail!("invalid asset binding name: {binding:?}")
                    }
                })
        })
        .transpose()?;
    let html_handling = optional_asset_mode(
        object,
        "html_handling",
        "auto-trailing-slash",
        &[
            "auto-trailing-slash",
            "force-trailing-slash",
            "drop-trailing-slash",
            "none",
        ],
    )?;
    let not_found_handling = optional_asset_mode(
        object,
        "not_found_handling",
        "none",
        &["none", "single-page-application", "404-page"],
    )?;
    let run_worker_first = object
        .get("run_worker_first")
        .map(|value| {
            serde_json::from_value::<RunWorkerFirst>(value.clone())
                .context("config `assets.run_worker_first` must be a boolean or route list")
        })
        .transpose()?
        .unwrap_or_default();
    validate_worker_first(&run_worker_first)?;

    let headers = read_asset_directive(&directory, "_headers")?;
    let redirects = read_asset_directive(&directory, "_redirects")?;
    let compatibility_date = project
        .get("compatibility_date")
        .map(|value| {
            value
                .as_str()
                .map(str::to_string)
                .ok_or_else(|| anyhow!("config `compatibility_date` must be a string"))
        })
        .transpose()?;
    let compatibility_flags = project
        .get("compatibility_flags")
        .map(|value| {
            value
                .as_array()
                .ok_or_else(|| anyhow!("config `compatibility_flags` must be an array"))?
                .iter()
                .map(|flag| {
                    flag.as_str()
                        .map(str::to_string)
                        .ok_or_else(|| anyhow!("compatibility flags must be strings"))
                })
                .collect::<anyhow::Result<Vec<_>>>()
        })
        .transpose()?
        .unwrap_or_default();

    // Retain the Wrangler-shaped upload metadata as well as the normalized
    // index config. Defaults and compatibility settings belong in the index;
    // upload metadata includes only the values Wrangler would send.
    let mut upload_config = Map::new();
    for key in ["html_handling", "not_found_handling", "run_worker_first"] {
        if let Some(value) = object.get(key) {
            upload_config.insert(key.to_string(), value.clone());
        }
    }
    if let Some(headers) = &headers {
        upload_config.insert("_headers".to_string(), Value::String(headers.clone()));
    }
    if let Some(redirects) = &redirects {
        upload_config.insert("_redirects".to_string(), Value::String(redirects.clone()));
    }

    Ok(ProjectAssets {
        directory,
        config: AssetConfig {
            binding,
            html_handling: Some(html_handling),
            not_found_handling: Some(not_found_handling),
            run_worker_first,
            headers,
            redirects,
            compatibility_date,
            compatibility_flags,
        },
        raw_metadata: json!({ "config": Value::Object(upload_config) }),
    })
}

fn project_relative_path(value: &str, key: &str) -> anyhow::Result<String> {
    let value = value.strip_prefix("./").unwrap_or(value);
    let path = Path::new(value);
    if value.is_empty()
        || path
            .components()
            .any(|component| !matches!(component, std::path::Component::Normal(_)))
    {
        bail!("config `{key}` must be a path inside the project");
    }
    Ok(value.to_string())
}

fn optional_asset_mode(
    object: &Map<String, Value>,
    key: &str,
    default: &str,
    supported: &[&str],
) -> anyhow::Result<String> {
    let value = match object.get(key) {
        Some(value) => value
            .as_str()
            .ok_or_else(|| anyhow!("config `assets.{key}` must be a string"))?,
        None => default,
    };
    if !supported.contains(&value) {
        bail!("unsupported assets.{key} value: {value:?}");
    }
    Ok(value.to_string())
}

fn valid_binding(binding: &str) -> bool {
    binding.len() <= 128
        && binding
            .chars()
            .next()
            .is_some_and(|value| value == '_' || value == '$' || value.is_ascii_alphabetic())
        && binding
            .chars()
            .skip(1)
            .all(|value| value == '_' || value == '$' || value.is_ascii_alphanumeric())
}

fn validate_worker_first(value: &RunWorkerFirst) -> anyhow::Result<()> {
    let RunWorkerFirst::Routes(routes) = value else {
        return Ok(());
    };
    if routes.is_empty() || routes.len() > 100 {
        bail!("asset worker-first routes must contain between 1 and 100 rules");
    }
    let mut positive = false;
    let mut seen = std::collections::HashSet::new();
    for route in routes {
        if route.is_empty()
            || route.len() > 100
            || route.contains(['\\', '\0'])
            || (!route.starts_with('/') && !route.starts_with("!/"))
            || !seen.insert(route)
        {
            bail!("invalid asset worker-first route: {route:?}");
        }
        positive |= route.starts_with('/');
    }
    if !positive {
        bail!("asset worker-first routes require a positive rule");
    }
    Ok(())
}

fn read_asset_directive(directory: &Path, name: &str) -> anyhow::Result<Option<String>> {
    let path = directory.join(name);
    let metadata = match std::fs::symlink_metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).with_context(|| format!("inspect {}", path.display())),
    };
    if metadata.file_type().is_symlink() || !metadata.file_type().is_file() {
        bail!("asset directive {} is not a regular file", path.display());
    }
    if metadata.len() > MAX_ASSET_DIRECTIVE_BYTES {
        bail!("asset directive {} exceeds 100 KiB", path.display());
    }
    let contents =
        std::fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))?;
    if contents.len() as u64 > MAX_ASSET_DIRECTIVE_BYTES {
        bail!("asset directive {} exceeds 100 KiB", path.display());
    }
    Ok(Some(contents))
}

fn build_assets(project: &ProjectAssets) -> anyhow::Result<BuiltAssets> {
    let max_file_bytes = crate::env_vars::max_asset_file_bytes()?;
    let mut files = Vec::new();
    collect_asset_files(&project.directory, "", &mut files)?;
    files.sort_by(|left, right| left.0.cmp(&right.0));
    if files.len() > MAX_ASSET_FILES {
        bail!("asset directory exceeds the {MAX_ASSET_FILES}-file limit");
    }

    let mut entries = BTreeMap::new();
    let mut blobs = BTreeMap::new();
    let mut total_bytes = 0_u64;
    for (relative, path) in files {
        let metadata =
            std::fs::metadata(&path).with_context(|| format!("inspect {}", path.display()))?;
        let asset_path = format!("/{relative}");
        crate::assets::validate_asset_file_size(&asset_path, metadata.len(), max_file_bytes)?;
        total_bytes = total_bytes
            .checked_add(metadata.len())
            .context("asset byte count overflow")?;
        if total_bytes > MAX_ASSET_BYTES {
            bail!("asset directory exceeds the 1 GiB deployment limit");
        }
        let body = std::fs::read(&path).with_context(|| format!("read {}", path.display()))?;
        if body.len() as u64 != metadata.len() {
            bail!("asset changed while being read: {}", path.display());
        }
        let sha256 = format!("{:x}", Sha256::digest(&body));
        blobs.entry(sha256.clone()).or_insert(body);
        entries.insert(
            asset_path,
            AssetEntry {
                sha256,
                bytes: metadata.len(),
                content_type: asset_content_type(&path).map(str::to_string),
            },
        );
    }
    let file_count = u32::try_from(entries.len()).context("asset file count overflow")?;
    let index = serde_json::to_vec(&AssetIndex {
        schema_version: 1,
        entries,
        config: project.config.clone(),
    })?;
    Ok(BuiltAssets {
        index,
        blobs,
        file_count,
        total_bytes,
    })
}

fn collect_asset_files(
    directory: &Path,
    relative: &str,
    files: &mut Vec<(String, PathBuf)>,
) -> anyhow::Result<()> {
    let mut entries = std::fs::read_dir(directory)
        .with_context(|| format!("read asset directory {}", directory.display()))?
        .collect::<Result<Vec<_>, _>>()?;
    entries.sort_by_key(std::fs::DirEntry::file_name);
    for entry in entries {
        let name = entry.file_name().into_string().map_err(|_| {
            anyhow!(
                "asset path contains a non-UTF-8 name under {}",
                directory.display()
            )
        })?;
        if relative.is_empty() && name == ".assetsignore" {
            bail!(
                "{} is not supported by `celld deploy`; remove it or deploy with Wrangler",
                entry.path().display()
            );
        }
        if relative.is_empty() && (name == "_worker.js" || name.starts_with("_worker.js/")) {
            bail!(
                "refusing to publish reserved Worker source as an asset: {}",
                entry.path().display()
            );
        }
        if relative.is_empty() && matches!(name.as_str(), "_headers" | "_redirects") {
            continue;
        }
        if name.contains(['\\', '\0']) {
            bail!("invalid asset path component: {name:?}");
        }
        let child_relative = if relative.is_empty() {
            name
        } else {
            format!("{relative}/{name}")
        };
        if child_relative.len() + 1 > 1024 {
            bail!("asset path exceeds 1024 bytes: /{child_relative}");
        }
        let asset_path = format!("/{child_relative}");
        if !crate::assets::is_canonical_asset_path(&asset_path) {
            bail!("asset path is not canonical: {asset_path:?}");
        }
        let file_type = entry
            .file_type()
            .with_context(|| format!("inspect asset {}", entry.path().display()))?;
        if file_type.is_symlink() {
            bail!(
                "asset tree contains a symbolic link: {}",
                entry.path().display()
            );
        } else if file_type.is_dir() {
            collect_asset_files(&entry.path(), &child_relative, files)?;
        } else if file_type.is_file() {
            files.push((child_relative, entry.path()));
        } else {
            bail!(
                "asset tree contains a special file: {}",
                entry.path().display()
            );
        }
    }
    Ok(())
}

fn asset_content_type(path: &Path) -> Option<&'static str> {
    let extension = path.extension()?.to_str()?.to_ascii_lowercase();
    Some(match extension.as_str() {
        "html" | "htm" => "text/html; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "js" | "mjs" | "cjs" => "text/javascript; charset=utf-8",
        "json" | "map" => "application/json; charset=utf-8",
        "txt" => "text/plain; charset=utf-8",
        "xml" => "application/xml; charset=utf-8",
        "svg" => "image/svg+xml",
        "webmanifest" => "application/manifest+json; charset=utf-8",
        "wasm" => "application/wasm",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "avif" => "image/avif",
        "ico" => "image/x-icon",
        "pdf" => "application/pdf",
        "woff" => "font/woff",
        "woff2" => "font/woff2",
        "ttf" => "font/ttf",
        "otf" => "font/otf",
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "ogg" => "audio/ogg",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        "zip" => "application/zip",
        "gz" => "application/gzip",
        "br" => "application/octet-stream",
        _ => return None,
    })
}

/// The entry module and wasm files, keyed by their deployed module names.
struct BundleOutput {
    bundle: Vec<u8>,
    wasm: Vec<(String, Vec<u8>)>,
}

/// Wrangler's default unbundled WASM rule discovers `**/*.wasm` and
/// `**/*.wasm?module` below the entry directory. Discover files rather than
/// parsing JavaScript or running esbuild: the caller's toolchain owns the
/// source and its import spellings.
fn collect_unbundled_wasm(
    directory: &Path,
    relative: &str,
    entry_path: &Path,
    wasm: &mut Vec<(String, Vec<u8>)>,
) -> anyhow::Result<()> {
    for entry in std::fs::read_dir(directory)
        .with_context(|| format!("read wasm directory {}", directory.display()))?
    {
        let entry = entry?;
        let file_type = entry.file_type()?;
        let path = entry.path();
        // The entry already occupies the main-module slot. If it has a WASM
        // suffix, collecting it again creates two modules from one file.
        if path == entry_path {
            continue;
        }
        let is_wasm = path
            .extension()
            .is_some_and(|extension| extension == "wasm")
            || path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with(".wasm?module"));
        // Never follow directory symlinks or read special files. Unrelated
        // files do not participate in module discovery.
        if !file_type.is_dir() && !is_wasm {
            continue;
        }
        let name = entry.file_name().into_string().map_err(|_| {
            anyhow!(
                "wasm path contains a non-UTF-8 name under {}",
                directory.display()
            )
        })?;
        // Wrangler excludes its state tree. The other exclusions prevent a
        // project-root entry from turning repository or celld state into an
        // application module when celld performs the same recursive scan.
        if file_type.is_dir() && matches!(name.as_str(), ".git" | ".celld" | ".wrangler") {
            continue;
        }
        if name.contains(['\\', '\0']) {
            bail!("invalid wasm path component: {name:?}");
        }
        let name = if relative.is_empty() {
            name
        } else {
            format!("{relative}/{name}")
        };
        if file_type.is_dir() {
            collect_unbundled_wasm(&path, &name, entry_path, wasm)?;
        } else if file_type.is_file() {
            let bytes = std::fs::read(&path)
                .with_context(|| format!("read wasm module {}", path.display()))?;
            wasm.push((name, bytes));
        } else {
            bail!("wasm module {} is not a regular file", path.display());
        }
    }
    Ok(())
}

fn run_esbuild(root: &Path, entry: &str, config: &BundleConfig) -> anyhow::Result<BundleOutput> {
    // node: builtins stay external. Wrangler polyfills them with unenv; celld
    // implements the workerd `nodejs_compat` subset itself, so the runtime
    // provides them.
    let binary = std::env::var("CELLD_ESBUILD").unwrap_or_else(|_| "esbuild".to_string());
    let outdir = tempfile::tempdir().context("create esbuild output directory")?;
    // esbuild leaves an external builtin from a CommonJS dependency behind
    // its synchronous __require helper. Workerd's Wrangler plugin rewrites
    // that call to an ESM import, but the esbuild CLI has no equivalent
    // plugin hook. Give only this generated bundle a lexical bridge to the
    // same builtin table. A runtime global would make require visible to raw
    // ESM Workers, which Workerd does not do.
    let commonjs_builtin_bridge = r#"var require = (id) => {
  const name = String(id);
  const builtin = process.getBuiltinModule(name);
  if (builtin === undefined) {
    const error = new Error(`Cannot find module '${name}'`);
    error.code = "MODULE_NOT_FOUND";
    throw error;
  }
  return builtin;
};"#;
    let output =
        Command::new(&binary)
            .current_dir(root)
            .arg(entry)
            .arg("--bundle")
            .arg("--format=esm")
            .arg("--platform=browser")
            .arg("--target=es2024")
            .arg("--conditions=workerd,worker,browser")
            .arg(format!("--banner:js={commonjs_builtin_bridge}"))
            .arg("--external:node:*")
            .arg("--external:cloudflare:*")
            .args(
                crate::js::BARE_NODE_BUILTINS
                    .iter()
                    .map(|specifier| format!("--external:{specifier}")),
            )
            .args(config.loaders.iter().map(|(extension, loader)| {
                format!("--loader:{extension}={}", loader.esbuild_name())
            }))
            .args(
                config
                    .define
                    .iter()
                    .map(|(key, value)| format!("--define:{key}={value}")),
            )
            .arg(format!("--outdir={}", outdir.path().display()))
            .arg("--entry-names=index")
            .output()
            .map_err(|error| {
                if error.kind() == std::io::ErrorKind::NotFound {
                    anyhow!(
                        "esbuild not found ({binary}).\n\
                     `celld deploy` bundles with esbuild; install it and retry,\n\
                     or set CELLD_ESBUILD to its path."
                    )
                } else {
                    anyhow!("run esbuild: {error}")
                }
            })?;
    if !output.status.success() {
        bail!(
            "esbuild failed:\n{}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    let bundle =
        std::fs::read(outdir.path().join("index.js")).context("read esbuild output bundle")?;
    // The copied files land beside the bundle; each becomes its own deployed
    // module under the name the rewritten imports use. Only the `copy` loader
    // emits a sibling — `text` and `binary` put the file inside the bundle —
    // so the emitted set follows the same extension map the run used. It must
    // follow that map and not a fixed `.wasm` test: a config that gives
    // `.wasm` a different rule emits no wasm, and a `CompiledWasm` rule on
    // another extension emits one under that extension.
    let copied: BTreeSet<&str> = config
        .loaders
        .iter()
        .filter(|(_, loader)| **loader == Loader::Copy)
        .map(|(extension, _)| extension.as_str())
        .collect();
    let mut wasm = Vec::new();
    for dirent in std::fs::read_dir(outdir.path()).context("read esbuild output directory")? {
        let path = dirent?.path();
        let is_copied = path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| {
                // The bundle already holds the main-module slot. A rule that
                // claims `.js` would otherwise deploy it a second time.
                name != "index.js" && copied.iter().any(|extension| name.ends_with(extension))
            });
        if is_copied {
            let name = path
                .file_name()
                .expect("read_dir entries have a file name")
                .to_string_lossy()
                .into_owned();
            let bytes = std::fs::read(&path)
                .with_context(|| format!("read wasm module {}", path.display()))?;
            wasm.push((name, bytes));
        }
    }
    // read_dir order is platform-defined; the deployment version hashes the
    // module list, so keep it stable.
    wasm.sort();
    Ok(BundleOutput { bundle, wasm })
}

/// Minimal JSONC support: line and block comments, and trailing commas.
/// String contents are preserved verbatim.
fn strip_jsonc(source: &str) -> String {
    let mut out = String::with_capacity(source.len());
    let mut chars = source.chars().peekable();
    let mut in_string = false;
    let mut escaped = false;
    while let Some(c) = chars.next() {
        if in_string {
            out.push(c);
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_string = false;
            }
            continue;
        }
        match c {
            '"' => {
                in_string = true;
                out.push(c);
            }
            '/' if chars.peek() == Some(&'/') => {
                for c in chars.by_ref() {
                    if c == '\n' {
                        out.push('\n');
                        break;
                    }
                }
            }
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                let mut previous = '\0';
                for c in chars.by_ref() {
                    if previous == '*' && c == '/' {
                        break;
                    }
                    previous = c;
                }
            }
            '}' | ']' => {
                // The comma this closes is trailing; drop it, keep the layout.
                let trimmed = out.trim_end().len();
                if out[..trimmed].ends_with(',') {
                    out.remove(trimmed - 1);
                }
                out.push(c);
            }
            _ => out.push(c),
        }
    }
    out
}

#[cfg(all(test, celld_internal_tests))]
mod deploy_contract {
    include!(env!("CELLD_INTERNAL_DEPLOY_TESTS"));
}

// fork: the bindings of services a node does not run, read as Wrangler
// declares them.
#[cfg(test)]
mod preloaded_image_tests {
    use super::*;

    fn spec(images: &[(&str, &str)]) -> crate::container::ContainerSpec {
        serde_json::from_value(json!({
            "class_name": "Computer",
            "images": images.iter().map(|(n, i)| (n.to_string(), i.to_string())).collect::<BTreeMap<_, _>>(),
            "scheduling_policy": "durable_object",
        }))
        .expect("a container spec")
    }

    // A deploy from a machine with no Docker CLI (a home in a sandbox) names
    // an image by its content key: it saves none, since the image's builder
    // loaded it into the engines. A built image is still saved, once.
    #[test]
    fn a_content_key_is_never_saved() {
        let key = format!("celld-image:{}", "a".repeat(64));
        let built = format!("celld-image:{}", "b".repeat(64));
        let specs = [spec(&[("hermes", &key), ("stub", &built)]), spec(&[("again", &built)])];
        let preloaded: BTreeSet<String> = [key.clone()].into_iter().collect();
        assert_eq!(images_to_save(&specs, &preloaded), vec![built.clone()]);
        assert_eq!(already_resolved(&key), Some(key.clone()));
        assert_eq!(already_resolved("celld-image:short"), None);
        assert_eq!(images_to_save(&specs, &BTreeSet::new()), vec![key, built], "without it, every image once, in its class's order");
    }

    fn decl(images: &[(&str, &str)]) -> ContainerDecl {
        ContainerDecl {
            class_name: "Computer".into(),
            image: None,
            images: images
                .iter()
                .map(|(n, i)| {
                    let declared = ImageDecl { dockerfile: None, image: Some(i.to_string()), build_context: None, build_vars: BTreeMap::new() };
                    (n.to_string(), declared)
                })
                .collect(),
            scheduling_policy: Some("durable_object".into()),
            name: None,
            instance_type: None,
            max_instances: None,
            runtime: None,
        }
    }

    // An image one class names by its content key and another pulls or
    // builds here is still saved: this deploy made it, and a node that lacks
    // it loads it from the bucket. Named only by its key, it is not saved.
    #[test]
    fn an_image_pulled_here_is_saved_though_another_class_names_its_key() {
        let key = format!("celld-image:{}", "a".repeat(64));
        let decls = [decl(&[("hermes", &key)]), decl(&[("web", "registry.example/web:1")])];
        let specs = [spec(&[("hermes", &key)]), spec(&[("web", &key)])];
        assert_eq!(images_to_save(&specs, &preloaded_images(&decls, &specs)), vec![key.clone()]);
        assert_eq!(images_to_save(&specs[..1], &preloaded_images(&decls[..1], &specs[..1])), Vec::<String>::new());
    }
}

#[cfg(test)]
mod stand_in_tests {
    use super::*;

    fn read(config: Value) -> anyhow::Result<(StandIns, Vec<Value>)> {
        let mut bindings = Vec::new();
        let counts = read_stand_ins(config.as_object().unwrap(), &mut bindings)?;
        Ok((counts, bindings))
    }

    // Goal: each key is read into Wrangler's upload metadata, counted for the
    // features a node must have; each key or value celld does not model stops
    // the deploy, saying which. Replay: read twice, the same.
    #[test]
    fn stand_ins_are_read_as_wrangler_declares_them() {
        let config = json!({
            "secrets_store_secrets": [
                { "binding": "HOST_SECRET", "store_id": "abc123", "secret_name": "fragment-host-secret" },
                { "binding": "AGAIN", "store_id": "abc123", "secret_name": "fragment-host-secret" }
            ],
            "send_email": [{ "name": "EMAIL", "allowed_sender_addresses": ["a@example.com"] }],
            "images": { "binding": "IMAGES" },
            "browser": { "binding": "BROWSER" },
            "ai": { "binding": "AI" }
        });
        for _ in 0..2 {
            let (counts, bindings) = read(config.clone()).unwrap();
            assert_eq!(counts, StandIns { secrets: 2, services: 4 });
            assert_eq!(
                bindings,
                [
                    json!({ "type": "secrets_store_secret", "name": "HOST_SECRET", "store_id": "abc123", "secret_name": "fragment-host-secret" }),
                    json!({ "type": "secrets_store_secret", "name": "AGAIN", "store_id": "abc123", "secret_name": "fragment-host-secret" }),
                    json!({ "type": "send_email", "name": "EMAIL", "allowed_sender_addresses": ["a@example.com"] }),
                    json!({ "type": "images", "name": "IMAGES" }),
                    json!({ "type": "browser", "name": "BROWSER" }),
                    json!({ "type": "ai", "name": "AI" }),
                ]
            );
        }
        assert_eq!(read(json!({})).unwrap(), (StandIns::default(), vec![]));
        let refused = [
            (json!({ "secrets_store_secrets": {} }), "must be an array"),
            (json!({ "secrets_store_secrets": [{ "binding": "A", "store_id": "s" }] }), "has no `secret_name` string"),
            (json!({ "secrets_store_secrets": [{ "binding": "A", "store_id": "s", "secret_name": "a/b" }] }), "`secret_name` is at most 255"),
            (json!({ "secrets_store_secrets": [{ "binding": "A-B", "store_id": "s", "secret_name": "a" }] }), "invalid secrets store binding name"),
            (json!({ "secrets_store_secrets": [{ "binding": "A", "store_id": "s s", "secret_name": "a" }] }), "`store_id` is at most"),
            (json!({ "secrets_store_secrets": [{ "binding": "A", "store_id": "s", "secret_name": "a", "remote": true }] }), "declares `remote`"),
            (json!({ "send_email": [{ "name": "E", "allowed_sender_addresses": "a@b" }] }), "must be a list"),
            (json!({ "send_email": [{ "binding": "E" }] }), "declares `binding`"),
            (json!({ "images": { "binding": "IMAGES", "remote": true } }), "declares `remote`"),
            (json!({ "browser": [] }), "must be an object with a `binding` name"),
            (json!({ "ai": {} }), "has no `binding` string"),
        ];
        for (config, says) in refused {
            let e = read(config).unwrap_err().to_string();
            assert!(e.contains(says), "{says:?} in {e:?}");
        }
        let many: Vec<Value> = (0..=SECRETS_STORE_SECRETS_MAX)
            .map(|i| json!({ "binding": format!("S{i}"), "store_id": "s", "secret_name": format!("s{i}") }))
            .collect();
        assert!(read(json!({ "secrets_store_secrets": many })).unwrap_err().to_string().contains("more than 128"));
    }
}

// fork: a `durable_objects` binding whose `script_name` names another script.
#[cfg(test)]
mod cross_script_tests {
    use super::*;

    fn build_config(config: Value) -> anyhow::Result<Built> {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("wrangler.json"), config.to_string()).unwrap();
        std::fs::write(dir.path().join("index.js"), "export default { fetch() { return new Response('x'); } };").unwrap();
        std::fs::create_dir(dir.path().join("public")).unwrap();
        std::fs::write(dir.path().join("public/a.txt"), "a").unwrap();
        // fork: `build` is async (the krun engine's image builder)
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(build(&Options {
            config: Some(dir.path().join("wrangler.json")),
            bucket: None,
            endpoint: None,
            region: None,
            dry_run: true,
            json: false,
            vars: VarOverrides::default(),
            local_images: true,
            named: false,
        }))
    }

    fn binder(bindings: Value) -> Value {
        json!({
            "name": "binder",
            "main": "index.js",
            "compatibility_date": "2026-01-01",
            "no_bundle": true,
            "durable_objects": { "bindings": bindings }
        })
    }

    // Goal: a binding to another script's class is that script's, in
    // Wrangler's upload metadata, and not this script's own class; the
    // deployment requires the feature, so a node that predates it refuses
    // it; naming the script's own name is its own class, as on Cloudflare.
    // Each config celld cannot address unambiguously is refused, saying why.
    // Replay: built twice, the same.
    #[test]
    fn another_scripts_class_is_bound_not_declared() {
        let config = binder(json!([
            { "name": "COUNTER", "class_name": "Counter", "script_name": "owner" },
            { "name": "AGAIN", "class_name": "Counter", "script_name": "owner" },
            { "name": "MINE", "class_name": "Mine", "script_name": "binder" }
        ]));
        for _ in 0..2 {
            let built = build_config(config.clone()).unwrap();
            assert_eq!(built.manifest.do_classes, ["Mine"]);
            assert!(
                built.manifest.required_features.iter().any(|f| f == FEATURE_DURABLE_OBJECT_SCRIPT_NAME_V1),
                "{:?}",
                built.manifest.required_features
            );
            assert_eq!(
                built.manifest.raw_metadata["bindings"],
                json!([
                    { "type": "durable_object_namespace", "name": "COUNTER", "class_name": "Counter", "script_name": "owner" },
                    { "type": "durable_object_namespace", "name": "AGAIN", "class_name": "Counter", "script_name": "owner" },
                    { "type": "durable_object_namespace", "name": "MINE", "class_name": "Mine" }
                ])
            );
            assert!(built.bindings().contains(&("env.COUNTER (Counter)".to_string(), "Durable Object (defined in owner)".to_string())));
        }
        let own = build_config(binder(json!([{ "name": "MINE", "class_name": "Mine" }]))).unwrap();
        assert!(!own.manifest.required_features.iter().any(|f| f == FEATURE_DURABLE_OBJECT_SCRIPT_NAME_V1));
        assert!(crate::protocol::validate_required_features(&[FEATURE_DURABLE_OBJECT_SCRIPT_NAME_V1.to_string()]).is_ok());

        let mut migrated = binder(json!([{ "name": "C", "class_name": "Counter", "script_name": "owner" }]));
        migrated["migrations"] = json!([{ "tag": "v1", "new_sqlite_classes": ["Counter"] }]);
        let refused = [
            (binder(json!([{ "name": "C", "class_name": "Counter", "script_name": 7 }])), "`script_name` must be a string"),
            (binder(json!([{ "name": "C", "class_name": "Counter", "script_name": "Not_A_Script" }])), "which is not a script name"),
            (binder(json!([{ "name": "C", "class_name": "Counter", "script_name": "" }])), "which is not a script name"),
            (
                binder(json!([
                    { "name": "C", "class_name": "Counter", "script_name": "owner" },
                    { "name": "D", "class_name": "Counter", "script_name": "other" }
                ])),
                "bound from both script \"owner\" and script \"other\"",
            ),
            (
                binder(json!([
                    { "name": "C", "class_name": "Counter", "script_name": "owner" },
                    { "name": "D", "class_name": "Counter" }
                ])),
                "bound both as this Worker's own and from script \"owner\"",
            ),
            (migrated, "`migrations` names Counter, which this Worker binds from script \"owner\""),
            (binder(json!([{ "name": "C", "class_name": D1_CLASS, "script_name": "owner" }])), "is a runtime class"),
            (
                json!({
                    "name": "binder",
                    "compatibility_date": "2026-01-01",
                    "assets": { "directory": "public" },
                    "durable_objects": { "bindings": [{ "name": "C", "class_name": "Counter", "script_name": "owner" }] }
                }),
                "an asset-only project cannot declare Worker bindings",
            ),
        ];
        for (config, says) in refused {
            let e = format!("{:#}", build_config(config).err().expect("refused"));
            assert!(e.contains(says), "{says:?} in {e:?}");
        }
    }
}
