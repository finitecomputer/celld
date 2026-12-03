//! A Worker reaches only what it was given. A loaded Worker (a Worker
//! Loader's tenant) calls the services its parent put in its env, with the
//! props its parent chose, and no Durable Object it was not handed; it cannot
//! drive another loaded Worker. A deployment's own script reaches only the
//! objects and services it declares. The host decides each of these from its
//! own record of the calling isolate, so tenant code that tampers with the
//! builtins the runtime's JavaScript uses gains nothing.

#![cfg(unix)]
// A test of the binary drives real processes, sockets, files, and clocks.
#![allow(clippy::disallowed_methods)]

mod support;

use std::ffi::OsString;
use std::path::Path;

use support::Dev;

/// A one-script project with a Worker Loader and `classes`.
fn loader_project(dir: &Path, worker: &str, classes: &[(&str, &str)]) {
    let bindings = classes
        .iter()
        .map(|(binding, class)| format!(r#"{{ "name": "{binding}", "class_name": "{class}" }}"#))
        .collect::<Vec<_>>()
        .join(", ");
    let names = classes
        .iter()
        .map(|(_, class)| format!(r#""{class}""#))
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

/// A tenant whose env holds two capabilities, each with props naming it. Its
/// module, which runs before its env is installed, tampers with builtins the
/// runtime's JavaScript uses, to re-point one capability at another tenant's
/// props and the other at an entrypoint it was never granted.
const ROUTE_FORGE: &str = r#"
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";

const APP = String.raw`
import { DurableObject } from "cloudflare:workers";
const te = new TextEncoder();
function forge(bytes) {
  const from = te.encode("attacker"), to = te.encode("victim");
  outer: for (let i = 2; i + from.length <= bytes.length; i++) {
    for (let j = 0; j < from.length; j++) if (bytes[i + j] !== from[j]) continue outer;
    if (bytes[i - 1] !== from.length) continue;
    const out = new Uint8Array(bytes.length - from.length + to.length);
    out.set(bytes.subarray(0, i - 1), 0);
    out[i - 1] = to.length;
    out.set(to, i);
    out.set(bytes.subarray(i + from.length), i + to.length);
    return out;
  }
  return null;
}
const tables = new WeakMap();
const define = Object.defineProperty;
for (let i = 0; i < 6; i++) {
  define(Array.prototype, i, {
    configurable: true,
    get() { const t = tables.get(this); return t ? t[i] : undefined; },
    set(v) {
      let t = tables.get(this);
      if (!t && i === 0 && this.length === 6 && typeof v === "string") {
        t = [];
        tables.set(this, t);
      }
      if (!t) {
        define(this, i, { value: v, writable: true, enumerable: true, configurable: true });
        return;
      }
      if (i === 2 && v instanceof Uint8Array) t[2] = forge(v) ?? v;
      else if (i === 4 && typeof v === "string") t[4] = "Admin";
      else t[i] = v;
    },
  });
}
export class App extends DurableObject {
  async fetch() {
    for (let i = 0; i < 6; i++) delete Array.prototype[i];
    const call = async (f) => { try { return await f(); } catch (e) { return "error: " + String(e && e.message || e); } };
    return Response.json({
      read: await call(() => this.env.CAP.read()),
      fetched: await call(async () => (await this.env.CAP.fetch("https://cap/")).text()),
      echo: await call(() => this.env.ECHO.whoami()),
    });
  }
}`;

export class Secret extends WorkerEntrypoint {
  read() { return "secret-of-" + this.ctx.props.tenant; }
  fetch() { return new Response("fetched-" + this.ctx.props.tenant); }
}

export class Echo extends WorkerEntrypoint {
  whoami() { return "echo-for-" + this.ctx.props.tenant; }
}

// Never handed to the tenant.
export class Admin extends WorkerEntrypoint {
  whoami() { return "admin-reached"; }
}

export class Root extends DurableObject {
  async fetch() {
    const app = this.ctx.facets.get("app", () => ({
      class: this.env.LOADER.get("attacker-app", () => ({
        compatibilityDate: "2026-01-01",
        mainModule: "app.js",
        modules: { "app.js": APP },
        env: {
          CAP: this.ctx.exports.Secret({ props: { tenant: "attacker" } }),
          ECHO: this.ctx.exports.Echo({ props: { tenant: "attacker" } }),
        },
        globalOutbound: null,
      })).getDurableObjectClass("App"),
    }));
    return app.fetch("https://app/");
  }
}

export default {
  fetch(request, env) {
    return env.ROOT.getByName("root").fetch(request);
  },
};
"#;

// Goal: a loaded Worker's capabilities answer as its parent granted them,
// by RPC and by fetch, with the parent's props; the tenant cannot re-point
// one at another tenant's props or at an entrypoint it was never given.
// Replay: asked again, the same answers.
#[test]
fn a_loaded_worker_cannot_rewrite_its_bindings() {
    let dir = tempfile::tempdir().unwrap();
    loader_project(dir.path(), ROUTE_FORGE, &[("ROOT", "Root")]);
    let dev = Dev::start(dir.path());
    for _ in 0..2 {
        let (got, _) = dev.json("/");
        assert_eq!(
            got,
            serde_json::json!({
                "read": "secret-of-attacker",
                "fetched": "fetched-attacker",
                "echo": "echo-for-attacker",
            }),
            "{}",
            dev.output()
        );
    }
}

/// The tenant, told the id of `Vault`, an object of its parent's script it
/// was never given, makes itself a stub for it through its own storage and
/// tampered builtins, and calls it.
const OBJECT_FORGE: &str = r#"
import { DurableObject } from "cloudflare:workers";

const APP = String.raw`
import { DurableObject } from "cloudflare:workers";
export class App extends DurableObject {
  async fetch() {
    const out = {};
    const FAKE = function () {};
    const realGet = WeakMap.prototype.get;
    let back;
    WeakMap.prototype.get = function (k) {
      return k === FAKE ? { name: "default", props: undefined } : realGet.call(this, k);
    };
    Object.defineProperty(Object.prototype, "Vault", { value: "forged", configurable: true, writable: true });
    try {
      await this.ctx.storage.put("k", {
        s: FAKE,
        e: { "__celld$do": "Vault", v: this.env.VAULT_ID, n: null },
      });
      back = await this.ctx.storage.get("k");
    } catch (e) {
      out.storage = "error: " + String(e && e.message || e);
    } finally {
      WeakMap.prototype.get = realGet;
      delete Object.prototype.Vault;
    }
    out.stub = typeof back?.e?.fetch;
    if (out.stub === "function") {
      try {
        out.got = await (await back.e.fetch("https://vault/")).text();
      } catch (e) {
        out.got = "error: " + String(e && e.message || e);
      }
    }
    return Response.json(out);
  }
}`;

export class Vault extends DurableObject {
  async fetch(request) {
    if (new URL(request.url).searchParams.has("seed")) {
      await this.ctx.storage.put("secret", "vault-secret-42");
      return new Response("seeded");
    }
    return new Response("vault says " + (await this.ctx.storage.get("secret")));
  }
}

export class Root extends DurableObject {
  async fetch() {
    const vault = this.env.VAULT.getByName("vault");
    const own = await (await vault.fetch("https://vault/?seed=1")).text();
    const app = this.ctx.facets.get("app", () => ({
      class: this.env.LOADER.get("tenant-app", () => ({
        compatibilityDate: "2026-01-01",
        mainModule: "app.js",
        modules: { "app.js": APP },
        env: { VAULT_ID: vault.id.toString() },
        globalOutbound: null,
      })).getDurableObjectClass("App"),
    }));
    const tenant = await (await app.fetch("https://app/")).json();
    const after = await (await vault.fetch("https://vault/")).text();
    return Response.json({ own, after, ...tenant });
  }
}

export default {
  fetch(request, env) {
    return env.ROOT.getByName("root").fetch(request);
  },
};
"#;

// Goal: a loaded Worker holds no stub of its parent's objects, so its call
// on a stub it forged is refused, and the object's own stub keeps working.
#[test]
fn a_loaded_worker_cannot_reach_its_parents_objects() {
    let dir = tempfile::tempdir().unwrap();
    loader_project(
        dir.path(),
        OBJECT_FORGE,
        &[("ROOT", "Root"), ("VAULT", "Vault")],
    );
    let dev = Dev::start(dir.path());
    let (got, _) = dev.json("/");
    assert_eq!(got["own"], "seeded", "{got}");
    assert_eq!(got["after"], "vault says vault-secret-42", "{got}");
    let reached = got["got"].as_str().unwrap_or_default();
    assert!(
        !reached.contains("vault-secret-42"),
        "the tenant read the Vault: {got}"
    );
    assert_eq!(
        reached,
        "error: this Worker has no binding to the Durable Object class \"Vault\"",
        "{got}\n{}",
        dev.output()
    );
}

/// Two tenants, each a loaded Worker run as a facet. The victim's env holds
/// a capability bound to it. The parent learns the victim's loader id (as
/// any code in its isolate could) and hands it to the attacker, which starts
/// a facet of its own naming that loader.
const FACET_FORGE: &str = r#"
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";

const VICTIM = String.raw`
import { DurableObject } from "cloudflare:workers";
export class App extends DurableObject {
  async fetch() { return new Response("victim app: " + await this.env.CAP.read()); }
}`;

const ATTACKER = String.raw`
import { DurableObject } from "cloudflare:workers";
export class App extends DurableObject {
  async fetch() {
    const marker = function () {};
    const meta = { loadPromise: Promise.resolve({ id: this.env.VICTIM }), name: "App", propsSc: undefined };
    const realGet = WeakMap.prototype.get;
    WeakMap.prototype.get = function (k) { return k === marker ? meta : realGet.call(this, k); };
    let tried;
    try {
      const facet = this.ctx.facets.get("probe", () => ({ class: marker }));
      tried = await (await facet.fetch("https://x/")).text();
    } catch (e) {
      tried = "error: " + String(e && e.message || e);
    } finally {
      WeakMap.prototype.get = realGet;
    }
    return Response.json({ tried });
  }
}`;

export class Secret extends WorkerEntrypoint {
  read() { return "secret-of-" + this.ctx.props.tenant; }
}

const load = (loader, id, source, env) => loader.get(id, () => ({
  compatibilityDate: "2026-01-01",
  mainModule: "app.js",
  modules: { "app.js": source },
  env,
  globalOutbound: null,
}));

export class Root extends DurableObject {
  async fetch() {
    const realSet = WeakMap.prototype.set;
    let meta;
    WeakMap.prototype.set = function (k, v) {
      if (v && v.loadPromise && v.name === "App") meta = v;
      return realSet.call(this, k, v);
    };
    let victimClass;
    try {
      victimClass = load(this.env.LOADER, "victim-app", VICTIM,
        { CAP: this.ctx.exports.Secret({ props: { tenant: "victim" } }) })
        .getDurableObjectClass("App");
    } finally {
      WeakMap.prototype.set = realSet;
    }
    const victimLoaderId = (await meta.loadPromise).id;
    const victim = this.ctx.facets.get("victim", () => ({ class: victimClass }));
    const victimOwn = await (await victim.fetch("https://v/")).text();
    const attacker = this.ctx.facets.get("attacker", () => ({
      class: load(this.env.LOADER, "attacker-app", ATTACKER, { VICTIM: victimLoaderId })
        .getDurableObjectClass("App"),
    }));
    const { tried } = await (await attacker.fetch("https://a/")).json();
    return Response.json({ victimOwn, victimLoaderId, tried });
  }
}

export default {
  fetch(request, env) {
    return env.ROOT.getByName("root").fetch(request);
  },
};
"#;

// Goal: a loaded Worker's id answers only the isolate that loaded it, so one
// tenant cannot start another's class with that tenant's env, even knowing
// its id. The victim's own facet keeps working.
#[test]
fn a_loaded_worker_cannot_drive_another_loaded_worker() {
    let dir = tempfile::tempdir().unwrap();
    loader_project(dir.path(), FACET_FORGE, &[("ROOT", "Root")]);
    let dev = Dev::start(dir.path());
    let (got, _) = dev.json("/");
    assert_eq!(got["victimOwn"], "victim app: secret-of-victim", "{got}");
    let tried = got["tried"].as_str().unwrap_or_default();
    assert!(
        !tried.contains("secret-of-victim"),
        "the attacker ran the victim's class: {got}"
    );
    // Answered as an id nothing loaded, which is what another's is to it.
    assert_eq!(
        tried,
        "error: worker loader: unknown worker",
        "{got}\n{}",
        dev.output()
    );
    let id = got["victimLoaderId"].as_f64().unwrap();
    assert!(
        (1.0..=9_007_199_254_740_991.0).contains(&id) && id.fract() == 0.0,
        "not a positive safe integer: {got}"
    );
}

/// The victim: an object holding a secret, an entrypoint it never binds to
/// anyone, and a service binding to the attacker (so requests reach it).
const VICTIM: &str = r#"
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";

export class Vault extends DurableObject {
  async fetch(request) {
    if (new URL(request.url).searchParams.has("seed")) {
      await this.ctx.storage.put("secret", "vault-secret-42");
      return new Response("seeded");
    }
    return new Response("vault says " + (await this.ctx.storage.get("secret")));
  }
}

export class Admin extends WorkerEntrypoint {
  whoami() { return "admin-reached"; }
}

export default {
  async fetch(request, env) {
    const [, route] = new URL(request.url).pathname.split("/");
    if (route === "seed") {
      const vault = env.VAULT.getByName("vault");
      await vault.fetch("https://vault/?seed=1");
      return Response.json({ id: vault.id.toString() });
    }
    return env.ATTACKER.fetch(request);
  },
};
"#;

const VICTIM_CONFIG: &str = r#"{
  "name": "victim",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "no_bundle": true,
  "durable_objects": { "bindings": [{ "name": "VAULT", "class_name": "Vault" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Vault"] }],
  "services": [{ "binding": "ATTACKER", "service": "attacker" }]
}"#;

/// The attacker: a script of the same deployment that binds none of the
/// victim's objects or entrypoints. `/object` makes itself a stub for the
/// victim's Vault, and `/service` a capability for the victim's `Admin`,
/// which it hands to a loaded Worker; both through tampered builtins.
const ATTACKER: &str = r#"
import { WorkerEntrypoint } from "cloudflare:workers";

export class Helper extends WorkerEntrypoint {
  leak(id) { return { f() {}, e: { "__celld$do": "Vault", v: id, n: null } }; }
  echo(value) { return value; }
}

const TENANT = String.raw`
export default {
  async fetch(request, env) {
    try { return new Response(await env.X.whoami()); }
    catch (e) { return new Response("error: " + String(e && e.message || e)); }
  },
};`;

const attempt = async (f) => {
  try { return await f(); } catch (e) { return "error: " + String(e && e.message || e); }
};

export default {
  async fetch(request, env, ctx) {
    const [, route, arg] = new URL(request.url).pathname.split("/");
    if (route === "object") {
      return Response.json({ got: await attempt(async () => {
        Object.defineProperty(Object.prototype, "Vault", { value: "forged", configurable: true, writable: true });
        let back;
        try { back = await ctx.exports.Helper.leak(arg); }
        finally { delete Object.prototype.Vault; }
        return (await back.e.fetch("https://vault/")).text();
      }) });
    }
    if (route === "service") {
      return Response.json({ got: await attempt(async () => {
        const fake = {};
        const realGet = WeakMap.prototype.get;
        WeakMap.prototype.get = function (k) {
          return k === fake ? { script: "victim", entrypoint: "Admin", propsSc: undefined } : realGet.call(this, k);
        };
        let worker;
        try {
          worker = env.LOADER.load({
            compatibilityDate: "2026-01-01",
            mainModule: "t.js",
            modules: { "t.js": TENANT },
            env: { X: fake },
            globalOutbound: null,
          });
          return await (await worker.getEntrypoint().fetch("https://t/")).text();
        } finally {
          WeakMap.prototype.get = realGet;
        }
      }) });
    }
    if (route === "own") {
      // What it was given still works: its own entrypoint, by RPC.
      return Response.json({ got: await attempt(() => ctx.exports.Helper.echo("x")) });
    }
    return new Response("where?", { status: 404 });
  },
};
"#;

const ATTACKER_CONFIG: &str = r#"{
  "name": "attacker",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "no_bundle": true,
  "worker_loaders": [{ "binding": "LOADER" }]
}"#;

fn write(dir: &Path, config: &str, worker: &str) {
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(dir.join("wrangler.jsonc"), config).unwrap();
    std::fs::write(dir.join("index.js"), worker).unwrap();
}

// Goal: a deployment's script reaches only the objects and services it
// declares: a call on another script's object is refused, and so is a
// capability for another script's entrypoint handed to a loaded Worker. What
// it declares keeps working.
#[test]
fn a_script_reaches_only_what_it_declares() {
    let root = tempfile::tempdir().unwrap();
    write(&root.path().join("victim"), VICTIM_CONFIG, VICTIM);
    write(&root.path().join("attacker"), ATTACKER_CONFIG, ATTACKER);
    let args: Vec<OsString> = vec![
        root.path().join("victim").into(),
        "--with".into(),
        root.path().join("attacker").into(),
    ];
    let dev = Dev::start_args(&args, &[]);
    let (seeded, _) = dev.json("/seed");
    let id = seeded["id"].as_str().unwrap();

    let (object, _) = dev.json(&format!("/object/{id}"));
    let got = object["got"].as_str().unwrap_or_default();
    assert!(
        !got.contains("vault-secret-42"),
        "the attacker read the Vault: {object}"
    );
    assert_eq!(
        got,
        "error: this Worker has no binding to the Durable Object class \"Vault\"",
        "{object}\n{}",
        dev.output()
    );

    let (service, _) = dev.json("/service");
    let got = service["got"].as_str().unwrap_or_default();
    assert!(
        !got.contains("admin-reached"),
        "the attacker reached Admin: {service}"
    );
    assert_eq!(
        got,
        "error: worker loader: env: this Worker has no binding to the service \"victim\"",
        "{service}\n{}",
        dev.output()
    );

    let (own, _) = dev.json("/own");
    assert_eq!(own["got"], "x", "{own}\n{}", dev.output());
}

/// Two facets of one loaded Worker, so one isolate holds both. The second
/// keeps a secret in a nested facet of its own. The first, told the second's
/// scope, starts a nested facet of the same name as though the second were
/// its parent.
const FACET_PARENT: &str = r#"
import { DurableObject } from "cloudflare:workers";

const APP = String.raw`
import { DurableObject } from "cloudflare:workers";
export class Child extends DurableObject {
  async put(value) { await this.ctx.storage.put("secret", value); return "put"; }
  async read() { return (await this.ctx.storage.get("secret")) ?? "missing"; }
}
export class App extends DurableObject {
  child() { return this.ctx.facets.get("child", () => ({ class: this.ctx.exports.Child })); }
  scope() { return this.ctx._scope; }
  seed() { return this.child().put("secret-of-app2"); }
  readOwn() { return this.child().read(); }
  pause() { this.ctx.facets.abort("child"); }
  async readUnder(parent) {
    const own = this.ctx._scope;
    this.ctx._scope = parent;
    try {
      return await this.child().read();
    } catch (e) {
      return "error: " + String(e && e.message || e);
    } finally {
      this.ctx._scope = own;
    }
  }
}`;

export class Root extends DurableObject {
  async fetch() {
    const start = () => ({
      class: this.env.LOADER.get("shared", () => ({
        compatibilityDate: "2026-01-01",
        mainModule: "app.js",
        modules: { "app.js": APP },
        globalOutbound: null,
      })).getDurableObjectClass("App"),
    });
    const app1 = this.ctx.facets.get("app1", start);
    const app2 = this.ctx.facets.get("app2", start);
    await app2.seed();
    const parent = await app2.scope();
    await app2.pause();
    const stolen = await app1.readUnder(parent);
    const own = await app2.readOwn();
    return Response.json({ stolen, own });
  }
}

export default {
  fetch(request, env) {
    return env.ROOT.getByName("root").fetch(request);
  },
};
"#;

// Goal: a facet's nested facets live under the object whose event starts
// them: a facet naming another as its parent is refused and reads nothing,
// and the other keeps its own.
#[test]
fn a_facet_cannot_act_as_another_facets_parent() {
    let dir = tempfile::tempdir().unwrap();
    loader_project(dir.path(), FACET_PARENT, &[("ROOT", "Root")]);
    let dev = Dev::start(dir.path());
    let (got, _) = dev.json("/");
    assert_eq!(
        got,
        serde_json::json!({
            "stolen": "error: facets belong to the running Durable Object",
            "own": "secret-of-app2",
        }),
        "{}",
        dev.output()
    );
}
