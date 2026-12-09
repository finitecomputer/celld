//! fork: under `CELLD_DYNAMIC_LOCKDOWN=1` a loaded Worker runs only the code
//! it was loaded with, as workerd runs a Dynamic Worker: it compiles no code
//! from strings and no wasm from bytes at run time. A wasm module it was
//! loaded with still runs, and its parent, a deployment's own script, keeps
//! every power.

#![cfg(unix)]
// A test of the binary drives real processes, sockets, files, and clocks.
#![allow(clippy::disallowed_methods)]

mod support;

use support::Dev;

const WORKER: &str = r#"
// (module (func (export "run") (result i32) i32.const 42))
const WASM = new Uint8Array([0,97,115,109,1,0,0,0,1,5,1,96,0,1,127,3,2,1,0,7,7,1,3,114,117,110,0,0,10,6,1,4,0,65,42,11]);

const TENANT = String.raw`
import declared from "m.wasm";
const WASM = new Uint8Array([0,97,115,109,1,0,0,0,1,5,1,96,0,1,127,3,2,1,0,7,7,1,3,114,117,110,0,0,10,6,1,4,0,65,42,11]);
const attempt = async (f) => {
  try { return "allowed: " + await f(); } catch (e) { return "refused: " + (e && e.name); }
};
export default {
  async fetch() {
    return Response.json({
      eval: await attempt(() => eval("1 + 1")),
      newFunction: await attempt(() => new Function("return 1")()),
      wasmModule: await attempt(() => typeof new WebAssembly.Module(WASM)),
      wasmCompile: await attempt(async () => typeof await WebAssembly.compile(WASM)),
      wasmInstantiateBytes: await attempt(async () => typeof (await WebAssembly.instantiate(WASM)).instance),
      declared: await attempt(() => new WebAssembly.Instance(declared).exports.run()),
      declaredInstantiate: await attempt(async () => (await WebAssembly.instantiate(declared)).exports.run()),
    });
  },
};`;

export default {
  async fetch(request, env) {
    const tenant = await (await env.LOADER.get("tenant", () => ({
      compatibilityDate: "2026-01-01",
      mainModule: "t.js",
      modules: { "t.js": TENANT, "m.wasm": { wasm: WASM } },
      globalOutbound: null,
    })).getEntrypoint().fetch("https://t/")).json();
    const parent = new WebAssembly.Instance(await WebAssembly.compile(WASM)).exports.run();
    return Response.json({ tenant, parent });
  },
};
"#;

// Goal: a locked-down loaded Worker is refused all five kinds of run-time code
// generation (two from strings, three from wasm bytes), and the wasm module
// in its module map (`{ wasm: ArrayBuffer }`, compiled at load) still runs,
// whether instantiated at once or through `WebAssembly.instantiate(module)`;
// its parent's run-time wasm still runs too. Replay: the same answers on a second request.
#[test]
fn a_locked_down_loaded_worker_compiles_no_code() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("wrangler.jsonc"),
        r#"{
  "name": "test",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "no_bundle": true,
  "worker_loaders": [{ "binding": "LOADER" }]
}"#,
    )
    .unwrap();
    std::fs::write(dir.path().join("index.js"), WORKER).unwrap();
    let dev = Dev::start_with(dir.path(), &[("CELLD_DYNAMIC_LOCKDOWN", "1")]);
    for _ in 0..2 {
        let (got, _) = dev.json("/");
        assert_eq!(
            got,
            serde_json::json!({
                "tenant": {
                    "eval": "refused: EvalError",
                    "newFunction": "refused: EvalError",
                    "wasmModule": "refused: CompileError",
                    "wasmCompile": "refused: CompileError",
                    "wasmInstantiateBytes": "refused: CompileError",
                    "declared": "allowed: 42",
                    "declaredInstantiate": "allowed: 42",
                },
                "parent": 42,
            }),
            "{}",
            dev.output()
        );
    }
}
