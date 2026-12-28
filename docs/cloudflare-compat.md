# Cloudflare compatibility

This page lists only the differences from the linked Cloudflare APIs. An entry
without a note matches Cloudflare.

- **Yes**: implemented, except for the listed differences.
- **Partial**: a substantial part is unavailable.
- **Experimental**: can change without notice.
- **No**: not implemented.

celld rejects an unsupported configuration or API at deployment or first use.
An unsupported feature that does not cause an error is a defect.

## Services

| service | status |
| --- | --- |
| [Workers](services/workers.md) | **Yes** |
| [Durable Objects](services/durable-objects.md) | **Yes** |
| [Durable Object Facets](services/durable-object-facets.md) | **Yes** |
| [Containers](services/containers.md) | **Experimental** |
| [Static assets](services/static-assets.md) | **Yes** |
| [Cron Triggers](services/cron-triggers.md) | **Yes** |
| [Dynamic Workers](services/dynamic-workers.md) | **Yes** |
| [KV](services/kv.md) | **Yes** |
| [Queues](services/queues.md) | **Yes** |
| [D1](services/d1.md) | **Yes** |
| [Workflows](services/workflows.md) | **Yes** |
| [R2](services/r2.md) | **Yes** |
| [Secrets Store](services/secrets-store.md) | **Yes** — read from the node's OpenBao (or Vault), or a `celld dev` file |
| Workers AI | **No** — an `ai` binding is bound, and its calls reject ([stand-ins](#services-a-node-does-not-run)) |
| Vectorize | **No** |
| Hyperdrive | **No** |
| Browser Rendering | **No** — a `browser` binding is bound, and its calls reject ([stand-ins](#services-a-node-does-not-run)) |
| Images | **No** — an `images` binding is bound, and its calls reject ([stand-ins](#services-a-node-does-not-run)) |
| Email Sending | **No** — a `send_email` binding is bound, and its sends reject ([stand-ins](#services-a-node-does-not-run)) |
| Email Workers | **No** |
| [Python Workers](services/workers.md#python-workers) | **Partial** — `fetch` handlers on the Pyodide 0.28 runtime line |

## Runtime APIs

| API | status |
| --- | --- |
| [Fetch, Request, Response, and Headers](#fetch-request-response-and-headers) | **Yes** |
| [Bindings](#bindings) | **Yes** |
| [Context](#context) | **Yes** |
| [Handlers](#handlers) | **Yes** |
| [RPC](#rpc) | **Yes** |
| [Streams](#streams) | **Yes** |
| Encoding | **Yes** |
| [WebSockets](#websockets) | **Yes** |
| [Web Crypto](#web-crypto) | **Yes** |
| [Web standards](#web-standards) | **Yes** |
| WebAssembly | **Yes** |
| [Performance and timers](#performance-and-timers) | **Yes** |
| Console | **Yes** |
| [Node.js compatibility](#nodejs-compatibility) | **Partial** |
| [Cache](#cache) | **Yes** |
| HTMLRewriter | **Yes** |
| [TCP sockets](#tcp-sockets) | **Yes** |
| EventSource | **Yes** |
| MessageChannel | **Yes** |
| BroadcastChannel | **No** |

### [Fetch, Request, Response, and Headers](https://developers.cloudflare.com/workers/runtime-apis/fetch/)

- The `cache` request option is unavailable.
- An inbound `Request` has a `cf` object without Cloudflare edge fields. celld
  cannot prove the geolocation, colo, or TLS metadata.
- celld removes `Content-Length` from a Worker response, except for a `HEAD`
  response.
- A remote Durable Object call cannot retry after request-body transmission
  starts because celld keeps no replay copy.
- A remote Durable Object call waits for a rejected owner generation to change
  for at most `CELLD_OPERATION_DEADLINE_MS`.
- celld verifies a TLS server against its bundled Mozilla root store, and not
  the host's store. `CELLD_EXTRA_CA_FILE` adds an operator's roots, such as a
  private CA. This setting is a celld extension: Cloudflare trusts public CAs
  only. The same roots apply to outbound WebSockets and TCP sockets.

### [Bindings](https://developers.cloudflare.com/workers/runtime-apis/bindings/)

Only the binding types in the [services table](#services) are available.

Each binding's class has workerd's name, because SDKs tell a binding by
`constructor.name` (workers-rs's `EnvBinding` refuses one whose name is not its
type's): `DurableObjectNamespace`, `R2Bucket`, `D1Database`, `KvNamespace`,
`WorkerQueue`, `WorkflowImpl`, `WorkerLoader`, and `Fetcher` for static assets,
service bindings, Secrets Store secrets and Browser Rendering. A service
binding's prototype is `ServiceStub`'s, as before; its `constructor` is
`Fetcher`.

#### Durable Objects of another script

A `durable_objects` binding with `script_name` reaches the objects of that
script, as on Cloudflare. The binding script hosts none of them and never runs
their class, and its calls reach the objects that the other script's own
binding reaches. These are the differences:

- The node runs that script too: the script is the application, or a script
  that a binding of the deployment reaches (a script that `celld deploy
  --named` published, which a node loads with the next deployment of the
  application, or a `celld dev --with` project). Otherwise the node refuses
  the deployment when it loads it.
- That script declares the class with a `durable_objects` binding of its own.
  A class in its `migrations` alone is not declared, and the node refuses the
  deployment.
- celld addresses an object by its class name, so one deployment has one class
  of each name. A deploy refuses a class bound from two scripts, or bound both
  as its own and from another script, and a `migrations` entry for a class of
  another script.
- The class name is also the address of the objects' storage. A binding moved
  to another script that exports a class of the same name, like a class moved
  from one script of the deployment to another, gives that script's code the
  existing objects.

The deploy requires the `durable-object-script-name-v1` feature, so a node that
predates it refuses the deployment instead of hosting a second copy of the
objects.

#### Services a node does not run

A config may bind `send_email`, `images`, `browser` and `ai`, as a Worker written
for Cloudflare does. celld binds each with workerd's class (`SendEmail`,
`ImagesBindingImpl`, `Fetcher`, `Ai`), and every call rejects, saying so:

- `SendEmail.send()` rejects as Email Sending rejects a message it does not
  send, with `code` `E_NO_MAILER` and the message "this node has no mailer". A
  node's own mailer (SMTP relaying) is a later change, and it plugs in there.
- `IMAGES.input()` answers a transformer at once, whose `output()` rejects "this
  node has no Images"; so does `info()`.
- `BROWSER.fetch()` rejects "this node has no Browser Rendering".
- `AI.run()` rejects "this node has no Workers AI".

The deploy requires the `service-stand-ins-v1` feature, so a node that predates
them refuses it.

### [Context](https://developers.cloudflare.com/workers/runtime-apis/context/)

- `passThroughOnException()` has no effect because celld has no CDN fallback.
- `ctx.facets` is available only inside a Durable Object.

### [Handlers](https://developers.cloudflare.com/workers/runtime-apis/handlers/)

The `tail` and `email` handlers are unavailable.

### [RPC](https://developers.cloudflare.com/workers/runtime-apis/rpc/)

- An RPC stub cannot cross an isolate boundary.
- An `AbortSignal` in a Durable Object RPC call does not cross a node boundary.
- A remote RPC retries only when the failed peer attempt did not start the
  method. Use a stable operation ID for an application retry.

### [Streams](https://developers.cloudflare.com/workers/runtime-apis/streams/)

- celld expires an unclaimed and inactive HTTP stream after 60 seconds. A
  successful stream operation starts a new 60-second period.
- An expired or unknown stream reports an error instead of EOF.
- A body stream a request received (an R2 object's, a response's) is that
  request's to pass on as a subrequest's body, once. In a Durable Object,
  workerd also lets the object's later requests pass it on; celld refuses
  them ("the body stream is not owned").

### [WebSockets](https://developers.cloudflare.com/workers/runtime-apis/websockets/)

- An outbound Worker socket closes when its event and `waitUntil` work end. A
  socket returned in the response stays open.
- Each isolate-polled input queue has a 1 MiB budget for non-terminal frames. A
  message larger than 1 MiB uses the complete budget.
- If the isolate stops polling, celld discards unread frames during cleanup. A
  later pull reports an abnormal close.
- A WebSocket transport cannot move to a new cell owner. A client must reconnect
  with the same application operation ID.
- A tunneled connection forwards the owner's Close without an additional Close.
  If the owner connection fails between frames before a Close, the ingress sends
  code 1012. If a frame is incomplete, the ingress closes the transport instead.
- `acceptWebSocket()` throws above 90 percent of the V8 heap limit.
- A message a socket receives is at most 32 MiB, fragments joined, as on
  Cloudflare. A larger one ends the socket with code 1009.
- A socket holds at most 32 MiB of frames its peer has not read yet; one frame
  of any size always fits in an empty queue. Past that, the socket ends with
  code 1011 and the frames are dropped.
- A response with a WebSocket to a request without `Upgrade: websocket` fails,
  as in workerd. A Durable Object's `stub.fetch()` call then rejects, and an
  HTTP client receives status 500. The server end of the socket receives a close
  event with code 1006.
- A Durable Object's `stub.fetch()` call rejects when the handler fails, on the
  owner node and on any other node.
- When a caller closes a socket that a Durable Object returned from `fetch`,
  celld waits up to 5 seconds for the object's own close, which the caller then
  receives. After that, celld echoes the caller's close to the caller.

### [Web Crypto](https://developers.cloudflare.com/workers/runtime-apis/web-crypto/)

- HMAC accepts MD5, SHA-1, SHA-224, SHA-256, SHA-384, and SHA-512.
- ECDSA supports only the P-256 curve with SHA-256.
- AES-GCM accepts authentication tags from 96 through 128 bits in 8-bit steps.
- RSA-OAEP accepts SHA-1, SHA-256, SHA-384, and SHA-512. A nonempty label must
  contain valid UTF-8.
- A secret key cannot use `jwk` with `exportKey()` or `wrapKey()`.
- Ed25519 signs and verifies, and `NODE-ED25519` names the same algorithm. A
  signature from one spelling verifies under the other.
- X25519 derives bits and keys. A peer key of a low order gives a shared secret
  of all zero bytes, so `deriveBits()` rejects that key instead.
- An Ed25519 or X25519 public key uses its 32-byte point for the `raw` format,
  so `importKey()` and `exportKey()` both carry the point alone.

### [Web standards](https://developers.cloudflare.com/workers/runtime-apis/web-standards/)

### [Performance and timers](https://developers.cloudflare.com/workers/runtime-apis/performance/)

`performance.timeOrigin` is `0`, and `performance.now()` matches `Date.now()`.
Both clocks advance at an I/O boundary and stay fixed during JavaScript
execution.

### [Node.js compatibility](https://developers.cloudflare.com/workers/runtime-apis/nodejs/)

- celld implements `node:assert`, `node:async_hooks`, `node:buffer`,
  `node:diagnostics_channel`, `node:events`, `node:fs`, `node:os`, `node:path`,
  `node:stream`, `node:timers/promises`, and `node:util`.
- `node:diagnostics_channel` does not export messages to a tail Worker.
- `node:crypto` does not implement Diffie-Hellman, streaming signatures,
  ciphers, RSA-PSS, or DSA signatures and key generation.
- `KeyObject.toCryptoKey()` applies the requested algorithm, extractability,
  and usages to an asymmetric key.
- `node:zlib` implements only the synchronous gzip and deflate functions.
- `node:fs` provides `access`, `mkdir`, `realpath`, `stat`, `lstat`, and
  `readFile`. It exposes an empty, request-local `/tmp` and a read-only
  `/bundle` that contains the Worker modules.
- The global `process` matches workerd for each field that it defines, such
  as `process.execPath`, `process.argv`, and `process.title`. Other fields,
  such as `process.kill` and `process.features`, are undefined.
- The celld bundler supports a synchronous CommonJS `require()` of a Node.js
  built-in module. A raw ESM Worker has no global `require()`.
- A Node.js built-in module object is writable, so a dependency such as
  `graceful-fs` can patch it at load. The patch stays in its isolate.
- An import of another Node.js module succeeds, but its first call throws an
  error.

### [Cache](https://developers.cloudflare.com/workers/runtime-apis/cache/)

Each node keeps a cache in memory, as each Cloudflare data center keeps its
edge cache: `put()` keeps a response that `match()` returns from every isolate
of that node, until its lifetime ends, it is deleted, or the node needs the
room. `put()` follows Cloudflare's rules for what it keeps and for how long:
`s-maxage`, then `max-age` (less the response's `Age`), then `Expires`, then
the default edge TTL of the status (200 and 301 for 2 hours, 302 and 303 for 20
minutes, 404 and 410 for 3 minutes). It keeps nothing for `no-store`,
`private`, `no-cache`, a zero lifetime, or a `Set-Cookie` that
`private=Set-Cookie` does not drop. A match leaves out `Cache-Tag`, as
Cloudflare's does. `Vary` is not part of the key: Cloudflare considers it only
for `Accept-Encoding` (the encodings it serves) and image variants, and celld
does neither. A `match()` or `delete()` of a non-GET
request needs `ignoreMethod`.

- Another node never sees the entry, and a node that restarts starts empty.
- Each script has its own cache, where Cloudflare shares one among a zone's
  Workers.
- A Dynamic Worker's cache keeps nothing, and its `match()` misses.
- `match()` of a `Range`, `If-None-Match` or `If-Modified-Since` request misses,
  where Cloudflare answers a 206 or a 304.
- A `put()` of a 304 keeps nothing and leaves what the URL held.
- The node keeps 64 MiB at most by default (`CELLD_CACHE_API_MAX_BYTES`; 0 keeps
  nothing) and 65,536 entries, and evicts the expired entries first, then the
  least recently used.

### [TCP sockets](https://developers.cloudflare.com/workers/runtime-apis/tcp-sockets/)

- A socket cannot outlive its event. A Durable Object must reconnect during a
  later event.
- celld verifies a TLS server against its bundled Mozilla root store and the
  roots in `CELLD_EXTRA_CA_FILE`.
- celld does not block the destination ports that Cloudflare blocks. The fleet
  network controls the egress policy.

### BroadcastChannel

The class exists so that a bundle can load, but its constructor throws.

## Compatibility flags

celld honors these compatibility flags:

- `delete_all_deletes_alarm`
- `js_rpc`
- `fetcher_no_get_put_delete`
- `sqlite_vec`
- `websocket_standard_binary_type`
- The static-assets navigation flags

celld accepts every other flag without effect.
`Cloudflare.compatibilityFlags` reports only the honored flags.

## Wrangler configuration

`celld deploy` accepts `wrangler.jsonc` or `wrangler.json`, not
`wrangler.toml`.

The `name` value must contain 1 to 63 lowercase ASCII letters, digits, or
internal hyphens. It cannot start or end with a hyphen.

The accepted top-level keys:

- `$schema`, `name`, `main`, and `no_bundle`
- `compatibility_date` and `compatibility_flags`
- `durable_objects` and `migrations`
- `assets`, `services`, `triggers`, and `vars`
- `d1_databases`, `kv_namespaces`, `queues`, `workflows`, and
  `r2_buckets`
- `worker_loaders` and `containers`
- `define` and `rules`

Any other top-level key, including `routes`, stops the deployment.

`define` and `rules` go to the esbuild run. Each `define` value is a
JavaScript expression, as in Wrangler. A rule `type` must be `Text`, `Data`,
or `CompiledWasm`, and each glob must have the form `**/*.ext` or `*.ext`,
because esbuild selects a loader by extension. Two rules that give one
extension different types stop the deployment. celld already applies
`CompiledWasm` to `**/*.wasm`, so only that type is valid for `.wasm`.
`no_bundle` skips esbuild, so `no_bundle` with `define` or `rules` stops the
deployment.

An asset-only project can omit `main`. `celld deploy` refuses an unsafe asset
path, and `.assetsignore` requires Wrangler.

See [Limitations](limitations.md) for the operational limits.
