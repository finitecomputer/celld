//! Outbound TCP host ops for `cloudflare:sockets` `connect()`.
//!
//! A socket is a split tokio stream in a process-global registry: the
//! read and write halves live behind separate async mutexes so a
//! pending read never blocks a write. `startTls()` takes both halves
//! back, reunites them, runs the rustls handshake, and registers the
//! upgraded stream under a new id — the old id is gone, which is what
//! makes the old Socket's streams fail instead of leaking plaintext.
//!
//! Every op is an `asyncrt` promise. The ops do their own tokio I/O
//! instead of going through a connector task: unlike an outbound
//! WebSocket, a TCP socket never outlives the event that created it
//! (the request context frees it at retirement), so nothing has to
//! survive the request driver.
//!
//! A socket's id is random, and the socket answers only the request context
//! that opened it: an op naming another's socket finds it closed.

use super::*;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;

trait Stream: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Stream for T {}

type Duplex = Box<dyn Stream>;
type ReadHalf = tokio::io::ReadHalf<Duplex>;
type WriteHalf = tokio::io::WriteHalf<Duplex>;

struct TcpSocket {
    read: Arc<tokio::sync::Mutex<Option<ReadHalf>>>,
    write: Arc<tokio::sync::Mutex<Option<WriteHalf>>>,
    /// The request context that opened the socket, the only one it answers.
    owner: std::sync::Weak<IoContext>,
}

fn registry() -> &'static Mutex<HashMap<u64, TcpSocket>> {
    static SOCKETS: OnceLock<Mutex<HashMap<u64, TcpSocket>>> = OnceLock::new();
    SOCKETS.get_or_init(Default::default)
}

/// A fresh socket id: random, so no script finds another's socket by
/// counting. Taken before the socket exists, so a duplicate of a live one is
/// possible only by chance of 2^-53 per live socket, and then refused.
fn next_id() -> u64 {
    loop {
        let id = random_socket_number();
        if !registry().lock().unwrap().contains_key(&id) {
            return id;
        }
    }
}

/// What `pick` takes from socket `id`, when the running event's request
/// context opened it; `None` as for a closed socket otherwise.
fn owned<T>(id: u64, context: &Arc<IoContext>, pick: impl FnOnce(&TcpSocket) -> T) -> Option<T> {
    registry()
        .lock()
        .unwrap()
        .get(&id)
        .filter(|socket| {
            socket
                .owner
                .upgrade()
                .is_some_and(|owner| Arc::ptr_eq(&owner, context))
        })
        .map(pick)
}

/// Drop one socket's registry entry, which closes the connection. The
/// request context calls this for every socket the event opened, so an
/// abandoned socket cannot outlive its event. Idempotent.
pub(super) fn free(id: u64) {
    registry().lock().unwrap().remove(&id);
}

fn insert(id: u64, stream: Duplex, owner: std::sync::Weak<IoContext>) {
    let (read, write) = tokio::io::split(stream);
    registry().lock().unwrap().insert(
        id,
        TcpSocket {
            read: Arc::new(tokio::sync::Mutex::new(Some(read))),
            write: Arc::new(tokio::sync::Mutex::new(Some(write))),
            owner,
        },
    );
}

/// Mozilla's roots and the operator's (`tls_roots`), the set `ws_client` and
/// a Worker's fetch trust too. Test TLS servers use a root injected through
/// the gated seam below.
#[cfg(celld_internal_tests)]
fn test_root() -> &'static Mutex<Option<Vec<u8>>> {
    static ROOT: OnceLock<Mutex<Option<Vec<u8>>>> = OnceLock::new();
    ROOT.get_or_init(Default::default)
}

/// Trust one extra DER root for outbound TLS, so test servers with
/// self-signed certificates verify. No compatibility guarantee.
#[cfg(celld_internal_tests)]
#[doc(hidden)]
pub fn test_extra_tls_root(der: Vec<u8>) {
    *test_root().lock().unwrap() = Some(der);
}

// Rebuilt per handshake only under the internal-tests cfg, where the
// injected root must be visible; production caches the connector.
#[cfg(celld_internal_tests)]
fn tls_connector() -> tokio_rustls::TlsConnector {
    build_tls_connector(test_root().lock().unwrap().clone())
}

#[cfg(not(celld_internal_tests))]
fn tls_connector() -> tokio_rustls::TlsConnector {
    static CONNECTOR: OnceLock<tokio_rustls::TlsConnector> = OnceLock::new();
    CONNECTOR.get_or_init(|| build_tls_connector(None)).clone()
}

fn build_tls_connector(extra_root: Option<Vec<u8>>) -> tokio_rustls::TlsConnector {
    let mut roots = crate::tls_roots::store();
    if let Some(der) = extra_root {
        let _ = roots.add(rustls::pki_types::CertificateDer::from(der));
    }
    let config = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    tokio_rustls::TlsConnector::from(Arc::new(config))
}

async fn handshake(stream: Duplex, host: String) -> Result<Duplex, String> {
    let name = rustls::pki_types::ServerName::try_from(host)
        .map_err(|error| format!("invalid TLS server name: {error}"))?;
    let tls = tls_connector()
        .connect(name, stream)
        .await
        .map_err(|error| format!("TLS handshake failed: {error}"))?;
    Ok(Box::new(tls))
}

#[derive(serde::Deserialize)]
struct ConnectArgs {
    hostname: String,
    port: u16,
    secure: bool,
    #[serde(default)]
    expected_host: Option<String>,
}

pub(super) fn op_tcp_connect(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    match &actor_runtime_state(scope).egress {
        EgressPolicy::Allow => {}
        EgressPolicy::Deny => {
            return loader_throw(
                scope,
                "This worker is not permitted to access the internet via global functions.",
            );
        }
        // A Fetcher is still an authority boundary for sockets. celld's
        // service protocol has no bidirectional CONNECT tunnel, so refusing is
        // required: a direct TcpStream here would silently bypass the broker.
        EgressPolicy::Broker(_) => {
            return loader_throw(
                scope,
                "A globalOutbound Fetcher cannot broker connect() in celld.",
            );
        }
    }
    let raw = args.get(0).to_rust_string_lossy(scope);
    let request: ConnectArgs = match serde_json::from_str(&raw) {
        Ok(request) => request,
        Err(error) => return loader_throw(scope, &format!("connect(): {error}")),
    };
    // The dial takes the node's egress rule, as `fetch` does, and the
    // calling object's own container port (`getTcpPort().connect()`) is let
    // through as it is there.
    let context = event_context(scope);
    let egress = socket_egress(|| own_container_address(&context, &request.hostname, request.port));
    // The id exists before the connection does, so the request context
    // can own the socket even if the event ends mid-connect.
    let id = next_id();
    // Owned and freed by one context: the one whose code opened it.
    context.tcp_sockets.lock().unwrap().push(id);
    let gate = egress_gate_request(&context, celld_logic::Channel::Tcp);
    let owner = Arc::downgrade(&context);
    let async_id = asyncrt::enqueue(async move {
        await_egress_gate(gate).await?;
        let stream = match egress.connect(&request.hostname, request.port).await {
            Ok(stream) => stream,
            // The refusal as it stands, so it reads `egress refused:` first.
            Err(crate::egress::DialError::Refused(refused)) => return Err(refused.0),
            Err(crate::egress::DialError::Io(error)) => {
                return Err(format!(
                    "connection to {}:{} failed: {error}",
                    request.hostname, request.port
                ))
            }
        };
        let remote = stream.peer_addr().map(|a| a.to_string()).ok();
        let local = stream.local_addr().map(|a| a.to_string()).ok();
        let mut stream: Duplex = Box::new(stream);
        if request.secure {
            let host = request.expected_host.unwrap_or(request.hostname);
            stream = handshake(stream, host).await?;
        }
        insert(id, stream, owner);
        Ok::<String, String>(
            serde_json::json!({
                "id": id,
                "remoteAddress": remote,
                "localAddress": local,
            })
            .to_string(),
        )
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_tcp_read(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let context = event_context(scope);
    let half = owned(id, &context, |socket| socket.read.clone());
    let async_id = asyncrt::enqueue(async move {
        let half = half.ok_or("socket is closed")?;
        let mut guard = half.lock().await;
        let read = guard.as_mut().ok_or("socket is closed")?;
        let mut buffer = vec![0u8; 16 * 1024];
        let n = read
            .read(&mut buffer)
            .await
            .map_err(|error| format!("read failed: {error}"))?;
        buffer.truncate(n);
        Ok::<Vec<u8>, String>(buffer)
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_tcp_write(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let Some(bytes) = view_bytes(args.get(1)) else {
        return loader_throw(scope, "socket write needs bytes");
    };
    let context = event_context(scope);
    let half = owned(id, &context, |socket| socket.write.clone());
    let gate = egress_gate_request(&context, celld_logic::Channel::Tcp);
    let async_id = asyncrt::enqueue(async move {
        await_egress_gate(gate).await?;
        let half = half.ok_or("socket is closed")?;
        let mut guard = half.lock().await;
        let write = guard.as_mut().ok_or("socket is closed")?;
        write
            .write_all(&bytes)
            .await
            .map_err(|error| format!("write failed: {error}"))?;
        write
            .flush()
            .await
            .map_err(|error| format!("flush failed: {error}"))?;
        Ok::<String, String>(String::new())
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_tcp_shutdown(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let context = event_context(scope);
    let half = owned(id, &context, |socket| socket.write.clone());
    let gate = egress_gate_request(&context, celld_logic::Channel::Tcp);
    let async_id = asyncrt::enqueue(async move {
        await_egress_gate(gate).await?;
        let half = half.ok_or("socket is closed")?;
        let mut guard = half.lock().await;
        let write = guard.as_mut().ok_or("socket is closed")?;
        write
            .shutdown()
            .await
            .map_err(|error| format!("shutdown failed: {error}"))?;
        Ok::<String, String>(String::new())
    });
    rv.set(promise_for(scope, async_id));
}

/// `__tcp_foreign(id)`: whether socket `id` is open and another request's.
/// The socket's streams ask before taking a call, so a call from another
/// request is refused at once and the owner's stream stays usable.
pub(super) fn op_tcp_foreign(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let context = event_context(scope);
    let open = registry().lock().unwrap().contains_key(&id);
    let foreign = open && owned(id, &context, |_| ()).is_none();
    rv.set(v8::Boolean::new(scope, foreign).into());
}

pub(super) fn op_tcp_close(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let context = event_context(scope);
    if owned(id, &context, |_| ()).is_some() {
        free(id);
    }
}

#[derive(serde::Deserialize)]
struct StartTlsArgs {
    id: u64,
    host: String,
}

pub(super) fn op_tcp_starttls(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let raw = args.get(0).to_rust_string_lossy(scope);
    let request: StartTlsArgs = match serde_json::from_str(&raw) {
        Ok(request) => request,
        Err(error) => return loader_throw(scope, &format!("startTls(): {error}")),
    };
    let context = event_context(scope);
    if owned(request.id, &context, |_| ()).is_none() {
        return loader_throw(scope, "startTls(): socket is closed");
    }
    let new_id = next_id();
    context.tcp_sockets.lock().unwrap().push(new_id);
    let gate = egress_gate_request(&context, celld_logic::Channel::Tcp);
    let owner = Arc::downgrade(&context);
    let async_id = asyncrt::enqueue(async move {
        await_egress_gate(gate).await?;
        // The plaintext socket remains registered while the gate waits so the
        // event cleanup can close it. Consume it only when the TLS handshake can
        // start, and make every later operation on the old id fail.
        let taken = registry().lock().unwrap().remove(&request.id);
        let socket = taken.ok_or("socket is closed")?;
        let read = socket.read.lock().await.take().ok_or("socket is closed")?;
        let write = socket.write.lock().await.take().ok_or("socket is closed")?;
        let stream = read.unsplit(write);
        let stream = handshake(stream, request.host).await?;
        insert(new_id, stream, owner);
        Ok::<String, String>(serde_json::json!({ "id": new_id }).to_string())
    });
    rv.set(promise_for(scope, async_id));
}
