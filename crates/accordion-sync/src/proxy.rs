//! The browser's way to the server (decision 25 in the `accordion` repo's
//! `docs/decisions`).
//!
//! The desktop app runs this small proxy on `127.0.0.1` and points the
//! computer's proxy setup script setting at the script it serves. The
//! script sends only the app's servers' names here, and everything else
//! direct. The proxy carries a browser's `CONNECT` to one of those servers
//! the way the account's own requests go: directly at home, through the
//! account's tunnel away. The browser's TLS session runs all the way to the
//! server, so the proxy only ever sees encrypted bytes.
//!
//! It runs on a thread and runtime of its own, apart from syncing, so a
//! stuck sync can't leave the script's address taking connections without
//! answering. Firefox waits on such a script without end.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, Semaphore, oneshot, watch};

use crate::Client;

/// The script's path on the proxy.
pub const SCRIPT_PATH: &str = "/accordion.pac";

/// The longest request head the proxy reads.
const MAX_HEAD: usize = 8 * 1024;

/// How long a browser gets to send its request.
const HEAD_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a connection waits for an account that's still starting, such
/// as right after the app starts.
const STARTING_TIMEOUT: Duration = Duration::from_secs(20);

/// How many browser connections the proxy carries at once.
const MAX_CONNECTIONS: usize = 512;

/// The proxy. Dropping it stops it.
pub struct Proxy {
    port: u16,
    shared: Arc<Shared>,
    stop: Option<oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

struct Shared {
    accounts: Mutex<HashMap<String, Account>>,
    /// Told whenever an account's client arrives.
    changed: Notify,
    /// How many connections the proxy has carried to a server.
    carried: AtomicU64,
}

impl Shared {
    fn accounts(&self) -> MutexGuard<'_, HashMap<String, Account>> {
        self.accounts.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// An account the proxy carries connections for.
struct Account {
    /// The server's name, in lowercase.
    host: String,
    port: u16,
    /// The account's own client, so connections share its route and its
    /// tunnel. `None` while the account is starting.
    client: Option<Client>,
    /// Dropped when the account's client is replaced or forgotten, which
    /// ends the connections it carries. A browser then connects again
    /// through the new client, such as the app's own tunnel after a
    /// setup's temporary one.
    ended: watch::Sender<()>,
}

impl Proxy {
    /// Starts the proxy on a free port of `127.0.0.1`.
    pub fn start() -> io::Result<Self> {
        Self::start_on(0)
    }

    /// Starts the proxy on `port` of `127.0.0.1`, or a free one for 0. On
    /// macOS, changing the proxy setting needs an admin's password, so the
    /// app there keeps the port its setting already names.
    pub fn start_on(port: u16) -> io::Result<Self> {
        let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, port))?;
        listener.set_nonblocking(true)?;
        let port = listener.local_addr()?.port();
        let shared = Arc::new(Shared {
            accounts: Mutex::new(HashMap::new()),
            changed: Notify::new(),
            carried: AtomicU64::new(0),
        });
        let (stop, stopped) = oneshot::channel();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("accordion-proxy")
            .enable_all()
            .build()?;
        let serving = Arc::clone(&shared);
        let thread = std::thread::Builder::new()
            .name("accordion-proxy".into())
            .spawn(move || {
                runtime.block_on(async move {
                    let listener = match TcpListener::from_std(listener) {
                        Ok(listener) => listener,
                        Err(_) => return,
                    };
                    tokio::select! {
                        () = serve(listener, port, serving) => {}
                        _ = stopped => {}
                    }
                });
                runtime.shutdown_background();
            })?;
        Ok(Self {
            port,
            shared,
            stop: Some(stop),
            thread: Some(thread),
        })
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    /// The script's address, for the computer's proxy setting. It ends
    /// in a version that changes with the servers listed, since browsers
    /// read the script again when the setting changes, not when the
    /// script does.
    pub fn script_url(&self) -> String {
        // FNV-1a, which is enough to tell lists apart.
        let version = hosts(&self.shared)
            .iter()
            .flat_map(|host| host.bytes().chain([0]))
            .fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
                (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
            });
        format!(
            "http://127.0.0.1:{}{SCRIPT_PATH}?v={:08x}",
            self.port, version as u32
        )
    }

    /// Lists an account's server in the script before its client is ready,
    /// such as while the app starts, so a browser that reads the script
    /// early still sends the server here. Its connections wait for
    /// [`serve`](Self::serve). `server` is an address such as
    /// `https://ourhome.dedyn.io`; a plain HTTP development server isn't
    /// listed.
    pub fn expect(&self, account: &str, server: &str) {
        let Ok(uri) = server.trim().parse::<hyper::Uri>() else {
            return;
        };
        let Some(host) = uri.host().filter(|host| valid_host(host)) else {
            return;
        };
        if uri.scheme_str() != Some("https") {
            return;
        }
        let mut accounts = self.shared.accounts();
        let entry = accounts.entry(account.to_owned()).or_insert(Account {
            host: String::new(),
            port: 0,
            client: None,
            ended: watch::Sender::new(()),
        });
        entry.host = host.to_ascii_lowercase();
        entry.port = uri.port_u16().unwrap_or(443);
    }

    /// Carries connections for an account through its own client, which
    /// shares its route and tunnel with the account's syncing. Connections
    /// carried through a client it replaces end.
    pub fn serve(&self, account: &str, client: Client) {
        if !client.is_https() || !valid_host(client.host()) {
            self.forget(account);
            return;
        }
        self.shared.accounts().insert(
            account.to_owned(),
            Account {
                host: client.host().to_ascii_lowercase(),
                port: client.port(),
                client: Some(client),
                ended: watch::Sender::new(()),
            },
        );
        self.shared.changed.notify_waiters();
    }

    /// Stops carrying connections for an account, and ends the ones it's
    /// carrying.
    pub fn forget(&self, account: &str) {
        self.shared.accounts().remove(account);
        self.shared.changed.notify_waiters();
    }

    /// Whether any account's server is listed in the script.
    pub fn has_servers(&self) -> bool {
        !self.shared.accounts().is_empty()
    }

    /// How many connections the proxy has carried to a server since it
    /// started.
    pub fn carried(&self) -> u64 {
        self.shared.carried.load(Ordering::Relaxed)
    }

    /// The script, as the proxy serves it now.
    pub fn script(&self) -> String {
        script(self.port, &self.shared)
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Whether `host` is a name the script can hold as it is: letters, digits,
/// dots, and hyphens, as DNS names are.
fn valid_host(host: &str) -> bool {
    !host.is_empty()
        && host.len() <= 253
        && host
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'.' || byte == b'-')
}

/// The servers' names, sorted, each once.
fn hosts(shared: &Shared) -> Vec<String> {
    let mut hosts: Vec<String> = shared
        .accounts()
        .values()
        .map(|account| account.host.clone())
        .collect();
    hosts.sort();
    hosts.dedup();
    hosts
}

/// The proxy setup script: each server's name to this proxy, then direct
/// if the proxy is gone, such as after the app quits, which still reaches
/// the server at home. Everything else goes direct.
fn script(port: u16, shared: &Shared) -> String {
    let hosts = hosts(shared);
    let mut script = String::from(
        "// Accordion's desktop app sends its servers here, so they work away from home too.\n\
         function FindProxyForURL(url, host) {\n  host = host.toLowerCase();\n",
    );
    if !hosts.is_empty() {
        let names: Vec<String> = hosts.iter().map(|host| format!("\"{host}\"")).collect();
        let _ = writeln!(
            script,
            "  if ([{}].indexOf(host) >= 0) return \"PROXY 127.0.0.1:{port}; DIRECT\";",
            names.join(", ")
        );
    }
    script.push_str("  return \"DIRECT\";\n}\n");
    script
}

async fn serve(listener: TcpListener, port: u16, shared: Arc<Shared>) {
    let limit = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    loop {
        let Ok((stream, peer)) = listener.accept().await else {
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        };
        let Ok(permit) = Arc::clone(&limit).try_acquire_owned() else {
            continue;
        };
        let shared = Arc::clone(&shared);
        tokio::spawn(async move {
            let _ = handle(stream, peer, port, &shared).await;
            drop(permit);
        });
    }
}

/// A browser's request, as far as the proxy needs it.
#[derive(Debug, PartialEq, Eq)]
enum Request {
    /// `CONNECT host:port`.
    Connect {
        host: String,
        port: u16,
    },
    /// `GET /path`, with its `Host` header.
    Local {
        path: String,
        host: Option<String>,
    },
    /// A plain HTTP request for another site, such as `GET http://host/`.
    Plain {
        host: String,
        path: String,
    },
    Other,
}

async fn handle(
    mut stream: TcpStream,
    peer: SocketAddr,
    port: u16,
    shared: &Shared,
) -> io::Result<()> {
    // Only programs on this computer, though the listener allows nothing
    // else anyway.
    if !peer.ip().is_loopback() {
        return Ok(());
    }
    stream.set_nodelay(true)?;
    let (head, rest) = match tokio::time::timeout(HEAD_TIMEOUT, read_head(&mut stream)).await {
        Ok(Ok(Some(read))) => read,
        _ => return reply(&mut stream, "400 Bad Request", "text/plain", "").await,
    };
    match parse(&head) {
        Request::Local { path, host } => {
            // Pages can't read the script from another site's name that
            // points here, so they can't learn the server's name.
            let ours = host.as_deref().is_some_and(|host| {
                host == format!("127.0.0.1:{port}") || host == format!("localhost:{port}")
            });
            // A query, such as the app's `?v=` that makes browsers read a
            // changed script again, doesn't matter.
            let path = path.split('?').next().unwrap_or_default();
            if path == SCRIPT_PATH && ours {
                let script = script(port, shared);
                reply(
                    &mut stream,
                    "200 OK",
                    "application/x-ns-proxy-autoconfig",
                    &script,
                )
                .await
            } else {
                reply(&mut stream, "404 Not Found", "text/plain", "").await
            }
        }
        Request::Connect { host, port } => {
            let Some((client, ended)) = client_for(shared, &host, port).await else {
                return reply(&mut stream, "403 Forbidden", "text/plain", "").await;
            };
            let mut server = match client.open_stream().await {
                Ok(server) => server,
                Err(_) => return reply(&mut stream, "502 Bad Gateway", "text/plain", "").await,
            };
            stream
                .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                .await?;
            shared.carried.fetch_add(1, Ordering::Relaxed);
            if !rest.is_empty() {
                server.write_all(&rest).await?;
            }
            carry(stream, server, ended).await
        }
        // A plain address for a server, such as one typed without
        // `https://`, goes to its HTTPS address.
        Request::Plain { host, path } if listed(shared, &host) => {
            let location = format!("https://{host}{path}");
            let head = format!(
                "HTTP/1.1 308 Permanent Redirect\r\nLocation: {location}\r\n\
                 Content-Length: 0\r\nConnection: close\r\n\r\n"
            );
            stream.write_all(head.as_bytes()).await?;
            stream.shutdown().await
        }
        Request::Plain { .. } => reply(&mut stream, "403 Forbidden", "text/plain", "").await,
        Request::Other => reply(&mut stream, "405 Method Not Allowed", "text/plain", "").await,
    }
}

/// Reads up to the blank line that ends a request's head. Returns the head
/// and anything read after it.
async fn read_head(stream: &mut TcpStream) -> io::Result<Option<(String, Vec<u8>)>> {
    let mut buffer = Vec::with_capacity(1024);
    let mut chunk = [0; 1024];
    loop {
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return Ok(None);
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            let rest = buffer.split_off(end + 4);
            return Ok(String::from_utf8(buffer).ok().map(|head| (head, rest)));
        }
        if buffer.len() > MAX_HEAD {
            return Ok(None);
        }
    }
}

fn parse(head: &str) -> Request {
    let mut lines = head.split("\r\n");
    let mut first = lines.next().unwrap_or_default().split(' ');
    let (Some(method), Some(target), Some(version)) = (first.next(), first.next(), first.next())
    else {
        return Request::Other;
    };
    if !version.starts_with("HTTP/1.") || first.next().is_some() {
        return Request::Other;
    }
    match method {
        "CONNECT" => {
            let Some((host, port)) = target.rsplit_once(':') else {
                return Request::Other;
            };
            match port.parse() {
                Ok(port) if valid_host(host) => Request::Connect {
                    host: host.to_ascii_lowercase(),
                    port,
                },
                _ => Request::Other,
            }
        }
        _ if target.starts_with('/') => {
            let host = lines.find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.trim()
                    .eq_ignore_ascii_case("host")
                    .then(|| value.trim().to_ascii_lowercase())
            });
            if method == "GET" {
                Request::Local {
                    path: target.to_owned(),
                    host,
                }
            } else {
                Request::Other
            }
        }
        "GET" | "HEAD" => {
            let Some(after) = target.strip_prefix("http://") else {
                return Request::Other;
            };
            let (authority, path) = after
                .find('/')
                .map_or((after, "/"), |slash| (&after[..slash], &after[slash..]));
            let host = authority
                .rsplit_once(':')
                .map_or(authority, |(host, _)| host)
                .to_ascii_lowercase();
            if valid_host(&host) && !path.contains(['\r', '\n']) {
                Request::Plain {
                    host,
                    path: path.to_owned(),
                }
            } else {
                Request::Other
            }
        }
        _ => Request::Other,
    }
}

fn listed(shared: &Shared, host: &str) -> bool {
    shared
        .accounts()
        .values()
        .any(|account| account.host == host)
}

/// The client for a server's name and port, waiting a while for an account
/// that's still starting. `None` for anything that isn't one of the app's
/// servers.
async fn client_for(
    shared: &Shared,
    host: &str,
    port: u16,
) -> Option<(Client, watch::Receiver<()>)> {
    let wait = async {
        loop {
            let changed = shared.changed.notified();
            let mut changed = std::pin::pin!(changed);
            changed.as_mut().enable();
            {
                let accounts = shared.accounts();
                let mut matching = accounts
                    .values()
                    .filter(|account| account.host == host && account.port == port)
                    .peekable();
                matching.peek()?;
                if let Some(found) = matching.find_map(|account| {
                    let client = account.client.clone()?;
                    Some((client, account.ended.subscribe()))
                }) {
                    return Some(found);
                }
            }
            changed.await;
        }
    };
    tokio::time::timeout(STARTING_TIMEOUT, wait)
        .await
        .ok()
        .flatten()
}

/// Carries bytes both ways until either side closes, or the client it
/// came through is replaced or forgotten.
async fn carry(
    mut browser: impl AsyncRead + AsyncWrite + Unpin,
    mut server: impl AsyncRead + AsyncWrite + Unpin,
    mut ended: watch::Receiver<()>,
) -> io::Result<()> {
    tokio::select! {
        carried = tokio::io::copy_bidirectional(&mut browser, &mut server) => carried.map(|_| ()),
        // Only an error says the sender is gone.
        () = async { while ended.changed().await.is_ok() {} } => Ok(()),
    }
}

async fn reply(stream: &mut TcpStream, status: &str, kind: &str, body: &str) -> io::Result<()> {
    let head = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {kind}\r\nContent-Length: {}\r\n\
         Cache-Control: no-store\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(body.as_bytes()).await?;
    stream.shutdown().await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_requests() {
        assert_eq!(
            parse("CONNECT OurHome.dedyn.io:443 HTTP/1.1\r\nHost: ourhome.dedyn.io:443\r\n\r\n"),
            Request::Connect {
                host: "ourhome.dedyn.io".into(),
                port: 443
            }
        );
        assert_eq!(
            parse("GET /accordion.pac HTTP/1.1\r\nhost: 127.0.0.1:5000\r\n\r\n"),
            Request::Local {
                path: "/accordion.pac".into(),
                host: Some("127.0.0.1:5000".into())
            }
        );
        assert_eq!(
            parse("GET http://ourhome.dedyn.io/drive?x=1 HTTP/1.1\r\n\r\n"),
            Request::Plain {
                host: "ourhome.dedyn.io".into(),
                path: "/drive?x=1".into()
            }
        );
        assert_eq!(
            parse("GET http://ourhome.dedyn.io HTTP/1.1\r\n\r\n"),
            Request::Plain {
                host: "ourhome.dedyn.io".into(),
                path: "/".into()
            }
        );
        for other in [
            "CONNECT ourhome.dedyn.io HTTP/1.1",
            "CONNECT [::1]:443 HTTP/1.1",
            "CONNECT a\"b:443 HTTP/1.1",
            "POST /accordion.pac HTTP/1.1",
            "GET ftp://ourhome.dedyn.io/ HTTP/1.1",
            "GET / HTTP/2",
            "nonsense",
        ] {
            assert_eq!(
                parse(&format!("{other}\r\n\r\n")),
                Request::Other,
                "{other}"
            );
        }
    }

    #[test]
    fn lists_only_the_apps_https_servers_in_the_script() {
        let proxy = Proxy::start().unwrap();
        assert!(!proxy.has_servers());
        assert!(!proxy.script().contains("PROXY"));
        proxy.expect("a", "https://OurHome.dedyn.io");
        proxy.expect("b", "https://ourhome.dedyn.io/");
        proxy.expect("c", "http://127.0.0.1:8080");
        proxy.expect("d", "https://bad\"name.example");
        let script = proxy.script();
        assert!(script.contains(&format!(
            "if ([\"ourhome.dedyn.io\"].indexOf(host) >= 0) return \"PROXY 127.0.0.1:{}; DIRECT\";",
            proxy.port()
        )));
        assert!(!script.contains("8080"));
        assert!(!script.contains("bad"));
        let listed = proxy.script_url();
        proxy.forget("a");
        assert_eq!(proxy.script_url(), listed, "the same names");
        proxy.forget("b");
        assert!(!proxy.has_servers());
        assert_ne!(proxy.script_url(), listed);
        assert!(listed.starts_with(&format!(
            "http://127.0.0.1:{}/accordion.pac?v=",
            proxy.port()
        )));
    }
}
