//! The browser's proxy (decision 25), carrying a browser's TLS session to a
//! real HTTPS server on this computer, and refusing everything else.

use std::sync::Arc;
use std::time::Duration;

use accordion_sync::proxy::Proxy;
use accordion_sync::{Client, Reach};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

// The provider the client uses, which rustls 0.23.48 deprecates.
#[allow(deprecated)]
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// An HTTPS server for `localhost` that answers every request with
/// "hello", and its certificate.
async fn server() -> (u16, CertificateDer<'static>) {
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let cert = certified.cert.der().clone();
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
        certified.signing_key.serialize_der(),
    ));
    let config = rustls::ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.clone()], key)
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                let Ok(mut tls) = acceptor.accept(stream).await else {
                    return;
                };
                let mut buffer = [0; 1024];
                let _ = tls.read(&mut buffer).await;
                let _ = tls
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello",
                    )
                    .await;
                let _ = tls.shutdown().await;
            });
        }
    });
    (port, cert)
}

/// Sends `request` to the proxy and returns the first line of its answer,
/// and the stream.
async fn ask(proxy: &Proxy, request: &str) -> (String, TcpStream) {
    let mut stream = TcpStream::connect(("127.0.0.1", proxy.port()))
        .await
        .unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut head = Vec::new();
    let mut byte = [0; 1];
    while !head.ends_with(b"\r\n\r\n") {
        if stream.read(&mut byte).await.unwrap() == 0 {
            break;
        }
        head.push(byte[0]);
    }
    let head = String::from_utf8(head).unwrap();
    (head.lines().next().unwrap_or_default().to_owned(), stream)
}

async fn body(mut stream: TcpStream) -> String {
    let mut body = String::new();
    let _ = stream.read_to_string(&mut body).await;
    body
}

#[tokio::test]
async fn carries_a_browsers_tls_session_to_the_server() {
    let (port, cert) = server().await;
    let origin = format!("https://localhost:{port}");
    let client = Client::with_reach(
        &origin,
        None,
        Reach {
            trust: vec![cert.clone()],
            ..Reach::default()
        },
    )
    .unwrap();
    let proxy = Proxy::start().unwrap();
    proxy.serve("home", client);

    let (status, stream) = ask(
        &proxy,
        &format!("CONNECT localhost:{port} HTTP/1.1\r\nHost: localhost:{port}\r\n\r\n"),
    )
    .await;
    assert_eq!(status, "HTTP/1.1 200 Connection established");
    // The browser's own TLS session, checked against the server's
    // certificate, so the proxy only carries encrypted bytes.
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).unwrap();
    let config = rustls::ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
    let mut tls = connector
        .connect(ServerName::try_from("localhost").unwrap(), stream)
        .await
        .unwrap();
    tls.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut reply = String::new();
    let _ = tls.read_to_string(&mut reply).await;
    assert!(reply.ends_with("hello"), "{reply}");
    assert_eq!(proxy.carried(), 1);
}

#[tokio::test]
async fn refuses_other_sites_and_ports() {
    let (port, cert) = server().await;
    let client = Client::with_reach(
        &format!("https://localhost:{port}"),
        None,
        Reach {
            trust: vec![cert],
            ..Reach::default()
        },
    )
    .unwrap();
    let proxy = Proxy::start().unwrap();
    proxy.serve("home", client);
    for request in [
        "CONNECT example.com:443 HTTP/1.1\r\n\r\n".to_owned(),
        format!("CONNECT localhost:{} HTTP/1.1\r\n\r\n", port + 1),
        "GET http://example.com/ HTTP/1.1\r\nHost: example.com\r\n\r\n".to_owned(),
    ] {
        assert_eq!(
            ask(&proxy, &request).await.0,
            "HTTP/1.1 403 Forbidden",
            "{request}"
        );
    }
    assert_eq!(
        ask(&proxy, "POST / HTTP/1.1\r\n\r\n").await.0,
        "HTTP/1.1 405 Method Not Allowed"
    );
    // A plain address for the server goes to its HTTPS address.
    let (status, stream) = ask(
        &proxy,
        &format!("GET http://localhost:{port}/drive HTTP/1.1\r\nHost: localhost\r\n\r\n"),
    )
    .await;
    assert_eq!(status, "HTTP/1.1 308 Permanent Redirect");
    drop(stream);
}

#[tokio::test]
async fn serves_the_script_only_by_its_own_address() {
    let proxy = Proxy::start().unwrap();
    proxy.expect("home", "https://ourhome.dedyn.io");
    let port = proxy.port();
    let (status, stream) = ask(
        &proxy,
        &format!("GET /accordion.pac?v=3 HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n"),
    )
    .await;
    assert_eq!(status, "HTTP/1.1 200 OK");
    let script = body(stream).await;
    assert!(script.contains("\"ourhome.dedyn.io\""), "{script}");
    assert!(script.contains(&format!("PROXY 127.0.0.1:{port}; DIRECT")));
    // A web page whose name was pointed here can't read it.
    let (status, _) = ask(
        &proxy,
        "GET /accordion.pac HTTP/1.1\r\nHost: attacker.example\r\n\r\n",
    )
    .await;
    assert_eq!(status, "HTTP/1.1 404 Not Found");
}

/// On macOS the setting names the proxy's port, so the app starts it there
/// again, and the script works without a version.
#[tokio::test]
async fn starts_again_on_the_port_it_had() {
    let port = Proxy::start().unwrap().port();
    let proxy = Proxy::start_on(port).unwrap();
    assert_eq!(proxy.port(), port);
    proxy.expect("home", "https://ourhome.dedyn.io");
    let (status, stream) = ask(
        &proxy,
        &format!("GET /accordion.pac HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n"),
    )
    .await;
    assert_eq!(status, "HTTP/1.1 200 OK");
    assert!(body(stream).await.contains("\"ourhome.dedyn.io\""));
    // A port that's taken can't be had.
    assert!(Proxy::start_on(port).is_err());
}

#[tokio::test]
async fn waits_for_an_account_thats_starting() {
    let (port, cert) = server().await;
    let origin = format!("https://localhost:{port}");
    let proxy = Arc::new(Proxy::start().unwrap());
    proxy.expect("home", &origin);
    let later = Arc::clone(&proxy);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let client = Client::with_reach(
            &origin,
            None,
            Reach {
                trust: vec![cert],
                ..Reach::default()
            },
        )
        .unwrap();
        later.serve("home", client);
    });
    let (status, _) = ask(
        &proxy,
        &format!("CONNECT localhost:{port} HTTP/1.1\r\n\r\n"),
    )
    .await;
    assert_eq!(status, "HTTP/1.1 200 Connection established");
    // Once the account is gone, its server is refused.
    proxy.forget("home");
    let (status, _) = ask(
        &proxy,
        &format!("CONNECT localhost:{port} HTTP/1.1\r\n\r\n"),
    )
    .await;
    assert_eq!(status, "HTTP/1.1 403 Forbidden");
}

#[tokio::test]
async fn ends_connections_when_the_client_is_replaced() {
    let (port, cert) = server().await;
    let origin = format!("https://localhost:{port}");
    let client = || {
        Client::with_reach(
            &origin,
            None,
            Reach {
                trust: vec![cert.clone()],
                ..Reach::default()
            },
        )
        .unwrap()
    };
    let proxy = Proxy::start().unwrap();
    proxy.serve("setup", client());
    let (status, mut stream) = ask(
        &proxy,
        &format!("CONNECT localhost:{port} HTTP/1.1\r\n\r\n"),
    )
    .await;
    assert_eq!(status, "HTTP/1.1 200 Connection established");

    // The app has its own key now, so the setup's connections end, and
    // the browser connects again through the account's client.
    proxy.forget("setup");
    proxy.serve("home", client());
    let mut byte = [0; 1];
    let read = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut byte))
        .await
        .expect("the connection ended");
    assert!(matches!(read, Ok(0) | Err(_)));
    let (status, _) = ask(
        &proxy,
        &format!("CONNECT localhost:{port} HTTP/1.1\r\n\r\n"),
    )
    .await;
    assert_eq!(status, "HTTP/1.1 200 Connection established");
}
