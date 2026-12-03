//! Moving to another network: connections open on the old one end at once,
//! instead of waiting to time out, and the next request connects afresh.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use accordion_sync::Client;
use http_body_util::BodyExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// A development server on this computer that answers `/api/live` with a
/// stream that never sends anything, and `/api/session` the first time
/// with nothing at all, as a server on a network the computer has left
/// would. Returns its address and how many connections it accepted.
async fn server() -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let accepted = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&accepted);
    tokio::spawn(async move {
        let sessions = Arc::new(AtomicUsize::new(0));
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            count.fetch_add(1, Ordering::SeqCst);
            let sessions = Arc::clone(&sessions);
            tokio::spawn(async move {
                let mut buffer = [0; 4096];
                loop {
                    let Ok(read) = stream.read(&mut buffer).await else {
                        return;
                    };
                    if read == 0 {
                        return;
                    }
                    let request = String::from_utf8_lossy(&buffer[..read]).into_owned();
                    if request.starts_with("GET /api/live") {
                        let _ = stream
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\
                                  Transfer-Encoding: chunked\r\n\r\n",
                            )
                            .await;
                    } else if request.starts_with("GET /api/session")
                        && sessions.fetch_add(1, Ordering::SeqCst) > 0
                    {
                        let body = br#"{"user":{"username":"sam"}}"#;
                        let head = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                             Content-Length: {}\r\n\r\n",
                            body.len()
                        );
                        let _ = stream.write_all(head.as_bytes()).await;
                        let _ = stream.write_all(body).await;
                    }
                    // Anything else, including the first session request,
                    // gets no answer.
                }
            });
        }
    });
    (origin, accepted)
}

#[tokio::test]
async fn a_stream_open_on_the_old_network_ends_when_the_computer_moves() {
    let (origin, accepted) = server().await;
    let client = Client::new(&origin, None).unwrap();
    let mut live = client.live().await.unwrap();
    let waiting = tokio::spawn(async move { live.frame().await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!waiting.is_finished(), "the stream waits for news");

    let moved = Instant::now();
    client.network_changed().await;
    let ended = tokio::time::timeout(Duration::from_secs(2), waiting)
        .await
        .expect("the stream ends at once, not when it times out")
        .unwrap();
    assert!(
        matches!(ended, Some(Err(_))),
        "the stream ends with an error"
    );
    assert!(moved.elapsed() < Duration::from_secs(1));

    // The next request connects again, on the new network.
    drop(client.live().await.unwrap());
    assert_eq!(accepted.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_request_waiting_on_the_old_network_fails_at_once_and_the_next_works() {
    let (origin, accepted) = server().await;
    let client = Client::new(&origin, None).unwrap();
    let asking = tokio::spawn({
        let client = client.clone();
        async move { client.me().await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!asking.is_finished(), "the server hasn't answered");

    client.network_changed().await;
    let failed = tokio::time::timeout(Duration::from_secs(2), asking)
        .await
        .expect("the request fails at once, not after 60 seconds")
        .unwrap();
    let Err(err) = failed else {
        panic!("the server never answered");
    };
    assert!(err.is_temporary(), "trying again can work");

    let Ok(me) = client.me().await else {
        panic!("the next request reaches the server");
    };
    assert_eq!(me.username, "sam");
    assert_eq!(accepted.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn following_the_network_is_quiet_while_it_stays_the_same() {
    let (origin, _) = server().await;
    let client = Client::new(&origin, None).unwrap();
    let moves = Arc::new(AtomicUsize::new(0));
    let following = tokio::spawn({
        let client = client.clone();
        let moves = Arc::clone(&moves);
        async move {
            client
                .follow_network(move || {
                    moves.fetch_add(1, Ordering::SeqCst);
                })
                .await;
        }
    });
    // Two checks, three seconds apart, find the same local address.
    tokio::time::sleep(Duration::from_secs(7)).await;
    following.abort();
    assert_eq!(moves.load(Ordering::SeqCst), 0);
}
