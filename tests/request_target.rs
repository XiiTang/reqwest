#![cfg(not(target_arch = "wasm32"))]
#![cfg(not(feature = "rustls-no-provider"))]
mod support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use support::server;

#[tokio::test]
async fn exact_target_keeps_dot_segments_and_query_octets() {
    let server = server::http(move |req| async move {
        assert_eq!(
            req.uri().path_and_query().unwrap().as_str(),
            "/bucket/folder/../%2E%2E/./file.txt?x-id=PutObject&name=O'Reilly&q=caf\u{e9}"
        );
        http::Response::default()
    });
    // The URL alone would send `/bucket/file.txt?...name=O%27Reilly&q=caf%C3%A9`.
    let url = format!(
        "http://{}/bucket/file.txt?x-id=PutObject&name=O'Reilly&q=caf\u{e9}",
        server.addr()
    );
    let response = reqwest::Client::new()
        .put(&url)
        .exact_path_and_query(
            "/bucket/folder/../%2E%2E/./file.txt?x-id=PutObject&name=O'Reilly&q=caf\u{e9}",
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
}

#[tokio::test]
async fn exact_target_rejects_a_fragment_or_relative_path() {
    for path in ["bucket/file", "/bucket#f", "/bucket?x=1#f"] {
        let error = reqwest::Client::new()
            .get("http://127.0.0.1/")
            .exact_path_and_query(path)
            .send()
            .await
            .unwrap_err();
        assert!(error.is_builder(), "{path}");
    }
}

#[tokio::test]
async fn dispatch_guard_refuses_before_sending_and_permits_when_valid() {
    let received = Arc::new(AtomicUsize::new(0));
    let seen = received.clone();
    let server = server::http(move |_| {
        seen.fetch_add(1, Ordering::SeqCst);
        async { http::Response::default() }
    });
    let client = reqwest::Client::new();
    let url = format!("http://{}/", server.addr());
    let refused = client
        .get(&url)
        .dispatch_guard(|| Err::<(), _>("credential expired"))
        .send()
        .await
        .unwrap_err();
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(&refused);
    let mut found = false;
    while let Some(error) = source {
        found |= error.to_string() == "credential expired";
        source = error.source();
    }
    assert!(found, "{refused:?}");
    assert_eq!(received.load(Ordering::SeqCst), 0);
    client
        .get(&url)
        .dispatch_guard(|| Ok::<(), &'static str>(()))
        .send()
        .await
        .unwrap();
    assert_eq!(received.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn trailer_offer_is_marked_per_request_on_one_connection() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let peer = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        drop(listener);
        let mut socket = BufReader::new(socket);
        for marked in [true, false] {
            let mut offers = Vec::new();
            let mut options = Vec::new();
            loop {
                let mut line = String::new();
                assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':') {
                    if name.eq_ignore_ascii_case("te") {
                        offers.push(value.trim().to_owned());
                    } else if name.eq_ignore_ascii_case("connection") {
                        options.extend(value.split(',').map(|s| s.trim().to_ascii_lowercase()));
                    }
                }
            }
            assert_eq!(offers, ["trailers"]);
            assert_eq!(options.iter().filter(|s| *s == "te").count(), usize::from(marked));
            socket.get_mut().write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx").await.unwrap();
        }
    });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    for marked in [true, false] {
        let request = client.get(&url).header("te", "trailers");
        let request = if marked { request.relay_trailers() } else { request };
        assert_eq!(request.send().await.unwrap().bytes().await.unwrap(), "x");
    }
    peer.await.unwrap();
}
