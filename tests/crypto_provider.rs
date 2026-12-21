//! `ClientBuilder::tls_crypto_provider` decides the provider of the client's
//! rustls configuration even when the process has installed another; without
//! it the client keeps using the process default. A loopback listener reads
//! each ClientHello and reports the key exchange groups it lists, which tell
//! the two providers apart: AWS-LC's default lists X25519MLKEM768 first and
//! ring's lists no post-quantum group.
#![cfg(all(not(target_arch = "wasm32"), feature = "__rustls-aws-lc-rs"))]
use std::sync::Arc;

/// Installs ring's provider as the process default, the one the explicit
/// provider must win over. Each test installs it; only the first succeeds.
fn install_ring_default() {
    #[allow(deprecated)] // rustls 0.23.48: ring lacks post-quantum key exchange
    let _ = rustls::crypto::ring::default_provider().install_default();
    assert!(rustls::crypto::CryptoProvider::get_default().is_some());
}

/// The groups the client listed in the first ClientHello of one HTTPS request.
async fn offered_groups(client: reqwest::Client) -> Vec<rustls::NamedGroup> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut acceptor = rustls::server::Acceptor::default();
        loop {
            acceptor.read_tls(&mut stream).unwrap();
            if let Some(accepted) = acceptor.accept().map_err(|(error, _)| error).unwrap() {
                return accepted
                    .client_hello()
                    .named_groups()
                    .expect("the ClientHello lists its groups")
                    .to_vec();
            }
        }
    });
    // The listener stops at the ClientHello, so the request itself fails.
    let _ = client
        .get(format!("https://127.0.0.1:{port}/"))
        .send()
        .await
        .unwrap_err();
    server.join().unwrap()
}

#[tokio::test]
async fn an_explicit_provider_is_used_instead_of_the_process_default() {
    install_ring_default();
    let client = reqwest::Client::builder()
        .no_proxy()
        .tls_backend_rustls()
        .tls_crypto_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .build()
        .unwrap();
    let offered = offered_groups(client).await;
    assert_eq!(offered.first(), Some(&rustls::NamedGroup::X25519MLKEM768));
}

#[tokio::test]
async fn without_one_the_process_default_is_used() {
    install_ring_default();
    let client = reqwest::Client::builder()
        .no_proxy()
        .tls_backend_rustls()
        .build()
        .unwrap();
    let offered = offered_groups(client).await;
    assert!(!offered.is_empty());
    assert!(
        !offered.contains(&rustls::NamedGroup::X25519MLKEM768),
        "{offered:?}"
    );
}
