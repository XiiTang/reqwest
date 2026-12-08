#![cfg(all(not(target_arch = "wasm32"), feature = "socks", feature = "__rustls"))]
use hyper_util::client::legacy::connect::OwnedTransport;
use std::{
    cell::Cell,
    future::Future,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
trait Io: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Io for T {}
type BoxIo = Box<dyn Io>;
#[derive(Clone, Default)]
struct Tasks(Arc<TaskState>);
#[derive(Default)]
struct TaskState {
    live: AtomicUsize,
    changed: tokio::sync::Notify,
}
struct TaskDone(Tasks);
impl Drop for TaskDone {
    fn drop(&mut self) {
        self.0 .0.live.fetch_sub(1, Ordering::SeqCst);
        self.0 .0.changed.notify_waiters();
    }
}
impl<F: Future + Send + 'static> hyper::rt::Executor<F> for Tasks
where
    F::Output: Send,
{
    fn execute(&self, future: F) {
        self.0.live.fetch_add(1, Ordering::SeqCst);
        let task = TaskDone(self.clone());
        tokio::spawn(async move {
            let _task = task;
            let _ = future.await;
        });
    }
}
impl Tasks {
    async fn idle(&self) {
        loop {
            let changed = self.0.changed.notified();
            if self.0.live.load(Ordering::SeqCst) == 1 {
                return;
            }
            changed.await;
        }
    }
}
#[derive(Default)]
struct Account {
    live: AtomicUsize,
    changed: tokio::sync::Notify,
}
struct Permit(Arc<Account>, Cell<()>);
impl Drop for Permit {
    fn drop(&mut self) {
        self.0.live.fetch_sub(1, Ordering::SeqCst);
        self.0.changed.notify_waiters();
    }
}
impl Account {
    async fn closed(&self) {
        loop {
            let changed = self.changed.notified();
            if self.live.load(Ordering::SeqCst) == 0 {
                return;
            }
            changed.await;
        }
    }
}
fn tls() -> tokio_rustls::TlsAcceptor {
    let rcgen::CertifiedKey { cert, signing_key } = rcgen::generate_simple_self_signed(vec![
        "localhost".into(),
        "127.0.0.1".into(),
        "channel.invalid".into(),
    ])
    .unwrap();
    #[allow(deprecated)] // rustls 0.23.48: ring lacks post-quantum key exchange
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(
        vec![cert.der().clone()],
        rustls::pki_types::PrivatePkcs8KeyDer::from(signing_key.serialize_der()).into(),
    )
    .unwrap();
    tokio_rustls::TlsAcceptor::from(Arc::new(config))
}
async fn head(io: &mut BoxIo) -> String {
    let mut bytes = Vec::new();
    while !bytes.ends_with(b"\r\n\r\n") {
        assert!(bytes.len() < 8192);
        bytes.push(io.read_u8().await.unwrap());
    }
    String::from_utf8(bytes).unwrap()
}
#[derive(Clone, Copy, Debug)]
enum Backend {
    Rustls,
    #[cfg(feature = "__native-tls")]
    Native,
}
fn backend(builder: reqwest::ClientBuilder, which: Backend) -> reqwest::ClientBuilder {
    match which {
        Backend::Rustls => builder.tls_backend_rustls(),
        #[cfg(feature = "__native-tls")]
        Backend::Native => builder.tls_backend_native(),
    }
}
fn backends() -> Vec<Backend> {
    vec![
        Backend::Rustls,
        #[cfg(feature = "__native-tls")]
        Backend::Native,
    ]
}
async fn http(mut io: BoxIo, n: usize) {
    for _ in 0..n {
        assert!(head(&mut io).await.starts_with("GET "));
        io.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
            .await
            .unwrap();
    }
    match io.read(&mut [0]).await {
        Ok(0) => (),
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset
            ) => {}
        result => panic!("expected physical close after client drop: {result:?}"),
    }
}
#[tokio::test]
async fn ssh_style_owned_dialer_keeps_channel_memory() {
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        for backend_kind in backends() {
            for secure in [false, true] {
                let acceptor = tls();
                let memory = Arc::new(Account::default());
                let held = memory.clone();
                let tasks = Tasks::default();
                let (peers, mut peer) = tokio::sync::mpsc::unbounded_channel();
                let client = backend(reqwest::Client::builder(), backend_kind)
                    .no_proxy()
                    .http1_only()
                    .pool_idle_timeout(None)
                    .executor(tasks.clone())
                    .tls_danger_accept_invalid_certs(true)
                    .dialer(move |_| {
                        let (io, other) = tokio::io::duplex(4096);
                        peers.send(other).unwrap();
                        held.live.fetch_add(1, Ordering::SeqCst);
                        std::future::ready(Ok::<_, std::io::Error>(OwnedTransport::new(
                            io,
                            Permit(held.clone(), Cell::new(())),
                        )))
                    })
                    .build()
                    .unwrap();
                let server = tokio::spawn(async move {
                    let mut io: BoxIo = Box::new(peer.recv().await.unwrap());
                    if secure {
                        io = Box::new(acceptor.accept(io).await.unwrap());
                    }
                    http(io, 1).await;
                });
                let response = client
                    .get(format!(
                        "{}://channel.invalid/",
                        if secure { "https" } else { "http" }
                    ))
                    .send()
                    .await
                    .unwrap();
                drop(response);
                tasks.idle().await;
                assert_eq!(memory.live.load(Ordering::SeqCst), 1);
                drop(client);
                server.await.unwrap();
                memory.closed().await;
            }
        }
    })
    .await
    .unwrap();
}
