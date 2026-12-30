# Boundless transport patch

Based on upstream `v0.13.5` (`de55373`), rebuilt from the `v0.13.4` patch set
(`436d792`).
Retain upstream history and licenses; keep application behavior outside this fork.

## Caller-supplied HTTP executor (2026-10-15)

`ClientBuilder::executor(exec)` passes the caller's executor to hyper-util's
legacy client, so its connection and pool tasks have the same owner as the
requests. Its bound matches that client's builder:
`E: hyper::rt::Executor<Pin<Box<dyn Future<Output = ()> + Send>>> + Send + Sync + Clone + 'static`.
Storage is `Arc<dyn Executor<BoxSendFuture> + Send + Sync>`, behind a cloneable
forwarder as in hyper-util; the default remains `TokioExecutor`. This option
does not change reqwest's separate blocking runtime or HTTP/3 implementation.

On macOS arm64 with Rust 1.97.0 and Boundless's pinned hyper/hyper-util/h2,
`cargo test --locked --no-default-features --features rustls,socks,http2
--test executor --test dialer --test proxy_tls --test request_target` passes
all 8 tests (exit 0). The executor regression takes the connection future
without running it, observes the request still pending, then runs it and
receives the response. Restoring the old hard-coded Tokio executor makes
that regression fail (exit 101). Existing dialer, TLS identity/resumption,
dispatch-guard and exact-path regressions pass.

Strict `cargo clippy --all-targets --locked --no-default-features --features
rustls,socks,http2 -- -D warnings` remains blocked (exit 101) by pre-existing
library and library-test lints, including `connect.rs`'s `non_minimal_cfg` and
the upstream test modules' `mixed_attributes_style`. No lint suppression or
baseline repair is part of this patch.

`src/connect.rs` separates HTTPS proxy TLS from the origin's client identity.
The proxy config offers no client certificate, uses a separate resumption store,
retains the server verifier, and serves both HTTP forwarding and HTTPS CONNECT.
Origin mTLS inside CONNECT retains its identity and resumption store.

The hyper-util dependency is fixed at `0.1.21` so Boundless's root Cargo patch cannot
be bypassed by an ordinary dependency update. Connection retries are controlled
by `ClientBuilder::retry_canceled_requests`; their default, DNS policy and
certificate trust retain the upstream behavior. hyper-util 0.1.21 encodes a
SOCKS4 request's empty USERID as its NUL terminator alone, so the
`socket_ownership` SOCKS4 peer reads that one byte.

Run the synthetic local TLS regression with:

```sh
cargo test --no-default-features --features rustls-no-provider --test proxy_tls
```

It checks both proxy paths, origin mTLS, proxy authentication and actual TLS session
resumption at both layers. The added CA and certificates exist only in the fixture.

Boundless consumes a full commit SHA. Before updating that pin, compare with the
upstream release, retain only still-needed changes, and run this regression plus
Boundless's transport tests. Remove the fork override when an official release
provides the same behavior and downstream regressions pass.

## Request dispatch guard and exact request target

`RequestBuilder::dispatch_guard` installs a caller-owned check that Hyper runs
immediately before dispatching this request's head, after pool, connection and
readiness waits. `RequestBuilder::exact_path_and_query` sends an absolute path
and query exactly as written, while the URL keeps the scheme and authority:
`.`/`..` segments and their percent-encoded forms that `Url` would resolve, and
query octets `Url` would percent-encode in an `http(s)` URL (`'` and non-ASCII,
url 2.5.8 `parser.rs:45-46`). Upstream builds the request target only from the
`Url`'s serialization (`try_uri(&url)` in `Client::execute_request`), and its
`http::Request` conversion re-parses the URI into a `Url` too, so no public API
sends a target the parser would change. Boundless uses the guard to reserve a
single-use upstream OAuth refresh token only when the request is actually
dispatched, the exact path for S3/OSS object keys, and the exact query for a
`b.forward` request, whose query goes on as the caller sent it (#368). Run
`cargo test --test request_target`.

Regression evidence on macOS arm64 through build-slot, on 3aae0ff7 (the
supplied-stream and selected-peer admission patch below), consumer patches
selecting Boundless's pinned hyper 7c685689, rustls, hyper-util ecef514b and h2:
`cargo test -p reqwest --no-default-features --features rustls,socks,http2
--config <consumer patches> --test socket_ownership --test socks_addresses
--test proxy_tls --test executor --test dialer --test request_target --test
dialer_info`: exit 0, nineteen passed;
`exact_target_keeps_dot_segments_and_query_octets` receives
`?x-id=PutObject&name=O'Reilly&q=café` raw where the `Url` alone sends
`O%27Reilly` and `caf%C3%A9`.


## SOCKS local DNS address attempts (2026-10-14)

Local DNS considers every supported address (IPv4 and IPv6 for SOCKS5; IPv4 for
SOCKS4), opening a fresh proxy connection for each failed/stalled CONNECT. A
configured connect timeout is the only bound: before each of several address
attempts, the time it leaves is divided among the addresses that remain, as
hyper-util's `HttpConnector` divides its own between addresses. Without one, an
attempt is bounded by nothing but its own outcome, and the next address is tried
only after it fails; no fixed duration stands in for a timeout nobody declared.
Single-address and proxy-DNS behavior retain the existing timeout contract. The
proxy connector's TCP Happy Eyeballs still owns dialing the proxy endpoint. Never
bypass the proxy or replay HTTP bytes. Remote DNS (SOCKS4a/SOCKS5h) sends the
original hostname exactly once. Empty local answers fail rather than silently
delegating local DNS to the proxy.

`cargo test --no-default-features --features rustls,socks --test socks_addresses
--test request_target --test proxy_tls` passes with the Boundless hyper/hyper-util
and h2 patches. Wire tests cover IPv4/IPv6 rejection followed by success, a stalled
first attempt that shares a configured connect timeout, fresh sockets, application
bytes sent once, and remote DNS. On a paused clock, a first address that answers
after sixty seconds without a connect timeout is the connection and no second
address is dialed; the 2026-10-03 patch, which bounded each attempt to five
seconds, fails that test. TLS identity separation/resumption and per-request
dispatch regressions also pass.

## Caller-supplied connection dialer (2026-10-03)

`ClientBuilder::dialer` takes a function from the request URI to a byte stream
and uses that stream in place of TCP, as Go's `Transport.DialContext` does.
Boundless opens each stream through an SSH `direct-tcpip` channel when an
operation routes through an SSH jump connection. TLS for `https` runs over the
dialed stream with the client's own trust, identity and origin name; proxies,
local transports and DNS are not consulted, as with `unix_socket`. Pooled
connections are reused as for TCP. A dial error is the request's connection
error. The dialed stream needs only `Send`: `Dialed` reaches it through
`SyncWrapper`.

`cargo test --no-default-features --features rustls,socks --test dialer` covers
HTTP over a dialed stream with a proxy configured, pooled reuse, HTTPS with
client mTLS and origin-name verification, and a failed dial. `native-tls` and
the no-TLS build also compile.

## Caller-owned reused-connection retries (driver plan v23 W7a, Rule 8)

At 637d9d6, `src/async_impl/client.rs:974` builds hyper-util's legacy client
without setting or exposing its `retry_canceled_requests` option. The
hyper-util 66402f8 default is `true` (`client/legacy/client.rs:1034`),
independent of reqwest's policy layer (`src/async_impl/client.rs:1057-1059`).
Thus `retry(retry::never())` alone still permits an unrecorded connection
retry. This is the failure class governed here; no other resend policy is
changed.

Async and blocking `ClientBuilder::retry_canceled_requests(bool)` forward
the setting at the one legacy-client construction point. Its default
remains `true`, matching hyper-util and preserving existing clients. The
configuration is private and is set through that builder, so every legacy
client receives it. Boundless's attempt owner selects both
`retry(retry::never())` and `retry_canceled_requests(false)`. The paired
hyper-util patch exposes `Error::is_unstarted_on_reused_connection()`;
reqwest already retains that error in its source chain. No Execution or
per-attempt callback is introduced. Retry module and builder help explain
the two independent controls.

`tests/reused_connection_retry.rs` holds the native driver and retires it
after a second request is queued on the reused connection but before it is
taken. With the option off, no second dial or peer request occurs and the
source chain retains the unstarted fact. Without the new option, default
connection retry still makes a second dial and request even though the
reqwest policy is `never`. Ignoring the forwarded option reproduces the
regression (exit 101); the fixed test passes (exit 0). The complete suite
with the enabled feature set passes on macOS arm64, Rust 1.98.1:
334 tests, four ignored (exit 0); fmt passes (exit 0). Strict all-targets
clippy exits 101 with the original base's diagnostics, with no suppression or independent
repair. The W7a patch is carried independently of W4a completion forwarding.

## W17b owned transports across routes

The builder's `socket_admission` and the connector's per-socket admission are
removed: Boundless never set them. Owned transports stay: a connected
transport keeps its owner through direct TCP, native-TLS/rustls, plain
forwarding, CONNECT and SOCKS, and a supplied dialer's `OwnedTransport` keeps
its guard until the connection closes. With admission gone, SOCKS local-target
fallback and the retry policy treat every connect failure as upstream does;
the local-target DNS iterator still stays alive through candidate use.
`tests/socket_ownership.rs` keeps the supplied-dialer case, which checks that
the dialer's guard lives as long as the connection; the three cases that
exercised admission itself are retired with it.

## W5-D8: returned error and received reply fidelity

Upstream de553734 boxes lower Ready/Call, backend name/handshake and
CONNECT/SOCKS failures without attribution. Preserve lower errors at the
HTTPS backend entry, attach immutable returned-stage/proxy context only to
new backend errors, and retain proxy TLS I/O context before nested origin
TLS. Apply the same boundary adapter to CONNECT and forwarding on both
backends; manual origin TLS keeps its origin context. Keep all lower SOCKS
connector sources through the existing extraction entry. Public ConnectError
contains only returned facts and owned source, never pending request progress.
Upstream timeout, retry, readiness, connection disposal and pooling actions
are unchanged; native timer results acquire no pending-phase observation.
Existing proxy/origin identity/resumption and W17b socket/DNS custody remain.

Regression evidence on macOS arm64, Rust 1.98.1, through build-slot with consumer patch configuration selecting the pinned hyper/rustls and D8 hyper-util/h2:

- `cargo test -p reqwest --locked --features native-tls,rustls,socks,http2 --config <consumer patches> --lib --test socket_ownership -- connect::error_context::tests:: direct_tls_connect_and_socks socket_refusal_keeps each_socks_address_attempt ssh_style_owned_dialer`: exit 0, seven passed. Both real HTTPS backends preserve lower Ready/Call sources after service destruction, post-CONNECT DNS-name rejection retains its original native error, and the four socket-ownership cases retain transport/channel/DNS admission custody and terminal refusal behavior.
- `cargo test -p reqwest --locked --no-default-features --features rustls,socks,http2 --config <consumer patches> --test socket_ownership --test socks_addresses --test proxy_tls --test executor --test dialer --test request_target`: exit 0, fourteen passed. This covers proxy/origin identity and resumption separation, exact request path/guard, supplied dialer/executor, local/remote SOCKS DNS and address-attempt timeout behavior. The first combined-backend invocation exited 101 because an unchanged rustls-identity dialer fixture selected the default native backend; the intended rustls configuration above passed without changing that fixture.
- Strict `cargo clippy -p reqwest --lib --tests --locked --features native-tls,rustls,socks,http2 --config <consumer patches> -- -D warnings`: exit 101, 21 library and 24 library-test baseline diagnostics. Diagnosed cfg/constructor/enum/header-clone expressions and the other reported files are unchanged from 05633b09. No D8 diagnostic, unrelated repair or waiver.
- `cargo fmt --all --check`: exit 0.

The established proxy TLS adapter wraps the backend result before CONNECT receives bytes, and remains underneath nested origin TLS; forwarding uses the same returned-error context. It changes only actual error results. Boundless's targeted declared-hop, initial/header/trailer, body/readiness and TLS-record effects use the corresponding Git pins. Pre-landing lanes remain the landing owner's gate.

## Supplied-stream facts, remaining budget and selected-peer admission (Access limits R4)

`ClientBuilder::dialer_with_info` replaces raw transport like the existing dialer,
but its callback receives the configured connect budget and returns a stream,
forwarding-proxy bit, clonable caller metadata and remaining budget. Reqwest erases
only the metadata type; `Dialed::connected()` rebuilds `Connected::new().proxy(bit)
.extra(facts.clone())`, following upstream hyper-util's TcpStream pattern. No
public Connected Clone or shared-poison contract is added. Origin TLS/verbose
wrappers retain these facts and add their actual ALPN; native TLS delegates to
its wrapped stream like its existing TCP wrapper. Conn preserves the supplied
proxy bit, so HTTP forwarding keeps absolute-form instead of requiring CONNECT.

Upstream's configured simple timeout or outer tower timeout encloses the entire
connect service. That remains true for built-in transports and ordinary dialers.
Only the new budget-aware callback runs outside those wrappers: its contract
accounts raw transport time while caller acquisition may await under the caller's
own cancellation/deadline. Both service construction paths retain the configured
amount. The existing with_timeout bounds origin TLS by only the returned
remainder, including zero; a finite remainder cannot increase and None remains
None. Explicit user layers retain their own timeout contracts. No timer task,
retry or policy owner is introduced. Raw dial errors retain Dial attribution,
TLS errors retain the existing attribution, timeout markers and source chains.
Dropping the foreground request drops its dial normally.

`RequestBuilder::connection_admission` forwards hyper-util's generic per-request
extension through request conversion. It has no credential/policy knowledge.
`connection_guard` composes the existing per-request capture and Hyper dispatch
guard: connection policy always runs before dispatch_guard, regardless of setter
order. It does not replace the original guard. Callback refusal sends no HTTP
request or caller reservation and retains its source; existing final-guard
connection-close behavior is unchanged. HTTP/3 has no legacy selected metadata
and explicitly refuses these hooks rather than dispatching without them.

`tests/dialer_info.rs` exercises forwarding, caller metadata through pooling and
both TLS backends with actual HTTP/2 ALPN, both guard orders, pending caller
acquisition longer than the connect budget in simple/layered service construction,
only-remaining-time origin TLS including zero, and the public budget contract.
Hyper-util's owned-peer regressions cover admission cancellation, concurrent H2
selection and foreground dial lifetime; the existing dialer, mTLS/proxy TLS,
request-target, source attribution, SOCKS, body-completion/socket ownership and
reused-retry tests are retained.

On macOS arm64 with consumer Rust1.97.0 and its pinned hyper/h2/rustls, the complete
enabled rustls,socks,http2,json,stream,multipart suite passes (191 passed, four
ignored, including docs). The five new info-dialer regressions also pass with
Rustls and native-tls enabled, exercising both backends. Formatting passes.
Strict Clippy exits101 on both untouched1664f3ab and this patch with identical
diagnostic message multisets (one library diagnostic and25 library-test
diagnostics for this feature set). No lint is suppressed or unrelated code
repaired. The older dialer mTLS fixture assumes the Rustls backend; running that
fixture with native-tls simultaneously selects an incompatible identity on the
untouched path, so it is run in its original Rustls configuration. Native info
metadata/ALPN has its own explicit backend regression.
The no-TLS and native-tls-no-alpn library builds also pass; their unchanged
feature-specific unused-item warnings are recorded separately from strict Clippy.

## Platform trust loaded at the first TLS connection (Boundless #924)

Upstream `v0.13.4` builds `rustls_platform_verifier::Verifier::new(provider)`
inside `ClientBuilder::build` for every rustls client with the default trust
(`src/async_impl/client.rs`, the `root_certs.is_empty()` arm). On Linux that
constructor loads the native roots and fails when none load
(rustls-platform-verifier 0.7 `src/verification/others.rs`), so on a host
with no CA roots every client build fails, plain `http://` included, and the
failure is an opaque builder error. curl sets up its certificate store per
connection, after its ClientHello (`lib/vtls/openssl.c`,
`Curl_ssl_setup_x509_store`); a plain transfer never loads CA material.

In the default-trust arm only, the client now holds `LazyPlatformVerifier`
(`src/tls.rs`). It builds the platform verifier at the first
`verify_server_cert` and returns that verifier's verdict; a successful build
serves the client's remaining connections, as the eager one did, and a failed
build is not kept. A failure returns `rustls::Error::Other` holding the new
public `reqwest::tls::PlatformTrustUnavailable` (its `source` is the
verifier's error), so rustls aborts the handshake and no application byte is
sent. Handshake signatures and supported schemes use the provider's
`signature_verification_algorithms`, which is what the platform verifier
delegates to. The extra-roots arm (`tls_certs_merge`, `add_root_certificate`
without `tls_certs_only`) stays eager: it validates the supplied roots at build
and does not fail on an empty native store. `tls_certs_only`, CRLs,
`danger_accept_invalid_*`, the preconfigured backend, and the HTTPS-proxy
config's reuse of the origin verifier `Arc` are unchanged; Apple and Windows
constructors already consult the OS only when verifying.

Regression: `tests/lazy_trust.rs`. On Linux, with `SSL_CERT_FILE=/dev/null`
and an empty `SSL_CERT_DIR`, the client builds; a plain `http://` request
answers; an `https://` request fails with `PlatformTrustUnavailable` in its
chain and the TLS server reads no request; with roots present an untrusted
server is an `InvalidCertificate`, not unavailable trust. On every platform a
malformed supplied root still fails at build and merged fixture roots verify
the server. On macOS arm64 (Linux-only assertions compiled out),
`cargo test -p reqwest --no-fail-fast --no-default-features --features
rustls,socks,http2 --config <consumer patches> --test lazy_trust --test
proxy_tls --test dialer --test dialer_info --test executor --test
request_target --test socket_ownership --test socks_addresses` passes all 20
tests, with the consumer patches selecting Boundless's pinned hyper
`d4d96689`, h2 `f93da546`, hyper-util `ecef514b` and rustls `c07a2f63`. The
Linux assertions run through Boundless's Linux tests of the pinned revision.


## Outbound HTTP native pool and HTTP/2 settings

Forward the optional total pool ceiling and HTTP/2 submission and informational
response settings to Hyper-util. Upstream exposes per-host idle limits and
independent HTTP/2 controls. Existing client defaults remain unchanged.

Windows pool rt-2eb444fbb6604330ae6f57694dcbf820 passed 46 Reqwest library
tests with the selected Hyper-util, Hyper and h2 sources.


## Pin the compatible hyper-util interface

Require hyper-util 0.1.21 in both normal and test dependencies. Run the
executor, dialer, dialer-info, socket-ownership, selected SOCKS addresses,
proxy TLS, dispatch-guard and exact-target regressions with the paired
Boundless h2, Hyper, and hyper-util sources.

## Connector test and lint maintenance

Boundless src/host/http.rs relies on the connector's TLS error reporting and
socket ownership. With rustls 0.23.48, constructing the ring provider emits a
deprecation warning because it lacks post-quantum key exchange. Library tests
deny warnings. Keep the test provider fixed and allow the warning only at its
construction in src/connect_error.rs and the dialer, dialer_info, lazy_trust,
proxy_tls and socket_ownership integration tests. Run those tests and
rustls_keeps_lower_ready_call_and_its_own_handshake_errors with rustls enabled.
Production provider selection is unchanged.

Clippy flagged the return type of owned_tcp for type_complexity.
OwnedTcpConnector names the same tower::util::MapResponse in src/connect.rs.
The mapping and ownership transfer stay unchanged. Check the socket_ownership
tests and run Clippy with warnings denied on the library and test targets
using the paired connector dependencies. A test pass alone establishes no
lint result.

## Tests that depend on a public server or the network

Compare the actual failure and failing stage with upstream v0.13.5 on the
same host, network, dependency versions and features before attributing it
to the environment. No test name by itself exempts a failure.

In tests/badssl.rs, test_badssl_self_signed and test_badssl_modern have
seen a TLS handshake EOF with rustls 0.23.48 and the default aws-lc-rs
provider. Both passed with 0.23.46. Both also read the response body and
check the page title. Investigate failures after handshake separately.
An expected error without roots and a wrong-host check on native TLS
cannot establish the cause of either positive test's failure.

- In tests/timeouts.rs, connect_timeout and, in tests/connector_layers.rs,
  non_op_layer_with_timeout and with_connect_timeout_layer_never_returning
  disable proxies and target 192.0.2.1:81. Each requires both is_connect()
  and is_timeout(). A prompt refusal can prevent that outcome.
- connect_many_timeout uses 192.0.2.1 and 192.0.2.2 on port 81. It checks
  both predicates on the returned error. It cannot show two separate stalls.
- connect_many_timeout_succeeds tests fallback. The explicit URL port is
  the local listener's port and hyper-util applies it to both addresses.
  A refusal or timeout at the first address can lead to local success.
  The assertion requires only a successful send.
- connect_timeout_blocking_request targets 192.0.2.1:81 with automatic
  proxy selection enabled and checks only is_timeout().

## Request-local relay trailer capability

Boundless src/host/http.rs uses RequestBuilder::relay_trailers only for a
forwarded offer. Pass the extension to Hyper so only its HTTP/1.1 encoder
adds the connection option after negotiation. This keeps ordinary requests
under caller control and avoids losing TE on HTTP/2.
trailer_offer_is_marked_per_request_on_one_connection checks both requests
on a single accepted socket.

## Caller-chosen rustls crypto provider

Boundless offers each outbound TLS layer a choice of key exchange: AWS-LC's
default groups, X25519MLKEM768 first, or only its classical groups. Upstream
`v0.13.5` builds a rustls client from the process default provider, or from
the enabled feature's provider when none is installed
(`src/async_impl/client.rs`, the `TlsBackend::Rustls` arm), so one process
cannot give two clients different groups. `tls_backend_preconfigured` would
bypass reqwest's lazy platform verifier, identity and ALPN setup.

`ClientBuilder::tls_crypto_provider(Arc<CryptoProvider>)`, under the rustls
features, stores a provider in the builder's config. When it is set, the
rustls arm uses it at the existing provider lookup; when it is not, that
lookup is unchanged. The HTTPS-proxy config is cloned from the origin config,
so it uses the same provider. Boundless's Fetch, WebSocket and OAuth clients
depend on this setter.

Regression: `tests/crypto_provider.rs`, with ring's provider installed as the
process default. A client given AWS-LC's provider lists X25519MLKEM768 first
in its ClientHello; a client given none lists no post-quantum group.
On Linux x86_64 with Rust 1.97.0, `cargo test --no-fail-fast
--no-default-features --features rustls,socks,http2 --config <consumer
patches> --test crypto_provider --test proxy_tls --test lazy_trust --test
dialer --test dialer_info --test executor --test request_target --test
socket_ownership --test socks_addresses` passes all 20 tests (exit 0), and
`--lib rustls_keeps_lower_ready_call_and_its_own_handshake_errors` passes,
with the consumer patches selecting Boundless's pinned rustls `43ef611b`, hyper
`91b84006`, hyper-util `1af78779`, h2 `6d6e7fba` and rustls-platform-verifier
`922b2ce8`. Without the patch the explicit-provider test does not build.

## HTTP/1 response header case

Expose hyper-util's existing http1_preserve_header_case on the asynchronous
client builder. The default stays off. Boundless enables it for Fetch so a
Listener can reproduce surviving field names even after filtering the head.
The HTTP/1 wire test http1_preserve_header_case_is_opt_in checks both settings
by passing the response through another Hyper connection. No response value,
protocol negotiation, retry, error or connection lifecycle rule changes.

The option is absent in upstream v0.13.5 and v0.13.6. Recheck at upgrades
and remove the switch when upstream exposes equivalent recording. The
HTTP/1 extension API is tracked in [Hyper #2695](https://github.com/hyperium/hyper/issues/2695).
