//! `store::connect` to a `wss://` URL must reach the TLS handshake rather than panic.
//!
//! This test binary has rustls's `ring` and `aws_lc_rs` features both on (see the
//! dev-dependency in Cargo.toml), as a workspace build does. rustls then cannot pick a
//! process-wide crypto provider by itself, and surrealdb's WebSocket client builds its TLS
//! config from that default, so without `client::tls::install_crypto_provider` the connect
//! panics with "Could not automatically determine the process-level CryptoProvider".

use std::time::Duration;

use syncer::store::{self, DbConfig};
use tokio::net::TcpListener;

#[tokio::test]
async fn a_wss_connect_reaches_the_handshake_without_panicking() {
    // A listener that accepts and never answers, so the TLS handshake starts and then waits.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let accepted = tokio::spawn(async move { listener.accept().await.map(|(socket, _)| socket) });

    let config = DbConfig {
        url: format!("wss://127.0.0.1:{port}"),
        namespace: "ns".into(),
        database: "db".into(),
        username: "user".into(),
        password: "pass".into(),
    };
    // The handshake can never finish here, so the connect times out; a panic fails the test.
    let connect = tokio::time::timeout(Duration::from_secs(2), store::connect(&config)).await;
    assert!(
        connect.is_err(),
        "expected the connect to wait on the handshake, got {connect:?}"
    );
    accepted
        .await
        .unwrap()
        .expect("the client never opened a TCP connection");
}
