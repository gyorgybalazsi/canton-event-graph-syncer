//! TLS setup shared by every client in the workspace: rustls, aws-lc-rs, the OS trust store.

use tonic::transport::{ClientTlsConfig, Endpoint};

/// Installs aws-lc-rs as rustls's process-wide crypto provider, if none is installed yet.
///
/// rustls picks a provider by itself only while exactly one of its `aws_lc_rs` and `ring`
/// features is on. Cargo unifies features across a build, so a crate that turns `ring` on
/// (object_store does, through reqwest) leaves two, and the first rustls client built
/// without an explicit provider then panics: surrealdb's `wss://` connection and reqwest
/// (built here with no provider of its own) are two such clients. Call this before either.
pub fn install_crypto_provider() {
    // Err means a provider is already installed, by this call or by the caller; either way
    // rustls has one.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

/// An endpoint for a Ledger API URL, with TLS from the OS trust store when the URL is https://.
///
/// `Endpoint::from_shared` leaves TLS off whatever the scheme, so an https:// URL built that
/// way would send plaintext HTTP/2.
pub fn ledger_endpoint(url: impl Into<String>) -> Result<Endpoint, tonic::transport::Error> {
    let url = url.into();
    let https = url.starts_with("https://");
    let endpoint = Endpoint::from_shared(url)?;
    if https {
        endpoint.tls_config(ClientTlsConfig::new().with_native_roots())
    } else {
        Ok(endpoint)
    }
}
