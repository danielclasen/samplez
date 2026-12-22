//! The HTTP client of the OpenID provider and of the NMOS registry.

use std::sync::Arc;

use rustls::crypto::CryptoProvider;
use rustls::{ClientConfig, RootCertStore};

use crate::Error;

/// A client builder that trusts the system's CA certificates, over the
/// process's default crypto provider, or ring without one. Without a TLS
/// configuration of its own, reqwest panics when the process has no
/// default provider and refuses a system without CA certificates, also
/// for plain HTTP.
pub fn builder() -> Result<reqwest::ClientBuilder, Error> {
    let loaded = rustls_native_certs::load_native_certs();
    for e in &loaded.errors {
        tracing::warn!(error = %e, "loading the system's CA certificates");
    }
    let mut roots = RootCertStore::empty();
    let (valid, invalid) = roots.add_parsable_certificates(loaded.certs);
    if valid == 0 && invalid > 0 {
        return Err(Error::Config(format!(
            "none of the system's {invalid} CA certificates is valid"
        )));
    }
    let provider = CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(crate::tls::ring_provider()));
    let mut tls = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| Error::Config(format!("the TLS versions of the HTTP client: {e}")))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(reqwest::Client::builder().tls_backend_preconfigured(tls))
}
