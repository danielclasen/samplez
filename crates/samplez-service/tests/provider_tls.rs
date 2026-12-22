//! The CA certificates the OpenID provider is trusted by. One test, as it
//! sets the environment of the process.

mod common;

use std::sync::Arc;

use axum::http::StatusCode;
use common::*;
use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
use rustls::ServerConfig;
use rustls::pki_types::PrivateKeyDer;
use samplez_service::Ops;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_rustls::TlsAcceptor;

fn ca(name: &str) -> CertifiedIssuer<'static, KeyPair> {
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, name);
    CertifiedIssuer::self_signed(params, KeyPair::generate().unwrap()).unwrap()
}

/// Serves the provider's metadata over HTTPS with a certificate `ca`
/// signed; its issuer URL.
async fn provider(ca: &CertifiedIssuer<'static, KeyPair>) -> String {
    let key = KeyPair::generate().unwrap();
    let cert = CertificateParams::new(vec!["127.0.0.1".into()])
        .unwrap()
        .signed_by(&key, ca)
        .unwrap();
    let ring = Arc::new(samplez_service::tls::ring_provider());
    let config = ServerConfig::builder_with_provider(ring)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.der().clone()],
            PrivateKeyDer::Pkcs8(key.serialize_der().into()),
        )
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(config));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let issuer = format!("https://{}", listener.local_addr().unwrap());
    let metadata = json!({
        "issuer": issuer, "authorization_endpoint": format!("{issuer}/auth"),
        "token_endpoint": format!("{issuer}/token"), "jwks_uri": format!("{issuer}/certs"),
    })
    .to_string();
    tokio::spawn(async move {
        loop {
            let (tcp, _) = listener.accept().await.unwrap();
            // A client that does not trust the certificate ends the handshake.
            let Ok(mut tls) = acceptor.accept(tcp).await else {
                continue;
            };
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                if tls.read_buf(&mut request).await.unwrap() == 0 {
                    break;
                }
            }
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                metadata.len()
            );
            tls.write_all(head.as_bytes()).await.unwrap();
            tls.write_all(metadata.as_bytes()).await.unwrap();
            // The client may have closed the connection already.
            tls.shutdown().await.ok();
        }
    });
    issuer
}

/// The answer to a sign-in with `issuer` on a system whose CA
/// certificates are `store`.
async fn login(issuer: &str, store: &str) -> StatusCode {
    let path = secret("system-store.pem", store);
    // SAFETY: the runtime is single-threaded and this is the only test of
    // the process, so no other thread reads or writes the environment.
    unsafe {
        std::env::remove_var("SSL_CERT_DIR");
        std::env::set_var("SSL_CERT_FILE", path);
        std::env::set_var("NO_PROXY", "127.0.0.1");
    }
    let service = service_from(
        json!({ "auth": { "mode": "oidc", "oidc": {
            "issuerUrl": issuer, "clientId": "samplez",
            "publicUrl": "https://samplez.example", "operatorRole": "operator",
        } } }),
        Ops::default(),
        FakeState::new("r1", "leader"),
    );
    status(&service.routers().api, get_req("/api/v1/login?return=/")).await
}

#[tokio::test]
async fn the_provider_is_trusted_by_the_systems_ca_certificates_alone() {
    let private = ca("private");
    let issuer = provider(&private).await;
    assert_eq!(login(&issuer, &private.pem()).await, StatusCode::SEE_OTHER);
    let refused = login(&issuer, &ca("other").pem()).await;
    assert_eq!(refused, StatusCode::BAD_GATEWAY);
    // A service starts on a system without CA certificates, as one with a
    // provider on plain HTTP needs none.
    let refused = login(&issuer, "").await;
    assert_eq!(refused, StatusCode::BAD_GATEWAY);
    // The refusals were not a provider that stopped answering.
    assert_eq!(login(&issuer, &private.pem()).await, StatusCode::SEE_OTHER);
}
