// SPDX-License-Identifier: AGPL-3.0-only
use crate::{Daemon, DaemonExtra};
use axum::http;
use base64::Engine as _;
use base64::prelude::BASE64_STANDARD;
use reqwest::RequestBuilder;
use rustls::SignatureScheme;
use std::io;

const SIGNATURE_CONTEXT: &str = "novium-node-auth";

const SIGNATURE_SCHEMES: &[SignatureScheme] = &[
    SignatureScheme::ECDSA_NISTP256_SHA256,
    SignatureScheme::ECDSA_NISTP384_SHA384,
    SignatureScheme::ED25519,
    SignatureScheme::RSA_PSS_SHA256,
    SignatureScheme::RSA_PKCS1_SHA256,
];

/// Attaches the authorization header and signs it with the node key, so the
/// backend can tell the request comes from this node.
pub fn sign_node_request(
    daemon: &Daemon<impl DaemonExtra>,
    request: RequestBuilder,
    authorization: String,
) -> Result<RequestBuilder, io::Error> {
    let timestamp = chrono::Utc::now().timestamp_millis();
    let message = format!("{SIGNATURE_CONTEXT}\n{timestamp}\n{authorization}");

    let signer = daemon
        .key
        .tls_cert
        .key
        .choose_scheme(SIGNATURE_SCHEMES)
        .ok_or_else(|| io::Error::other("the node key supports no known signature scheme"))?;
    let signature = signer.sign(message.as_bytes()).map_err(io::Error::other)?;
    let certificate = daemon
        .key
        .cert
        .first()
        .ok_or_else(|| io::Error::other("the node key has no certificate"))?;

    Ok(request
        .header(http::header::AUTHORIZATION, authorization)
        .header(
            "x-novium-node-certificate",
            BASE64_STANDARD.encode(certificate),
        )
        .header("x-novium-node-signature", BASE64_STANDARD.encode(signature))
        .header(
            "x-novium-node-signature-scheme",
            u16::from(signer.scheme()).to_string(),
        )
        .header("x-novium-node-timestamp", timestamp.to_string()))
}
