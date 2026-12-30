// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! The TLS configuration of every connection this crate makes: certificates
//! are verified by the platform, so user and enterprise CAs are trusted where
//! the platform, or on Android the app's own configuration, trusts them.

use std::sync::{Arc, OnceLock};

use rustls::{
    ClientConfig, RootCertStore, client::danger::ServerCertVerifier, crypto::CryptoProvider,
};
#[cfg(not(target_os = "android"))]
use rustls_platform_verifier::Verifier;

/// The process-wide configuration, built on first use.
///
/// Falls back to the bundled roots when the platform's verifier cannot be
/// built, as on a Linux without a CA store. Never on Android, where that would
/// override what the app chose to trust.
pub(super) fn client_config() -> Arc<ClientConfig> {
    static CONFIG: OnceLock<Arc<ClientConfig>> = OnceLock::new();
    CONFIG.get_or_init(|| Arc::new(build())).clone()
}

fn build() -> ClientConfig {
    // ring is what LiveKit and reqwest fall back to as well.
    #[allow(deprecated)]
    let provider = CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(rustls::crypto::ring::default_provider()));
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .expect("the crypto provider supports TLS 1.2 or 1.3");
    match platform_verifier(provider) {
        Ok(verifier) => {
            log::info!("TLS: certificates are verified by the platform");
            builder
                .dangerous()
                .with_custom_certificate_verifier(verifier)
                .with_no_client_auth()
        }
        Err(error) => {
            log::warn!(
                "TLS: no platform verifier ({error}), so user and enterprise CAs may not be \
                 trusted; using the bundled roots"
            );
            builder
                .with_root_certificates(bundled_roots())
                .with_no_client_auth()
        }
    }
}

fn bundled_roots() -> RootCertStore {
    let mut roots = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    roots
}

type PlatformVerifier = Result<Arc<dyn ServerCertVerifier>, rustls::Error>;

/// Apple's verifier does not read `SSL_CERT_FILE`, which is how a dev stack's
/// CA reaches a process on macOS, so its certificates are added as extra roots.
#[cfg(target_vendor = "apple")]
fn platform_verifier(provider: Arc<CryptoProvider>) -> PlatformVerifier {
    let extra = std::env::var_os("SSL_CERT_FILE")
        .map(|file| rustls_native_certs::load_certs_from_paths(Some(file.as_ref()), None).certs)
        .unwrap_or_default();
    Ok(Arc::new(Verifier::new_with_extra_roots(extra, provider)?))
}

#[cfg(target_os = "android")]
fn platform_verifier(provider: Arc<CryptoProvider>) -> PlatformVerifier {
    Ok(Arc::new(super::android::AndroidVerifier::new(provider)))
}

#[cfg(not(any(target_vendor = "apple", target_os = "android")))]
fn platform_verifier(provider: Arc<CryptoProvider>) -> PlatformVerifier {
    Ok(Arc::new(Verifier::new(provider)?))
}
