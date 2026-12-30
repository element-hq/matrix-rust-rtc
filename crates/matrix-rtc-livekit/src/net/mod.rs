// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! The network clients LiveKit and the token exchange use, so that every TLS
//! connection we make is verified by the platform's trust store ([`tls`]).
//!
//! LiveKit's built-in clients cannot be given a certificate verifier, so ours
//! are registered with `livekit-net` in their place: a WebSocket for the SFU's
//! signalling ([`ws`]) and an HTTP client for its validation requests
//! ([`http`]). Media is not covered: libwebrtc verifies TURN/TLS itself.

#[cfg(target_os = "android")]
mod android;
mod dial;
pub(crate) mod http;
mod tls;
mod ws;

use std::sync::{Arc, Once};

use livekit_net::{HttpClient, WsClient};

#[cfg(target_os = "android")]
pub(crate) use android::install as install_android_verifier;
pub use http::http_client;

/// Registers our clients with `livekit-net`, once per process.
pub(crate) fn install() {
    static INSTALLED: Once = Once::new();
    INSTALLED.call_once(|| {
        if !register() {
            log::warn!(
                "another network client was registered with livekit-net before ours: the SFU's \
                 certificate may not be verified with the platform's trust store, nor as an \
                 Android app's network_security_config says"
            );
        }
    });
}

/// Whether LiveKit uses our clients from here on: the registry keeps its first
/// registration, and ignores a later one without an error.
fn register() -> bool {
    let ws: Arc<dyn WsClient> = Arc::new(ws::WebSocketClient::new(tls::client_config()));
    let http: Arc<dyn HttpClient> = Arc::new(http::LiveKitHttpClient::new());
    livekit_net::set_ws_client(ws.clone());
    livekit_net::set_http_client(http.clone());
    livekit_net::ws_client().is_some_and(|used| Arc::ptr_eq(&used, &ws))
        && livekit_net::http_client().is_some_and(|used| Arc::ptr_eq(&used, &http))
}

#[cfg(test)]
mod tests {
    /// The only test of this binary that may register: the registry is the
    /// process's.
    #[test]
    fn a_registration_after_another_one_is_noticed() {
        assert!(super::register());
        assert!(!super::register());
    }
}
