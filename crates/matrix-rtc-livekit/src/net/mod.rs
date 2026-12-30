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
mod http;
mod tls;
mod ws;

use std::sync::{Arc, Once};

#[cfg(target_os = "android")]
pub(crate) use android::install as install_android_verifier;
pub use http::http_client;

/// Registers our clients with `livekit-net`, once per process. The registry
/// keeps the first registration, so a host that made its own keeps it.
pub(crate) fn install() {
    static INSTALLED: Once = Once::new();
    INSTALLED.call_once(|| {
        livekit_net::set_ws_client(Arc::new(ws::WebSocketClient::new(tls::client_config())));
        livekit_net::set_http_client(Arc::new(http::LiveKitHttpClient::new()));
    });
}
