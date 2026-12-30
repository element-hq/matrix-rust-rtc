// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! HTTP over the TLS configuration of [`super::tls`]: the token exchange's default client,
//! and the requests LiveKit makes to validate a failed connection.

use livekit_net::{Header, HttpMethod, HttpResponse, TransportError};
use reqwest::redirect::Policy;

/// An HTTP client that verifies certificates as every other connection of this
/// crate does.
pub fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .use_preconfigured_tls((*super::tls::client_config()).clone())
        .redirect(redirect_policy())
        .build()
        .expect("the TLS configuration is a rustls one")
}

/// Follows redirects as reqwest does by default, except out of TLS: a request's
/// credentials must not reach a plaintext URL.
fn redirect_policy() -> Policy {
    Policy::custom(|attempt| {
        let from_tls = attempt
            .previous()
            .last()
            .is_some_and(|url| url.scheme() == "https");
        if from_tls && attempt.url().scheme() != "https" {
            attempt.stop()
        } else {
            Policy::default().redirect(attempt)
        }
    })
}

/// [`http_client`] as LiveKit's HTTP client.
pub(super) struct LiveKitHttpClient(reqwest::Client);

impl LiveKitHttpClient {
    pub(super) fn new() -> Self {
        Self(http_client())
    }
}

#[async_trait::async_trait]
impl livekit_net::HttpClient for LiveKitHttpClient {
    async fn request(
        &self,
        method: HttpMethod,
        url: String,
        headers: Vec<Header>,
        body: Option<Vec<u8>>,
    ) -> Result<HttpResponse, TransportError> {
        let mut request = match method {
            HttpMethod::Get => self.0.get(url),
            HttpMethod::Post => self.0.post(url),
        };
        for header in &headers {
            request = request.header(&header.name, &header.value);
        }
        if let Some(body) = body {
            request = request.body(body);
        }
        let response = request
            .send()
            .await
            .map_err(|error| TransportError::Connection(with_sources(&error.without_url())))?;
        let status = response.status().as_u16();
        let headers = response
            .headers()
            .iter()
            .filter_map(|(name, value)| {
                Some(Header {
                    name: name.to_string(),
                    value: value.to_str().ok()?.to_owned(),
                })
            })
            .collect();
        let body = response
            .bytes()
            .await
            .map_err(|error| TransportError::Other(with_sources(&error.without_url())))?
            .to_vec();
        Ok(HttpResponse {
            status,
            headers,
            body,
        })
    }
}

/// `error` and its causes: reqwest's own message leaves out why a TLS
/// handshake failed.
fn with_sources(error: &dyn std::error::Error) -> String {
    let mut message = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        message.push_str(&format!(": {cause}"));
        source = cause.source();
    }
    message
}
