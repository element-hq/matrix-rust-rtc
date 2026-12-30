// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! HTTP over the TLS configuration of [`super::tls`]: the token exchange's default client,
//! and the requests LiveKit makes to validate a failed connection.

use std::time::Duration;

use livekit_net::{Header, HttpMethod, HttpResponse, TransportError};
use reqwest::redirect::Policy;

/// The largest answer we read. The servers are named by other members, and
/// what we ask them for, tokens and errors, takes a few KiB.
const MAX_BODY: usize = 64 * 1024;

/// The longest a request may take, its answer included. Long enough for a token
/// service that asks our homeserver, over federation, who we are.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// An HTTP client that verifies certificates as every other connection of this
/// crate does, and gives up on a request after 30 seconds.
pub fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .use_preconfigured_tls((*super::tls::client_config()).clone())
        .redirect(redirect_policy())
        .timeout(REQUEST_TIMEOUT)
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

/// The body of `response`, `None` as soon as it exceeds [`MAX_BODY`].
pub(crate) async fn read_body(mut response: reqwest::Response) -> reqwest::Result<Option<Vec<u8>>> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if body.len() + chunk.len() > MAX_BODY {
            return Ok(None);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Some(body))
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
        let Some(body) = read_body(response)
            .await
            .map_err(|error| TransportError::Other(with_sources(&error.without_url())))?
        else {
            return Err(TransportError::ResponseTooLarge { headers });
        };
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

#[cfg(test)]
pub(crate) mod tests {
    use livekit_net::HttpClient as _;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    use super::*;

    /// A server that answers each request with `len` bytes, or without end.
    pub(crate) async fn serve_body(len: Option<usize>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://localhost:{}", listener.local_addr().unwrap().port());
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut request = [0; 4096];
                let _ = stream.read(&mut request).await;
                let head = b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n";
                stream.write_all(head).await.unwrap();
                let mut left = len.unwrap_or(usize::MAX);
                while left > 0 {
                    let chunk = left.min(1024);
                    if stream.write_all(&[b'x'; 1024][..chunk]).await.is_err() {
                        break;
                    }
                    left -= chunk;
                }
            }
        });
        url
    }

    async fn get(url: String) -> Result<HttpResponse, TransportError> {
        LiveKitHttpClient::new()
            .request(HttpMethod::Get, url, Vec::new(), None)
            .await
    }

    #[tokio::test]
    async fn a_body_is_read_up_to_the_limit() {
        let response = get(serve_body(Some(MAX_BODY)).await).await.unwrap();
        assert_eq!(response.body.len(), MAX_BODY);

        for len in [Some(MAX_BODY + 1), None] {
            let error = get(serve_body(len).await).await.unwrap_err();
            assert!(
                matches!(error, TransportError::ResponseTooLarge { .. }),
                "{error}"
            );
        }
    }
}
