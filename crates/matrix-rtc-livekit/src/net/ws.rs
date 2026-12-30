// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! The SFU's signalling WebSocket, over a TLS configuration of ours.

use std::{io, sync::Arc, time::Duration};

use futures_util::{
    SinkExt, StreamExt,
    stream::{SplitSink, SplitStream},
};
use livekit_net::{Header, TransportError, WsConnectResult};
use reqwest::header::{HeaderName, HeaderValue};
use rustls::ClientConfig;
use tokio::{net::TcpStream, sync::Mutex};
use tokio_tungstenite::{
    Connector, MaybeTlsStream, WebSocketStream,
    tungstenite::{Error as WsError, Message, client::IntoClientRequest, error::ProtocolError},
};
use url::Url;

use super::dial;

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub(super) struct WebSocketClient {
    tls: Arc<ClientConfig>,
}

impl WebSocketClient {
    pub(super) fn new(tls: Arc<ClientConfig>) -> Self {
        Self { tls }
    }

    async fn open(
        &self,
        url: &str,
        headers: &[Header],
        proxy: Option<Url>,
    ) -> Result<Socket, TransportError> {
        let target = Url::parse(url).map_err(connection_error)?;
        let mut request = url.into_client_request().map_err(connection_error)?;
        for Header { name, value } in headers {
            let name: HeaderName = name.parse().map_err(connection_error)?;
            let value = HeaderValue::from_str(value).map_err(connection_error)?;
            request.headers_mut().insert(name, value);
        }
        let stream = dial::connect(&target, proxy.as_ref())
            .await
            .map_err(connection_error)?;
        // Plaintext for a `ws` URL: the connector only applies to `wss`.
        let connector = Connector::Rustls(self.tls.clone());
        tokio_tungstenite::client_async_tls_with_config(request, stream, None, Some(connector))
            .await
            .map(|(socket, _)| socket)
            .map_err(|error| match error {
                // LiveKit tells a refusal from an outage by the status.
                WsError::Http(response) => TransportError::Http {
                    status: response.status().as_u16(),
                },
                error => connection_error(error),
            })
    }
}

#[async_trait::async_trait]
impl livekit_net::WsClient for WebSocketClient {
    async fn connect(
        &self,
        url: String,
        headers: Vec<Header>,
        timeout_ms: u64,
    ) -> Result<WsConnectResult, TransportError> {
        let proxy = Url::parse(&url)
            .map_err(connection_error)
            .and_then(|url| dial::proxy_for(&url).map_err(connection_error))?;
        let open = self.open(&url, &headers, proxy);
        let socket = tokio::time::timeout(Duration::from_millis(timeout_ms), open)
            .await
            .map_err(|_| TransportError::Timeout)??;
        let (writer, reader) = socket.split();
        Ok(WsConnectResult {
            connection: Arc::new(Connection {
                writer: Mutex::new(writer),
                reader: Mutex::new(reader),
            }),
        })
    }
}

struct Connection {
    writer: Mutex<SplitSink<Socket, Message>>,
    reader: Mutex<SplitStream<Socket>>,
}

#[async_trait::async_trait]
impl livekit_net::WsConnection for Connection {
    async fn send(&self, frame: Vec<u8>) -> Result<(), TransportError> {
        let mut writer = self.writer.lock().await;
        writer
            .send(Message::Binary(frame.into()))
            .await
            .map_err(connection_error)
    }

    async fn recv(&self) -> Result<Option<Vec<u8>>, TransportError> {
        let mut reader = self.reader.lock().await;
        loop {
            match reader.next().await {
                Some(Ok(Message::Binary(frame))) => return Ok(Some(frame.to_vec())),
                Some(Ok(Message::Ping(_))) => {
                    // Reading queued the pong; it leaves with the next flush.
                    let _ = self.writer.lock().await.flush().await;
                }
                Some(Ok(Message::Close(_))) | None => return Ok(None),
                // LiveKit's signalling is binary only.
                Some(Ok(Message::Pong(_) | Message::Text(_) | Message::Frame(_))) => {}
                Some(Err(error)) if is_disconnect(&error) => return Ok(None),
                Some(Err(error)) => return Err(connection_error(error)),
            }
        }
    }

    async fn close(&self) {
        let _ = self.writer.lock().await.close().await;
    }
}

/// Whether `error` is the peer going away without a closing handshake, which
/// ends the stream like a close does.
fn is_disconnect(error: &WsError) -> bool {
    match error {
        WsError::ConnectionClosed
        | WsError::AlreadyClosed
        | WsError::Protocol(ProtocolError::ResetWithoutClosingHandshake) => true,
        WsError::Io(error) => error.kind() == io::ErrorKind::UnexpectedEof,
        _ => false,
    }
}

fn connection_error(error: impl std::fmt::Display) -> TransportError {
    TransportError::Connection(error.to_string())
}

#[cfg(test)]
mod tests {
    use rustls::{RootCertStore, ServerConfig, pki_types::PrivatePkcs8KeyDer};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    use super::*;

    /// A TLS WebSocket echo server for `localhost`, its port, and a client
    /// configuration that trusts only its certificate.
    async fn echo_server() -> (u16, Arc<ClientConfig>) {
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let identity = rcgen::generate_simple_self_signed(["localhost".to_owned()]).unwrap();
        let certificate = identity.cert.der().clone();
        let key = PrivatePkcs8KeyDer::from(identity.signing_key.serialize_der());

        let server = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![certificate.clone()], key.into())
            .unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(certificate).unwrap();
        let client = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server));
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let Ok(stream) = acceptor.accept(stream).await else {
                        return;
                    };
                    let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                    socket
                        .send(Message::Ping(Default::default()))
                        .await
                        .unwrap();
                    while let Some(Ok(message)) = socket.next().await {
                        if message.is_binary() {
                            socket.send(message).await.unwrap();
                        }
                    }
                });
            }
        });
        (port, Arc::new(client))
    }

    async fn assert_echoes(socket: Socket) {
        use livekit_net::WsConnection as _;

        let (writer, reader) = socket.split();
        let connection = Connection {
            writer: Mutex::new(writer),
            reader: Mutex::new(reader),
        };
        connection.send(vec![1, 2, 3]).await.unwrap();
        assert_eq!(connection.recv().await.unwrap(), Some(vec![1, 2, 3]));
        connection.close().await;
        assert_eq!(connection.recv().await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_certificate_the_configuration_trusts_is_accepted() {
        let (port, tls) = echo_server().await;
        let url = format!("wss://localhost:{port}/rtc");
        let socket = WebSocketClient::new(tls)
            .open(&url, &[], None)
            .await
            .unwrap();
        assert_echoes(socket).await;
    }

    #[tokio::test]
    async fn a_certificate_of_an_unknown_issuer_is_refused() {
        let (port, _) = echo_server().await;
        let url = format!("wss://localhost:{port}/rtc");
        let client = WebSocketClient::new(super::super::tls::client_config());
        let error = client.open(&url, &[], None).await.unwrap_err();
        assert!(
            matches!(&error, TransportError::Connection(m) if m.contains("certificate")),
            "{error}"
        );
    }

    #[tokio::test]
    async fn tls_runs_inside_a_proxys_tunnel() {
        let (port, tls) = echo_server().await;
        let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_url = format!("http://user:pass@{}", proxy.local_addr().unwrap())
            .parse()
            .unwrap();
        let proxied = tokio::spawn(async move {
            let (mut client, _) = proxy.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(client.read_u8().await.unwrap());
            }
            client
                .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                .await
                .unwrap();
            let mut server = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
            String::from_utf8(request).unwrap()
        });

        let url = format!("wss://localhost:{port}/rtc");
        let socket = WebSocketClient::new(tls)
            .open(&url, &[], Some(proxy_url))
            .await
            .unwrap();
        assert_echoes(socket).await;

        let request = proxied.await.unwrap();
        assert!(request.starts_with(&format!("CONNECT localhost:{port} HTTP/1.1\r\n")));
        assert!(request.contains("Proxy-Authorization: Basic dXNlcjpwYXNz\r\n"));
    }

    #[tokio::test]
    async fn a_refused_upgrade_reports_its_status() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/rtc", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 1024];
            let _ = stream.read(&mut request).await.unwrap();
            let refusal = b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n";
            stream.write_all(refusal).await.unwrap();
        });
        let client = WebSocketClient::new(super::super::tls::client_config());
        let error = client.open(&url, &[], None).await.unwrap_err();
        assert!(
            matches!(error, TransportError::Http { status: 403 }),
            "{error}"
        );
    }
}
