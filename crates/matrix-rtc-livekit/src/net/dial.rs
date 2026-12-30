// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! TCP connections: directly, with staggered attempts over the host's
//! addresses (after RFC 8305), or through an HTTP proxy.

use std::{io, net::SocketAddr, time::Duration};

use base64::Engine as _;
use futures_util::{StreamExt, stream::FuturesUnordered};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use url::Url;

/// How long an attempt runs alone before the next one starts beside it.
const ATTEMPT_DELAY: Duration = Duration::from_millis(250);

/// A host with fewer addresses is tried again on new sockets: a dropped SYN is
/// otherwise only retried by the kernel, from the same port.
const MIN_ATTEMPTS: usize = 3;

/// The largest answer to `CONNECT` we read.
const MAX_PROXY_RESPONSE: usize = 16 * 1024;

/// The proxy of the environment for `url`, `None` when unset or empty.
pub(super) fn proxy_for(url: &Url) -> io::Result<Option<Url>> {
    let names = match url.scheme() {
        "wss" => ["HTTPS_PROXY", "https_proxy"],
        _ => ["HTTP_PROXY", "http_proxy"],
    };
    let Some(proxy) = names.iter().find_map(|name| std::env::var(name).ok()) else {
        return Ok(None);
    };
    if proxy.is_empty() {
        return Ok(None);
    }
    Url::parse(&proxy)
        .map(Some)
        .map_err(|error| invalid(format!("invalid proxy URL: {error}")))
}

/// Connects to `url`'s host and port, through `proxy` when there is one.
pub(super) async fn connect(url: &Url, proxy: Option<&Url>) -> io::Result<TcpStream> {
    let target = authority(url)?;
    let Some(proxy) = proxy else {
        return connect_staggered(&target).await;
    };
    let stream = connect_staggered(&authority(proxy)?).await?;
    open_tunnel(stream, &target, proxy).await
}

/// `host:port`, an IPv6 host in brackets.
fn authority(url: &Url) -> io::Result<String> {
    let host = url
        .host_str()
        .ok_or_else(|| invalid("the URL has no host"))?;
    let port = url
        .port_or_known_default()
        .ok_or_else(|| invalid("the URL has no port"))?;
    Ok(format!("{host}:{port}"))
}

async fn connect_staggered(authority: &str) -> io::Result<TcpStream> {
    let addrs = alternate_families(tokio::net::lookup_host(authority).await?.collect());
    race(&addrs, ATTEMPT_DELAY, TcpStream::connect).await
}

/// Alternates IPv6 and IPv4, first the family the resolver put first, so that
/// the second attempt does not depend on the first one's family working.
fn alternate_families(addrs: Vec<SocketAddr>) -> Vec<SocketAddr> {
    let first_is_ipv6 = addrs.first().is_some_and(SocketAddr::is_ipv6);
    let (first, second): (Vec<_>, Vec<_>) = addrs
        .into_iter()
        .partition(|addr| addr.is_ipv6() == first_is_ipv6);
    let (mut first, mut second) = (first.into_iter(), second.into_iter());
    let mut ordered = Vec::new();
    loop {
        let pair = [first.next(), second.next()];
        if pair == [None, None] {
            return ordered;
        }
        ordered.extend(pair.into_iter().flatten());
    }
}

/// The first of `addrs` to connect. The next attempt starts when `delay` has
/// passed or an earlier attempt failed.
async fn race<T, F>(
    addrs: &[SocketAddr],
    delay: Duration,
    connect: impl Fn(SocketAddr) -> F,
) -> io::Result<T>
where
    F: Future<Output = io::Result<T>>,
{
    let mut waiting = addrs.iter().cycle().take(addrs.len().max(MIN_ATTEMPTS));
    let mut running = FuturesUnordered::new();
    let mut last_error = invalid("the host has no address");
    loop {
        let next = waiting.next();
        if let Some(addr) = next {
            running.push(connect(*addr));
        }
        tokio::select! {
            Some(result) = running.next() => match result {
                Ok(stream) => return Ok(stream),
                Err(error) => last_error = error,
            },
            () = tokio::time::sleep(delay), if next.is_some() => {}
            else => return Err(last_error),
        }
    }
}

/// Asks `proxy`, at the other end of `stream`, for a tunnel to `target`.
async fn open_tunnel(mut stream: TcpStream, target: &str, proxy: &Url) -> io::Result<TcpStream> {
    let mut request = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n");
    if let Some(password) = proxy.password() {
        let credentials = base64::engine::general_purpose::STANDARD
            .encode(format!("{}:{password}", proxy.username()));
        request.push_str(&format!("Proxy-Authorization: Basic {credentials}\r\n"));
    }
    request.push_str("\r\n");
    stream.write_all(request.as_bytes()).await?;

    // Byte by byte, so that nothing sent through the tunnel is consumed.
    let mut response = Vec::new();
    while !response.ends_with(b"\r\n\r\n") {
        if response.len() == MAX_PROXY_RESPONSE {
            return Err(invalid("the proxy's answer is too long"));
        }
        response.push(stream.read_u8().await?);
    }
    let response = String::from_utf8_lossy(&response);
    let status = response.lines().next().unwrap_or_default();
    if status
        .split_whitespace()
        .nth(1)
        .is_some_and(|code| code.starts_with('2'))
    {
        Ok(stream)
    } else {
        Err(io::Error::other(format!(
            "the proxy refused the tunnel: {status}"
        )))
    }
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    fn addrs<const N: usize>(addrs: [&str; N]) -> Vec<SocketAddr> {
        addrs.map(|addr| addr.parse().unwrap()).to_vec()
    }

    #[test]
    fn families_alternate_in_the_resolvers_order() {
        let resolved = addrs(["[2001:db8::1]:1", "[2001:db8::2]:1", "192.0.2.1:1"]);
        let expected = addrs(["[2001:db8::1]:1", "192.0.2.1:1", "[2001:db8::2]:1"]);
        assert_eq!(alternate_families(resolved), expected);
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_address_is_bypassed_after_the_delay() {
        let addrs = addrs(["192.0.2.1:1", "192.0.2.2:1"]);
        let start = tokio::time::Instant::now();
        let won = race(&addrs, ATTEMPT_DELAY, |addr| async move {
            if addr.ip().to_string() == "192.0.2.1" {
                std::future::pending::<()>().await;
            }
            Ok(addr)
        })
        .await
        .unwrap();
        assert_eq!(won, addrs[1]);
        assert_eq!(start.elapsed(), ATTEMPT_DELAY);
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_address_is_followed_at_once_and_the_last_error_is_kept() {
        let tried = Mutex::new(Vec::new());
        let addrs = addrs(["192.0.2.1:1"]);
        let start = tokio::time::Instant::now();
        let error = race(&addrs, ATTEMPT_DELAY, |addr| {
            tried.lock().unwrap().push(addr);
            async { Err::<(), _>(io::ErrorKind::ConnectionRefused.into()) }
        })
        .await
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
        assert_eq!(tried.lock().unwrap().len(), MIN_ATTEMPTS);
        assert_eq!(start.elapsed(), Duration::ZERO);
    }
}
