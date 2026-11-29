//! Opening a TCP socket: the keep-alive and segment size settings applied as soon as a socket
//! exists, and the connect itself, direct or through a SOCKS5 proxy. tokio-socks speaks the
//! handshake. What its failures mean to the client is decided here.

use std::io;
use std::net::SocketAddr;

use socket2::{SockRef, TcpKeepalive};
use tokio::net::{TcpSocket, TcpStream, lookup_host};

use tokio_socks::tcp::Socks5Stream;
use tokio_socks::{IntoTargetAddr, TargetAddr};

use crate::config::{Connection, KeepAlive, Proxy};
use crate::error::{ConnectionKind, Error};

/// Applies the keep-alive and segment size options to a socket. A failure only degrades the
/// connection, so it is logged and the socket is used anyway.
pub(crate) fn configure(socket: SockRef<'_>, options: &Connection) {
  if let Some(options) = &options.keepalive
    && let Err(error) = socket.set_tcp_keepalive(&keepalive(options))
  {
    tracing::warn!(%error, "failed to set TCP keep-alive; performance is degraded");
  }
  if let Some(mss) = options.max_segment_size {
    set_max_segment_size(&socket, mss);
  }
}

fn keepalive(options: &KeepAlive) -> TcpKeepalive {
  let keepalive = TcpKeepalive::new()
    .with_time(options.idle)
    .with_interval(options.interval);
  #[cfg(any(
    target_os = "android",
    target_os = "freebsd",
    target_os = "linux",
    target_os = "macos",
    target_os = "netbsd",
    windows
  ))]
  let keepalive = keepalive.with_retries(options.probes);
  keepalive
}

#[cfg(unix)]
fn set_max_segment_size(socket: &SockRef<'_>, mss: u32) {
  if let Err(error) = socket.set_tcp_mss(mss) {
    tracing::warn!(%error, mss, "failed to set TCP_MAXSEG; performance is degraded");
  }
}

#[cfg(not(unix))]
fn set_max_segment_size(_socket: &SockRef<'_>, mss: u32) {
  tracing::warn!(mss, "TCP_MAXSEG cannot be set on this platform");
}

/// Connects to `remote`, through the proxy when the options name one. The caller bounds the
/// whole of it, proxy handshake included, with one deadline.
pub(crate) async fn connect(remote: SocketAddr, options: &Connection) -> Result<TcpStream, Error> {
  match &options.proxy {
    None => connect_direct(remote, options)
      .await
      .map_err(|error| Error::connection_from(ConnectionKind::Other, error.to_string(), error)),
    Some(proxy) => connect_through(proxy, TargetAddr::Ip(remote), options).await,
  }
}

/// Connects to the host `name` through `proxy`, which resolves the name, so no lookup of it is
/// made here. Bounded by the caller like [`connect`].
pub(crate) async fn connect_named(
  proxy: &Proxy,
  name: &str,
  port: u16,
  options: &Connection,
) -> Result<TcpStream, Error> {
  // the only failure for a name is one longer than its one-byte length in the request can say
  let destination = (name, port).into_target_addr().map_err(|_| {
    Error::connection(
      ConnectionKind::Proxy,
      format!(
        "the host name is {} bytes long, over the 255 a SOCKS5 request holds",
        name.len()
      ),
    )
  })?;
  connect_through(proxy, destination, options).await
}

async fn connect_direct(remote: SocketAddr, options: &Connection) -> io::Result<TcpStream> {
  let socket = match remote {
    SocketAddr::V4(_) => TcpSocket::new_v4()?,
    SocketAddr::V6(_) => TcpSocket::new_v6()?,
  };
  configure(SockRef::from(&socket), options);
  socket.connect(remote).await
}

async fn connect_through(
  proxy: &Proxy,
  destination: TargetAddr<'_>,
  options: &Connection,
) -> Result<TcpStream, Error> {
  let proxy_address = resolve(&proxy.address, proxy.port).await.map_err(|error| {
    Error::connection(
      ConnectionKind::Proxy,
      format!("failed to connect to proxy: {error}"),
    )
  })?;
  tracing::debug!(proxy = %proxy_address, ?destination, "connecting through proxy");
  let stream = connect_direct(proxy_address, options)
    .await
    .map_err(|error| proxy_error(tokio_socks::Error::Io(error)))?;
  let stream = match &proxy.credentials {
    None => Socks5Stream::connect_with_socket(stream, destination).await,
    Some(credentials) => {
      Socks5Stream::connect_with_password_and_socket(
        stream,
        destination,
        &credentials.username,
        credentials.password.expose(),
      )
      .await
    }
  };
  Ok(stream.map_err(proxy_error)?.into_inner())
}

/// A failure to reach the proxy, to authenticate to it, or of the proxy to reach the destination.
/// A destination that refused the proxy's connection carries a refused connect as its cause, as
/// a direct connect would.
fn proxy_error(error: tokio_socks::Error) -> Error {
  use tokio_socks::Error as Socks;
  let failed = |reply: &str| format!("SOCKS connection failed: {reply}");
  let invalid = |what: &str| format!("invalid reply from proxy: {what}");
  let message = match error {
    Socks::Io(error) => {
      return Error::connection_from(
        ConnectionKind::Proxy,
        format!("failed to connect to proxy: {error}"),
        error,
      );
    }
    Socks::ConnectionRefused => {
      return Error::connection_from(
        ConnectionKind::Proxy,
        failed("connection refused"),
        io::Error::from(io::ErrorKind::ConnectionRefused),
      );
    }
    Socks::GeneralSocksServerFailure => failed("general SOCKS server failure"),
    Socks::ConnectionNotAllowedByRuleset => failed("connection not allowed by ruleset"),
    Socks::NetworkUnreachable => failed("network unreachable"),
    Socks::HostUnreachable => failed("host unreachable"),
    Socks::TtlExpired => failed("TTL expired"),
    Socks::CommandNotSupported => failed("command not supported"),
    Socks::AddressTypeNotSupported => failed("address type not supported"),
    Socks::AuthorizationRequired => "the proxy asks for credentials and none are set".into(),
    Socks::PasswordAuthFailure(code) => format!("authentication failed: error code {code}"),
    Socks::NoAcceptableAuthMethods => {
      "the proxy accepts none of the offered authentication methods".into()
    }
    Socks::InvalidResponseVersion => invalid("wrong version"),
    Socks::InvalidReservedByte => invalid("nonzero reserved byte"),
    // tokio-socks reports an unassigned reply code with the same variant
    Socks::UnknownAuthMethod => invalid("unknown authentication method or reply code"),
    Socks::UnknownAddressType => invalid("unknown bound address type"),
    // the destination was checked before dialing, so only the bound name can be invalid
    Socks::InvalidTargetAddress(_) => invalid("bound host name is not UTF-8"),
    // a CONNECT over an open socket with validated credentials yields none of these
    error @ (Socks::ParseError(_)
    | Socks::ProxyServerUnreachable
    | Socks::InvalidAuthValues(_)
    | Socks::UnknownError
    | Socks::IdentdAuthFailure
    | Socks::InvalidUserIdAuthFailure) => format!("SOCKS handshake failed: {error}"),
  };
  Error::connection(ConnectionKind::Proxy, message)
}

/// Resolves a host name or IP literal, preferring an IPv4 address and falling back to the first
/// IPv6 one when there is none.
pub(crate) async fn resolve(address: &str, port: u16) -> io::Result<SocketAddr> {
  if let Ok(ip) = address.parse() {
    return Ok(SocketAddr::new(ip, port));
  }
  let addresses: Vec<SocketAddr> = lookup_host((address, port)).await?.collect();
  prefer_ipv4(&addresses)
    .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no addresses found"))
}

fn prefer_ipv4(addresses: &[SocketAddr]) -> Option<SocketAddr> {
  addresses
    .iter()
    .find(|address| address.is_ipv4())
    .or(addresses.first())
    .copied()
}

#[cfg(test)]
mod tests {
  use std::time::Duration;

  use tokio::io::{AsyncReadExt, AsyncWriteExt};
  use tokio::net::TcpListener;

  use super::*;
  use crate::config::Config;
  use crate::error::Repr;

  /// a socket connected with the options the server connection is made with
  async fn server_socket(options: Config) -> (TcpStream, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let options = options.effective_server_connection_options();
    let stream = connect(listener.local_addr().unwrap(), &options)
      .await
      .unwrap();
    (stream, listener)
  }

  #[tokio::test]
  async fn the_server_socket_gets_the_server_keepalive_and_segment_size() {
    let mut options = Config::default();
    options.server_connection.max_segment_size = Some(1200);
    let (stream, _listener) = server_socket(options).await;
    let socket = SockRef::from(&stream);
    assert!(socket.keepalive().unwrap());
    #[cfg(target_os = "linux")]
    {
      assert_eq!(
        socket.tcp_keepalive_time().unwrap(),
        Duration::from_secs(10)
      );
      assert_eq!(
        socket.tcp_keepalive_interval().unwrap(),
        Duration::from_secs(2)
      );
      assert_eq!(socket.tcp_keepalive_retries().unwrap(), 3);
      // the kernel reports the segment size it settled on, which can only be smaller
      assert!(socket.tcp_mss().unwrap() <= 1200);
    }
  }

  /// a proxy that accepts no authentication and answers the CONNECT request with `reply`, or
  /// closes without answering the method selection when there is none
  async fn proxy_answering(reply: Option<u8>) -> Result<TcpStream, Error> {
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = proxy.local_addr().unwrap();
    let served = tokio::spawn(async move {
      let (mut socket, _) = proxy.accept().await.unwrap();
      let mut methods = [0; 3];
      socket.read_exact(&mut methods).await.unwrap();
      let Some(reply) = reply else { return };
      socket.write_all(&[5, 0]).await.unwrap();
      let mut request = [0; 10];
      socket.read_exact(&mut request).await.unwrap();
      socket
        .write_all(&[5, reply, 0, 1, 0, 0, 0, 0, 0, 0])
        .await
        .unwrap();
    });
    let mut options = Config::default().effective_server_connection_options();
    options.proxy = Some(Proxy::new(address.ip().to_string(), address.port()));
    let result = connect("10.1.2.3:2271".parse().unwrap(), &options).await;
    served.await.unwrap();
    result
  }

  fn proxy_cause(result: Result<TcpStream, Error>) -> Option<io::ErrorKind> {
    match result.as_ref().map(|_| ()).map_err(Error::repr) {
      Err(Repr::Connection {
        kind: ConnectionKind::Proxy,
        source,
        ..
      }) => source
        .as_ref()
        .and_then(|source| source.downcast_ref::<io::Error>())
        .map(io::Error::kind),
      other => panic!("expected a proxy error, got {other:?}"),
    }
  }

  #[tokio::test]
  async fn a_failed_reply_other_than_refused_has_no_cause() {
    // reply 4: host unreachable, which must not evict the address as a refusal does
    let unreachable = proxy_answering(Some(4)).await;
    assert_eq!(proxy_cause(unreachable), None);
  }

  #[tokio::test]
  async fn a_proxy_closing_mid_handshake_is_a_proxy_error() {
    let closed = proxy_answering(None).await;
    assert_eq!(proxy_cause(closed), Some(io::ErrorKind::UnexpectedEof));
  }

  fn proxy_message(result: Result<TcpStream, Error>) -> String {
    match result.as_ref().map(|_| ()).map_err(Error::repr) {
      Err(Repr::Connection {
        kind: ConnectionKind::Proxy,
        message,
        ..
      }) => message.clone(),
      other => panic!("expected a proxy error, got {other:?}"),
    }
  }

  /// a proxy that asks for a username and password, answers them with `status`, and on success
  /// completes the CONNECT and sends `b"after"`. Returns the client's result and the username
  /// and password the proxy received
  async fn proxy_authenticating(status: u8) -> (Result<TcpStream, Error>, Vec<u8>, Vec<u8>) {
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = proxy.local_addr().unwrap();
    let served = tokio::spawn(async move {
      let (mut socket, _) = proxy.accept().await.unwrap();
      let mut methods = [0; 4];
      socket.read_exact(&mut methods).await.unwrap();
      assert_eq!(methods, [5, 2, 0, 2]);
      socket.write_all(&[5, 2]).await.unwrap();
      assert_eq!(socket.read_u8().await.unwrap(), 1);
      let mut username = vec![0; socket.read_u8().await.unwrap().into()];
      socket.read_exact(&mut username).await.unwrap();
      let mut password = vec![0; socket.read_u8().await.unwrap().into()];
      socket.read_exact(&mut password).await.unwrap();
      socket.write_all(&[1, status]).await.unwrap();
      if status == 0 {
        let mut request = [0; 10];
        socket.read_exact(&mut request).await.unwrap();
        socket
          .write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0])
          .await
          .unwrap();
        socket.write_all(b"after").await.unwrap();
      }
      (username, password)
    });
    let mut options = Config::default().effective_server_connection_options();
    options.proxy =
      Some(Proxy::new(address.ip().to_string(), address.port()).credentials("user", "secret"));
    let result = connect("10.1.2.3:2271".parse().unwrap(), &options).await;
    let (username, password) = served.await.unwrap();
    (result, username, password)
  }

  #[tokio::test]
  async fn the_configured_credentials_reach_the_proxy() {
    let (result, username, password) = proxy_authenticating(0).await;
    assert_eq!(
      (&username[..], &password[..]),
      (&b"user"[..], &b"secret"[..])
    );
    let mut after = [0; 5];
    result.unwrap().read_exact(&mut after).await.unwrap();
    assert_eq!(&after, b"after");
  }

  #[tokio::test]
  async fn rejected_credentials_are_a_proxy_error() {
    let (result, ..) = proxy_authenticating(1).await;
    let rejected = result.as_ref().map(|_| ()).map_err(Error::repr);
    assert!(
      matches!(
        rejected,
        Err(Repr::Connection { kind: ConnectionKind::Proxy, message, source: None })
          if message == "authentication failed: error code 1"
      ),
      "{rejected:?}"
    );
  }

  #[tokio::test]
  async fn a_refused_destination_reads_apart_from_an_unreachable_proxy() {
    let refused = proxy_answering(Some(5)).await;
    assert_eq!(
      proxy_message(refused),
      "SOCKS connection failed: connection refused"
    );

    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = closed.local_addr().unwrap();
    drop(closed);
    let mut options = Config::default().effective_server_connection_options();
    options.proxy = Some(Proxy::new(address.ip().to_string(), address.port()));
    let unreachable = connect("10.1.2.3:2271".parse().unwrap(), &options).await;
    assert!(proxy_message(unreachable).starts_with("failed to connect to proxy: "));
  }

  #[tokio::test]
  async fn a_host_name_too_long_for_the_request_is_refused_before_dialing() {
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = proxy.local_addr().unwrap();
    // the request head of the first connection, or none when it sends nothing
    let served = tokio::spawn(async move {
      let (mut socket, _) = proxy.accept().await.unwrap();
      let mut methods = [0; 3];
      socket.read_exact(&mut methods).await.ok()?;
      socket.write_all(&[5, 0]).await.unwrap();
      let mut head = [0; 5];
      socket.read_exact(&mut head).await.unwrap();
      Some(head)
    });
    let options = Config::default().effective_server_connection_options();
    let proxy = Proxy::new(address.ip().to_string(), address.port());
    let result = connect_named(&proxy, &"x".repeat(256), 2271, &options).await;
    // a connection that sends nothing, so the proxy sees one even when the client made none.
    // refused when the client's connection was the one the proxy took
    drop(TcpStream::connect(address).await);
    assert_eq!(served.await.unwrap(), None);
    assert_eq!(
      proxy_message(result),
      "the host name is 256 bytes long, over the 255 a SOCKS5 request holds"
    );
  }

  #[test]
  fn an_ipv4_address_wins_over_an_earlier_ipv6_one() {
    let v6: SocketAddr = "[::1]:2271".parse().unwrap();
    let v4: SocketAddr = "127.0.0.1:2271".parse().unwrap();
    assert_eq!(prefer_ipv4(&[v6, v4]), Some(v4));
    assert_eq!(prefer_ipv4(&[v6]), Some(v6));
    assert_eq!(prefer_ipv4(&[]), None);
  }
}
