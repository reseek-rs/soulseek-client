//! A connection's identity and life: who it is with, which way it was opened, its state, the
//! inactivity timeout, and the disconnect that happens exactly once with a reason every observer
//! sees.

use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::{Instant, sleep_until};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;
use uuid::Uuid;

use crate::config::Connection;
use crate::error::Error;

bitflags::bitflags! {
  /// Who opened a connection and whether it went through the server's relay. An established
  /// connection is one of the four `{OUTBOUND, INBOUND} | {DIRECT, INDIRECT}` pairs; an accepted
  /// connection whose first message has not been read yet has none.
  #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
  pub struct ConnKind: u8 {
    /// the client connected to the remote
    const OUTBOUND = 1;
    /// the remote connected to the client
    const INBOUND = 2;
    /// the connecting side dialed the other directly
    const DIRECT = 4;
    /// the connecting side dialed because the server relayed a request from the other
    const INDIRECT = 8;
  }
}

/// Where a connection is in its life. The reason travels with `Disconnected`.
#[derive(Clone, Debug)]
pub enum ConnState {
  /// made, not yet connecting
  Pending,
  /// the TCP connect or proxy handshake is in progress
  Connecting,
  /// reads and writes are possible
  Connected,
  /// the disconnect is under way
  Disconnecting,
  /// closed, for the reason given
  Disconnected(Disconnect),
}

impl fmt::Display for ConnState {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      Self::Pending => "Pending",
      Self::Connecting => "Connecting",
      Self::Connected => "Connected",
      Self::Disconnecting => "Disconnecting",
      Self::Disconnected(_) => "Disconnected",
    })
  }
}

/// Why a connection was closed
#[derive(Clone, Debug)]
pub struct Disconnect {
  pub message: String,
  pub error: Option<Error>,
}

/// the instant of the last byte read or written
struct Activity {
  base: Instant,
  /// nanoseconds after `base`
  last: AtomicU64,
  /// holds that keep the connection counted as active, as a transfer waiting on its governor
  held: AtomicUsize,
}

impl Activity {
  fn new() -> Self {
    Self {
      base: Instant::now(),
      last: AtomicU64::new(0),
      held: AtomicUsize::new(0),
    }
  }

  fn touch(&self) {
    // saturates after 584 years of connection
    let nanos = u64::try_from(self.base.elapsed().as_nanos()).unwrap_or(u64::MAX);
    self.last.store(nanos, Ordering::Relaxed);
  }

  fn last(&self) -> Instant {
    self.base + Duration::from_nanos(self.last.load(Ordering::Relaxed))
  }
}

struct Shared {
  id: Uuid,
  remote: SocketAddr,
  username: Option<String>,
  kind: ConnKind,
  options: Connection,
  state: watch::Sender<ConnState>,
  /// set once the connection is to close after the writes already queued on it; writes are
  /// refused from then on
  closing: AtomicBool,
  /// canceled when the connection is disconnected; stops its tasks and in-flight I/O
  closed: CancellationToken,
  activity: Activity,
  span: tracing::Span,
}

/// The shared view of a connection: its identity, state and disconnect. Clones are cheap and
/// all refer to the same connection.
#[derive(Clone)]
pub struct ConnHandle {
  shared: Arc<Shared>,
}

impl fmt::Debug for ConnHandle {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ConnHandle")
      .field("id", &self.shared.id)
      .field("remote", &self.shared.remote)
      .field("username", &self.shared.username)
      .field("kind", &self.shared.kind)
      .field("state", &self.state().to_string())
      .finish()
  }
}

impl ConnHandle {
  pub(super) fn new(
    remote: SocketAddr,
    username: Option<String>,
    kind: ConnKind,
    options: Connection,
    state: ConnState,
  ) -> Self {
    let id = Uuid::new_v4();
    let span = tracing::info_span!(
      "connection",
      %id,
      %remote,
      username = username.as_deref(),
      ?kind
    );
    Self {
      shared: Arc::new(Shared {
        id,
        remote,
        username,
        kind,
        options,
        state: watch::Sender::new(state),
        closing: AtomicBool::new(false),
        closed: CancellationToken::new(),
        activity: Activity::new(),
        span,
      }),
    }
  }

  /// unique per connection object; a socket handed to a new connection gets a new id
  pub fn id(&self) -> Uuid {
    self.shared.id
  }

  /// the address of the other end
  pub fn remote(&self) -> SocketAddr {
    self.shared.remote
  }

  /// the peer this connection belongs to; `None` for the server connection and for an accepted
  /// connection not identified yet
  pub fn username(&self) -> Option<&str> {
    self.shared.username.as_deref()
  }

  /// who opened the connection and how
  pub fn kind(&self) -> ConnKind {
    self.shared.kind
  }

  /// the options the connection was made with
  pub fn options(&self) -> &Connection {
    &self.shared.options
  }

  /// the state right now
  pub fn state(&self) -> ConnState {
    self.shared.state.borrow().clone()
  }

  /// time since the last byte was read or written
  pub fn inactive_time(&self) -> Duration {
    self.shared.activity.last().elapsed()
  }

  /// canceled once the connection is disconnected
  pub fn cancellation(&self) -> &CancellationToken {
    &self.shared.closed
  }

  /// the span the connection's log lines belong to
  pub fn span(&self) -> &tracing::Span {
    &self.shared.span
  }

  pub(super) fn is_connected(&self) -> bool {
    matches!(*self.shared.state.borrow(), ConnState::Connected)
  }

  /// the connection is up: neither closing nor closed
  pub(crate) fn is_open(&self) -> bool {
    self.is_connected() && !self.is_closing()
  }

  /// the connection is to close once the writes already queued on it are out
  pub(super) fn is_closing(&self) -> bool {
    self.shared.closing.load(Ordering::Acquire)
  }

  /// marks the connection to close once the writes already queued on it are out
  pub(super) fn close_after_writes(&self) {
    self.shared.closing.store(true, Ordering::Release);
  }

  /// Closes the connection with `message` and `error` as the reason, returning whether this
  /// call closed it. Only the first call on an open connection does anything; the reason it
  /// gives is the one every observer sees.
  pub fn disconnect(&self, message: impl Into<String>, error: Option<Error>) -> bool {
    let closing = self.shared.state.send_if_modified(|state| match state {
      ConnState::Pending | ConnState::Connecting | ConnState::Connected => {
        *state = ConnState::Disconnecting;
        true
      }
      ConnState::Disconnecting | ConnState::Disconnected(_) => false,
    });
    if !closing {
      return false;
    }
    let message = message.into();
    self.shared.span.in_scope(|| match &error {
      Some(error) => tracing::debug!(message, %error, "connection closed"),
      None => tracing::debug!(message, "connection closed"),
    });
    self.shared.closed.cancel();
    self
      .shared
      .state
      .send_replace(ConnState::Disconnected(Disconnect { message, error }));
    true
  }

  /// resolves with the reason once the connection is disconnected
  pub async fn disconnected(&self) -> Disconnect {
    let mut state = self.shared.state.subscribe();
    loop {
      if let ConnState::Disconnected(reason) = &*state.borrow_and_update() {
        return reason.clone();
      }
      state
        .changed()
        .await
        .expect("the state sender lives in the shared state this handle keeps alive");
    }
  }

  /// whether the connection closed for going its inactivity timeout without a byte
  pub fn went_silent(&self) -> bool {
    matches!(
      &*self.shared.state.borrow(),
      ConnState::Disconnected(reason) if reason.error.as_ref().is_some_and(Error::is_timeout)
    )
  }

  /// the message of the disconnect reason, for errors about I/O the disconnect interrupted
  pub(super) fn closed_message(&self) -> String {
    match &*self.shared.state.borrow() {
      ConnState::Disconnected(reason) => reason.message.clone(),
      _ => "the connection is being closed".into(),
    }
  }

  pub(super) fn not_connected(&self) -> Error {
    Error::invalid_operation(format!(
      "cannot send on a connection that is not connected (state: {})",
      self.state()
    ))
  }

  /// Closes the connection once it goes `timeout` without a byte read or written.
  fn watch_inactivity(&self) {
    let Some(timeout) = self.shared.options.inactivity_timeout else {
      return;
    };
    let handle = self.clone();
    let span = self.shared.span.clone();
    tokio::spawn(
      async move {
        loop {
          let deadline = crate::later(handle.shared.activity.last(), timeout);
          tokio::select! {
            () = handle.shared.closed.cancelled() => return,
            () = sleep_until(deadline) => {}
          }
          if handle.shared.activity.held.load(Ordering::Relaxed) > 0 {
            handle.touch();
            continue;
          }
          if crate::later(handle.shared.activity.last(), timeout) <= Instant::now() {
            let message = format!(
              "inactivity timeout of {} milliseconds was reached",
              timeout.as_millis()
            );
            handle.disconnect(message.clone(), Some(Error::timeout(message)));
            return;
          }
        }
      }
      .instrument(span),
    );
  }

  pub(super) fn connecting(&self) {
    self.shared.state.send_replace(ConnState::Connecting);
  }

  /// the connection is up: activity counts from now and the inactivity timeout starts
  pub(super) fn connected(&self) {
    self.touch();
    self.shared.state.send_replace(ConnState::Connected);
    self.watch_inactivity();
  }

  /// a byte was read or written
  pub(super) fn touch(&self) {
    self.shared.activity.touch();
  }

  /// Counts the connection as active until the hold is dropped, for a wait on the client's own
  /// side, which the remote's silence does not cause.
  pub(crate) fn hold_active(&self) -> ActiveHold {
    self.shared.activity.held.fetch_add(1, Ordering::Relaxed);
    ActiveHold {
      handle: self.clone(),
    }
  }
}

/// Keeps a connection counted as active while it lives
pub(crate) struct ActiveHold {
  handle: ConnHandle,
}

impl Drop for ActiveHold {
  fn drop(&mut self) {
    // the wait just ended, so the inactivity time starts over from now
    self.handle.touch();
    self
      .handle
      .shared
      .activity
      .held
      .fetch_sub(1, Ordering::Relaxed);
  }
}

#[cfg(test)]
mod tests {
  use crate::error::Repr;
  use std::time::Duration;

  use tokio::io::AsyncWriteExt;

  use super::*;
  use crate::conn::tests::pair;

  fn timeout_options() -> Connection {
    Connection {
      inactivity_timeout: Some(Duration::from_secs(15)),
      ..Connection::default()
    }
  }

  // the clock is paused only while nothing waits on the socket: a paused clock jumps to the
  // next timer whenever the runtime is idle, which can be before loopback data is seen

  #[tokio::test]
  async fn inactivity_closes_a_silent_connection() {
    let (conn, _remote) = pair(timeout_options()).await;
    tokio::time::pause();
    tokio::time::sleep(Duration::from_millis(14_900)).await;
    assert!(matches!(conn.handle().state(), ConnState::Connected));
    let reason = conn.handle().disconnected().await;
    assert_eq!(
      reason.message,
      "inactivity timeout of 15000 milliseconds was reached"
    );
    assert!(matches!(
      reason.error.as_ref().map(Error::repr),
      Some(Repr::Timeout(_))
    ));
  }

  #[tokio::test]
  async fn activity_pushes_the_inactivity_deadline_back() {
    let (mut conn, mut remote) = pair(timeout_options()).await;
    tokio::time::pause();
    tokio::time::sleep(Duration::from_secs(10)).await;
    tokio::time::resume();
    remote.write_all(&[1]).await.unwrap();
    conn.read_exact(1).await.unwrap();
    tokio::time::pause();
    tokio::time::sleep(Duration::from_millis(14_900)).await;
    assert!(matches!(conn.handle().state(), ConnState::Connected));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(matches!(conn.handle().state(), ConnState::Disconnected(_)));
  }

  #[tokio::test]
  async fn the_first_disconnect_wins() {
    let (conn, _remote) = pair(Connection::default()).await;
    let handle = conn.handle().clone();
    assert!(handle.disconnect("first", None));
    assert!(!handle.disconnect("second", Some(Error::canceled())));
    let reason = handle.disconnected().await;
    assert_eq!(reason.message, "first");
    assert!(reason.error.is_none());
  }
}
