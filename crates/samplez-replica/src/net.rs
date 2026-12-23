//! openraft's RPCs and the peer requests over HTTP/1.1 on the peer
//! listener's mutual TLS, and the one-shot HTTP requests the bootstrap
//! makes to the Kubernetes API.
//!
//! Every request names the node id it is meant for, and a replica answers
//! only those meant for itself: after a volume loss a new node id answers
//! at the old one's address, and must not vote or append as the old one.
//! Every path carries [`RAFT_VERSION`], so replicas of two raft versions
//! exchange nothing: no vote, no log entry, no join and no report.
//! openraft's types carry serde only with its `serde` feature, which the
//! pinned default feature set leaves out, so they travel as the mirrors
//! the volume stores.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Bytes;
use futures_util::future::BoxFuture;
use http_body_util::{BodyExt, Full, Limited};
use hyper::client::conn::http1::{self, SendRequest};
use hyper::{Method, Request, StatusCode, header};
use hyper_util::rt::TokioIo;
use openraft::BasicNode;
use openraft::error::{NetworkError, ReplicationClosed, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::ConflictHint;
use rustls::ClientConfig;
use rustls::pki_types::ServerName;
use samplez_service::PeerTls;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio::time::Instant;
use tokio_rustls::TlsConnector;

use crate::TypeConfig;
use crate::entry::NodeId;
use crate::peer::{LinkCounts, PeerClient, PeerReply, PeerRequest};
use crate::raft_types::{
    AppendError, AppendRequest, AppendResult, RpcError, Snapshot, SnapshotResponse, StreamingError,
    Vote, VoteRequest, VoteResponse,
};
use crate::snapshot::{StoredEntry, StoredLogId, StoredMembershipConfig, StoredVote};

/// The version of what replicas exchange, raised by a change that a
/// replica of the previous one must not take part in: openraft's RPCs, or
/// what it does on them. It leads every path of the peer listener, which
/// answers 404 to any other, as binaries before it had a version do:
/// they count as 1. A set changes it only by a full stop, unlike
/// [`crate::entry::PROTOCOL`], which a rolling update may raise.
pub const RAFT_VERSION: u32 = 2;

/// How long a peer that answered 404 counts as one of another
/// [`RAFT_VERSION`], unless it answers something else before: longer than
/// anything a replica asks its peers periodically.
const REFUSING_FOR: Duration = Duration::from_secs(10);

type Sender = SendRequest<Full<Bytes>>;

/// The host part of `host:port`, without the brackets of an IPv6 address.
fn host(addr: &str) -> &str {
    let host = addr.rsplit_once(':').map_or(addr, |(host, _)| host);
    host.trim_start_matches('[').trim_end_matches(']')
}

fn timed_out() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "timed out")
}

/// Opens an HTTP/1.1 connection to `addr`, over TLS when `tls` is given.
pub(crate) async fn connect(addr: &str, tls: Option<Arc<ClientConfig>>) -> io::Result<Sender> {
    let resolved: Vec<SocketAddr> = tokio::net::lookup_host(addr).await?.collect();
    connect_to(&resolved, host(addr), tls).await
}

/// Opens an HTTP/1.1 connection to the first of `resolved` that takes
/// it, over TLS to `name` when `tls` is given.
async fn connect_to(
    resolved: &[SocketAddr],
    name: &str,
    tls: Option<Arc<ClientConfig>>,
) -> io::Result<Sender> {
    let tcp = TcpStream::connect(resolved).await?;
    tcp.set_nodelay(true)?;
    match tls {
        Some(config) => {
            let name = ServerName::try_from(name.to_owned())
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
            handshake(TlsConnector::from(config).connect(name, tcp).await?).await
        }
        None => handshake(tcp).await,
    }
}

async fn handshake(io: impl AsyncRead + AsyncWrite + Unpin + Send + 'static) -> io::Result<Sender> {
    let (sender, connection) = http1::handshake(TokioIo::new(io))
        .await
        .map_err(io::Error::other)?;
    tokio::spawn(connection);
    Ok(sender)
}

/// One request on `sender`: the status and the whole body, refused
/// beyond `limit` bytes.
pub(crate) async fn send(
    sender: &mut Sender,
    request: Request<Full<Bytes>>,
    limit: usize,
) -> io::Result<(StatusCode, Bytes)> {
    sender.ready().await.map_err(io::Error::other)?;
    let response = sender
        .send_request(request)
        .await
        .map_err(io::Error::other)?;
    let status = response.status();
    let body = Limited::new(response.into_body(), limit)
        .collect()
        .await
        .map_err(io::Error::other)?;
    Ok((status, body.to_bytes()))
}

pub(crate) fn request(
    method: Method,
    host: &str,
    path: &str,
    body: Vec<u8>,
) -> Request<Full<Bytes>> {
    Request::builder()
        .method(method)
        .uri(path)
        .header(header::HOST, host)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(body)))
        .expect("a valid request")
}

/// Idle connections kept per peer; one more is closed once its request
/// is answered.
pub const MAX_IDLE: usize = 4;

/// How long a dial (name resolution, TCP connect, TLS and HTTP
/// handshakes) may take, whatever the time left to the request waiting
/// for it; and how much longer than its caller waits an exchange may
/// take to give its connection back, before the connection is closed
/// and costs a dial.
pub const DIAL_WITHIN: Duration = Duration::from_secs(1);

/// The connections to one peer address.
#[derive(Default)]
struct Peer {
    idle: Vec<Sender>,
    /// What the address resolved to, kept until a dial to it fails: a
    /// peer restarted under the same name may answer at another.
    resolved: Option<Vec<SocketAddr>>,
    dialing: bool,
    /// Dials ended, and the error of the last one when it failed.
    dials_ended: u64,
    dial_error: Option<(io::ErrorKind, String)>,
    /// Exchanges whose caller stopped waiting, each giving its connection
    /// back once answered.
    orphaned: usize,
}

impl Peer {
    fn take_idle(&mut self) -> Option<Sender> {
        std::iter::from_fn(|| self.idle.pop()).find(|sender| !sender.is_closed())
    }

    /// `sender` back in the pool, or closed beyond [`MAX_IDLE`].
    fn give_back(&mut self, sender: Sender) {
        if self.idle.len() < MAX_IDLE {
            self.idle.push(sender);
        }
    }
}

/// The pool's connections, which dials and exchanges running on after
/// their caller stopped waiting change too.
#[derive(Default)]
struct Conns {
    peers: Mutex<HashMap<String, Peer>>,
    /// Notified when a connection is given back or a dial ends.
    changed: Notify,
}

impl Conns {
    fn with<T>(&self, addr: &str, f: impl FnOnce(&mut Peer) -> T) -> T {
        let mut peers = self.peers.lock().expect("pool lock poisoned");
        f(peers.entry(addr.to_owned()).or_default())
    }
}

/// An exchange's state, changed only under the pool lock.
const RUNNING: u8 = 0;
const ABANDONED: u8 = 1;
const DONE: u8 = 2;

/// Counts an exchange whose caller stops waiting before it is done as
/// orphaned, so that the next request waits for its connection rather
/// than dial another.
struct Waiting {
    conns: Arc<Conns>,
    addr: String,
    state: Arc<AtomicU8>,
}

impl Drop for Waiting {
    fn drop(&mut self) {
        self.conns.with(&self.addr, |peer| {
            if self.state.load(Ordering::Relaxed) == RUNNING {
                self.state.store(ABANDONED, Ordering::Relaxed);
                peer.orphaned += 1;
            }
        });
    }
}

/// Ends an exchange when dropped, however it ends: gives its connection
/// back when it was answered, and counts it out of the orphaned ones.
struct Ended {
    conns: Arc<Conns>,
    addr: String,
    state: Arc<AtomicU8>,
    answered: Option<Sender>,
}

impl Drop for Ended {
    fn drop(&mut self) {
        self.conns.with(&self.addr, |peer| {
            if self.state.swap(DONE, Ordering::Relaxed) == ABANDONED {
                peer.orphaned -= 1;
            }
            if let Some(sender) = self.answered.take() {
                peer.give_back(sender);
            }
        });
        self.conns.changed.notify_waiters();
    }
}

/// Connections to the other replicas, kept open between requests, at
/// most [`MAX_IDLE`] idle ones per peer.
///
/// A request that runs out of time does not cost its connection: it
/// fails at its deadline while the exchange runs on and gives the
/// connection back once answered. A request finding no idle connection
/// waits for one given back or dialed and never dials within its own
/// time: a dial runs on its own within [`DIAL_WITHIN`], one at a time
/// per peer, none while an orphaned exchange is still to give one back,
/// and its connection joins the pool whether or not anyone still waits.
/// An address is resolved on its first dial and again after a dial to
/// what it resolved to fails.
pub struct Pool {
    tls: Arc<PeerTls>,
    conns: Arc<Conns>,
    counts: Mutex<BTreeMap<NodeId, LinkCounts>>,
    max_response: usize,
    /// When each address last answered 404 ([`RAFT_VERSION`]).
    refusing: Mutex<BTreeMap<String, Instant>>,
}

impl Pool {
    /// A pool reading answers of up to `max_response` bytes: at least
    /// [`crate::peer::max_response`] of the engine's `delayBudgetSamples`,
    /// so that a donor's core, its delay lines' history included, fits.
    pub fn new(tls: Arc<PeerTls>, max_response: usize) -> Arc<Pool> {
        Arc::new(Pool {
            tls,
            conns: Arc::default(),
            counts: Mutex::default(),
            max_response,
            refusing: Mutex::default(),
        })
    }

    fn count(&self, to: NodeId, f: impl FnOnce(&mut LinkCounts)) {
        let mut counts = self.counts.lock().expect("counts lock poisoned");
        f(counts.entry(to).or_insert(LinkCounts {
            node: to,
            ..LinkCounts::default()
        }));
    }

    /// Notes whether `addr` answered as a replica of another
    /// [`RAFT_VERSION`], and logs when it starts to.
    fn heard_version(&self, addr: &str, other: bool) {
        let mut refusing = self.refusing.lock().expect("refusing lock poisoned");
        if !other {
            refusing.remove(addr);
            return;
        }
        let now = Instant::now();
        let before = refusing.insert(addr.to_owned(), now);
        if before.is_none_or(|at| now - at >= REFUSING_FOR) {
            tracing::error!(
                peer = addr,
                raft_version = RAFT_VERSION,
                "the peer runs another raft version: neither takes part in the other's set; \
                 stop every replica, then start all of them on one version"
            );
        }
    }

    /// POSTs `body` to `path` below [`RAFT_VERSION`] on `addr`, node `to`
    /// when given, within `within`; a status other than 200 is an error.
    async fn post(
        &self,
        to: Option<NodeId>,
        addr: &str,
        path: &str,
        body: Vec<u8>,
        within: Duration,
    ) -> io::Result<Bytes> {
        let deadline = Instant::now() + within;
        let mut sender = tokio::time::timeout_at(deadline, self.ready(to, addr))
            .await
            .map_err(|_| timed_out())??;
        let path = format!("/v{RAFT_VERSION}{path}");
        let request = request(Method::POST, host(addr), &path, body);
        let state = Arc::new(AtomicU8::new(RUNNING));
        let exchange = tokio::spawn({
            let mut ended = Ended {
                conns: self.conns.clone(),
                addr: addr.to_owned(),
                state: state.clone(),
                answered: None,
            };
            let limit = self.max_response;
            async move {
                let sent = tokio::time::timeout_at(
                    deadline + DIAL_WITHIN,
                    send(&mut sender, request, limit),
                )
                .await
                .unwrap_or_else(|_| Err(timed_out()));
                if sent.is_ok() {
                    ended.answered = Some(sender);
                }
                // Dropping `ended` hands an answered connection back.
                drop(ended);
                sent
            }
        });
        let _waiting = Waiting {
            conns: self.conns.clone(),
            addr: addr.to_owned(),
            state,
        };
        let (status, body) = tokio::time::timeout_at(deadline, exchange)
            .await
            .map_err(|_| timed_out())?
            .map_err(io::Error::other)??;
        self.heard_version(addr, status == StatusCode::NOT_FOUND);
        if status != StatusCode::OK {
            return Err(io::Error::other(format!("{addr}{path}: {status}")));
        }
        Ok(body)
    }

    /// A connection to `addr`: an idle one, else the next one given back
    /// or dialed. The error of a dial that ends while it waits, when no
    /// connection is idle.
    async fn ready(&self, to: Option<NodeId>, addr: &str) -> io::Result<Sender> {
        let mut seen = None;
        loop {
            let changed = self.conns.changed.notified();
            let mut changed = std::pin::pin!(changed);
            changed.as_mut().enable();
            let mut start = false;
            let ready = self.conns.with(addr, |peer| {
                if let Some(sender) = peer.take_idle() {
                    return Some(Ok(sender));
                }
                let seen = *seen.get_or_insert(peer.dials_ended);
                if peer.dials_ended != seen
                    && let Some((kind, error)) = &peer.dial_error
                {
                    return Some(Err(io::Error::new(*kind, error.clone())));
                }
                if !peer.dialing && peer.orphaned == 0 {
                    peer.dialing = true;
                    start = true;
                }
                None
            });
            if let Some(ready) = ready {
                return ready;
            }
            if start {
                if let Some(to) = to {
                    self.count(to, |c| c.dials += 1);
                }
                tokio::spawn(dial(self.conns.clone(), self.tls.clone(), addr.to_owned()));
            }
            changed.await;
        }
    }
}

/// Dials `addr` within [`DIAL_WITHIN`], to what it resolved to before
/// when that is known, and adds the connection to the pool.
async fn dial(conns: Arc<Conns>, tls: Arc<PeerTls>, addr: String) {
    let resolved = conns.with(&addr, |peer| peer.resolved.clone());
    let dialed = tokio::time::timeout(DIAL_WITHIN, async {
        let resolved = match resolved {
            Some(resolved) => resolved,
            None => tokio::net::lookup_host(addr.as_str()).await?.collect(),
        };
        let tls = tls.client().map_err(io::Error::other)?;
        let sender = connect_to(&resolved, host(&addr), Some(tls)).await?;
        Ok::<_, io::Error>((resolved, sender))
    })
    .await
    .unwrap_or_else(|_| Err(timed_out()));
    conns.with(&addr, |peer| {
        peer.dialing = false;
        peer.dials_ended += 1;
        match dialed {
            Ok((resolved, sender)) => {
                peer.resolved = Some(resolved);
                peer.dial_error = None;
                peer.give_back(sender);
            }
            Err(e) => {
                peer.resolved = None;
                peer.dial_error = Some((e.kind(), e.to_string()));
            }
        }
    });
    conns.changed.notify_waiters();
}

impl Pool {
    /// The idle connections kept to `addr`.
    pub fn idle(&self, addr: &str) -> usize {
        self.conns
            .peers
            .lock()
            .expect("pool lock poisoned")
            .get(addr)
            .map_or(0, |peer| peer.idle.len())
    }
}

impl PeerClient for Pool {
    fn call<'a>(
        &'a self,
        to: Option<NodeId>,
        addr: &'a str,
        request: PeerRequest,
        within: Duration,
    ) -> BoxFuture<'a, Result<PeerReply, String>> {
        Box::pin(async move {
            let report = matches!(request, PeerRequest::Report(_));
            let path = format!(
                "/peer/{}",
                to.map_or_else(|| "any".to_owned(), |id| id.to_string())
            );
            let cpu = report.then(crate::contact::thread_cpu);
            let body = serde_json::to_vec(&request).expect("encodes");
            if let (Some(cpu), Some(to)) = (cpu, to) {
                let encode = crate::contact::thread_cpu().saturating_sub(cpu);
                self.count(to, |c| {
                    c.reports_sent += 1;
                    c.report_bytes += body.len() as u64;
                    c.report_encode += encode;
                });
            }
            let started = Instant::now();
            let reply = self.post(to, addr, &path, body, within).await;
            if let (true, Some(to)) = (report, to) {
                match &reply {
                    Ok(_) => self.count(to, |c| c.answered(started.elapsed())),
                    Err(e) if e.kind() == io::ErrorKind::TimedOut => {
                        self.count(to, |c| c.report_timeouts += 1);
                    }
                    Err(_) => {}
                }
            }
            let reply = reply.map_err(|e| e.to_string())?;
            serde_json::from_slice(&reply).map_err(|e| e.to_string())
        })
    }

    fn link_counts(&self) -> Vec<LinkCounts> {
        let counts = self.counts.lock().expect("counts lock poisoned");
        counts.values().copied().collect()
    }

    fn retain_links(&self, keep: &dyn Fn(NodeId) -> bool) {
        let mut counts = self.counts.lock().expect("counts lock poisoned");
        counts.retain(|&node, _| keep(node));
    }

    fn refusing(&self) -> Vec<String> {
        let refusing = self.refusing.lock().expect("refusing lock poisoned");
        let now = Instant::now();
        refusing
            .iter()
            .filter(|(_, at)| now - **at < REFUSING_FOR)
            .map(|(addr, _)| addr.clone())
            .collect()
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct AppendWire {
    pub vote: StoredVote,
    pub prev: Option<StoredLogId>,
    pub entries: Vec<StoredEntry>,
    pub commit: Option<StoredLogId>,
}

impl From<&AppendRequest> for AppendWire {
    fn from(rpc: &AppendRequest) -> AppendWire {
        AppendWire {
            vote: StoredVote::from(&rpc.vote),
            prev: rpc.prev_log_id.as_ref().map(StoredLogId::from),
            entries: rpc.entries.iter().map(StoredEntry::from).collect(),
            commit: rpc.leader_commit.as_ref().map(StoredLogId::from),
        }
    }
}

impl From<AppendWire> for AppendRequest {
    fn from(wire: AppendWire) -> AppendRequest {
        AppendRequest {
            vote: wire.vote.into(),
            prev_log_id: wire.prev.map(Into::into),
            entries: wire.entries.iter().map(Into::into).collect(),
            leader_commit: wire.commit.map(Into::into),
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) enum AppendReplyWire {
    /// The log matches the leader's up to this id.
    Matched(Option<StoredLogId>),
    Conflict {
        at: StoredLogId,
        hint: Option<Vec<StoredLogId>>,
    },
    HigherVote(StoredVote),
}

impl From<&AppendResult> for AppendReplyWire {
    fn from(reply: &AppendResult) -> AppendReplyWire {
        match reply {
            Ok(id) => AppendReplyWire::Matched(id.as_ref().map(StoredLogId::from)),
            Err(AppendError::Conflict { log_id, hint }) => AppendReplyWire::Conflict {
                at: StoredLogId::from(log_id),
                hint: hint
                    .as_ref()
                    .map(|h| h.log_ids.iter().map(StoredLogId::from).collect()),
            },
            Err(AppendError::HigherVote(vote)) => {
                AppendReplyWire::HigherVote(StoredVote::from(vote))
            }
        }
    }
}

impl From<AppendReplyWire> for AppendResult {
    fn from(wire: AppendReplyWire) -> AppendResult {
        match wire {
            AppendReplyWire::Matched(id) => Ok(id.map(Into::into)),
            AppendReplyWire::Conflict { at, hint } => Err(AppendError::Conflict {
                log_id: at.into(),
                hint: hint.map(|ids| ConflictHint::new(ids.into_iter().map(Into::into).collect())),
            }),
            AppendReplyWire::HigherVote(vote) => Err(AppendError::HigherVote(vote.into())),
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct VoteWire {
    pub vote: StoredVote,
    pub last: Option<StoredLogId>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct VoteReplyWire {
    pub vote: StoredVote,
    pub granted: bool,
    pub last: Option<StoredLogId>,
}

/// One chunk of an encoded snapshot without its data, which follows it raw
/// in the body.
#[derive(Serialize, Deserialize)]
pub(crate) struct SnapshotWire {
    pub vote: StoredVote,
    pub last_log_id: Option<StoredLogId>,
    pub membership: StoredMembershipConfig,
    /// Names the transfer: a chunk continues only the one it is of.
    pub transfer: u64,
    pub offset: u64,
    pub done: bool,
}

/// `u32` length of the header, the header, then the chunk's data.
pub(crate) fn frame(header: &SnapshotWire, data: &[u8]) -> Vec<u8> {
    let header = serde_json::to_vec(header).expect("encodes");
    let mut body = Vec::with_capacity(4 + header.len() + data.len());
    body.extend_from_slice(&(header.len() as u32).to_be_bytes());
    body.extend_from_slice(&header);
    body.extend_from_slice(data);
    body
}

pub(crate) fn unframe(body: &[u8]) -> Option<(SnapshotWire, &[u8])> {
    let (len, rest) = body.split_first_chunk::<4>()?;
    let (header, data) = rest.split_at_checked(u32::from_be_bytes(*len) as usize)?;
    Some((serde_json::from_slice(header).ok()?, data))
}

/// Why an RPC got no answer. openraft sends the next one at once after a
/// `Network` error, so one slow answer does not pause a follower's log,
/// and waits its backoff after `Unreachable`, or after several others in
/// a row.
fn unanswered(e: io::Error) -> RpcError {
    match e.kind() {
        io::ErrorKind::TimedOut => RpcError::Network(NetworkError::new(&e)),
        _ => RpcError::Unreachable(Unreachable::new(&e)),
    }
}

/// openraft's network over [`Pool`].
pub struct Network {
    pub pool: Arc<Pool>,
}

pub struct Link {
    pool: Arc<Pool>,
    to: NodeId,
    addr: String,
}

impl RaftNetworkFactory<TypeConfig> for Network {
    type Network = Link;

    async fn new_client(&mut self, target: NodeId, node: &BasicNode) -> Link {
        Link {
            pool: self.pool.clone(),
            to: target,
            addr: node.addr.clone(),
        }
    }
}

impl Link {
    /// One RPC: unreachable when it got no answer, else openraft's answer,
    /// or its refusal on the other side, which openraft retries like a
    /// lost answer.
    async fn call<T: for<'de> Deserialize<'de>>(
        &self,
        rpc: &str,
        body: Vec<u8>,
        option: &RPCOption,
    ) -> Result<T, RpcError> {
        let path = format!("/raft/{}/{rpc}", self.to);
        let reply = self
            .pool
            .post(Some(self.to), &self.addr, &path, body, option.hard_ttl())
            .await
            .map_err(unanswered)?;
        serde_json::from_slice::<Result<T, String>>(&reply)
            .map_err(|e| RpcError::Network(NetworkError::new(&e)))?
            .map_err(|e| RpcError::Network(NetworkError::new(&io::Error::other(e))))
    }

    /// Sends `snapshot` chunk by chunk; ends early on a chunk answered
    /// with a higher vote.
    async fn send_snapshot(
        &self,
        vote: Vote,
        snapshot: Snapshot,
        option: &RPCOption,
    ) -> Result<SnapshotResponse, RpcError> {
        let transfer =
            crate::bootstrap::random_id().map_err(|e| RpcError::Network(NetworkError::new(&e)))?;
        let size = option.snapshot_chunk_size().unwrap_or(1 << 20).max(1);
        let mut chunks = snapshot.snapshot.chunks(size).peekable();
        let mut offset = 0;
        while let Some(data) = chunks.next() {
            let done = chunks.peek().is_none();
            let header = SnapshotWire {
                vote: StoredVote::from(&vote),
                last_log_id: snapshot.meta.last_log_id.as_ref().map(StoredLogId::from),
                membership: StoredMembershipConfig::of(&snapshot.meta.last_membership),
                transfer,
                offset,
                done,
            };
            let reply: StoredVote = self.call("snapshot", frame(&header, data), option).await?;
            let reply = Vote::from(reply);
            if done || reply != vote {
                return Ok(SnapshotResponse::new(reply));
            }
            offset += data.len() as u64;
        }
        Err(RpcError::Network(NetworkError::new(&io::Error::other(
            "an empty snapshot",
        ))))
    }
}

impl RaftNetworkV2<TypeConfig> for Link {
    type SnapshotData = Vec<u8>;

    async fn append_entries(
        &mut self,
        rpc: AppendRequest,
        option: RPCOption,
    ) -> Result<AppendResult, RpcError> {
        // Up to MAX_APPEND_BYTES of commands: encoded off the async worker.
        let encoded =
            tokio::task::spawn_blocking(move || serde_json::to_vec(&AppendWire::from(&rpc)));
        let body = encoded
            .await
            .map_err(|e| RpcError::Network(NetworkError::new(&e)))?
            .expect("encodes");
        let reply: AppendReplyWire = self.call("append", body, &option).await?;
        Ok(reply.into())
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse, StreamingError> {
        tokio::select! {
            closed = cancel => Err(closed.into()),
            sent = self.send_snapshot(vote, snapshot, &option) => Ok(sent?),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest,
        option: RPCOption,
    ) -> Result<VoteResponse, RpcError> {
        let wire = VoteWire {
            vote: StoredVote::from(&rpc.vote),
            last: rpc.last_log_id.as_ref().map(StoredLogId::from),
        };
        let body = serde_json::to_vec(&wire).expect("encodes");
        let reply: VoteReplyWire = self.call("vote", body, &option).await?;
        Ok(VoteResponse::new(
            Vote::from(reply.vote),
            reply.last.map(Into::into),
            reply.granted,
        ))
    }
}

/// The snapshot a replica is being sent.
#[derive(Default)]
pub(crate) struct Incoming {
    transfer: u64,
    data: Vec<u8>,
}

impl Incoming {
    /// Takes a chunk: the whole snapshot with its last one. A first chunk
    /// starts anew; `Err` for one that does not continue what was taken,
    /// after which the sender starts over.
    pub(crate) fn take(
        &mut self,
        header: &SnapshotWire,
        data: &[u8],
    ) -> Result<Option<Vec<u8>>, String> {
        if header.offset == 0 {
            self.transfer = header.transfer;
            self.data.clear();
        } else if (self.transfer, self.data.len() as u64) != (header.transfer, header.offset) {
            return Err("the chunk does not continue the snapshot being received".to_owned());
        }
        self.data.extend_from_slice(data);
        Ok(header.done.then(|| std::mem::take(&mut self.data)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Only a peer that cannot be reached puts its replication on hold.
    #[test]
    fn a_late_answer_is_no_unreachable_peer() {
        assert!(matches!(unanswered(timed_out()), RpcError::Network(_)));
        let refused = io::Error::from(io::ErrorKind::ConnectionRefused);
        assert!(matches!(unanswered(refused), RpcError::Unreachable(_)));
    }

    /// A chunk continues only the transfer it belongs to, at the length
    /// taken so far; a first chunk starts over.
    #[test]
    fn a_chunk_of_another_snapshot_is_refused() {
        let chunk = |transfer, offset, done| SnapshotWire {
            vote: StoredVote::from(&Vote::new(1, 1)),
            last_log_id: None,
            membership: crate::snapshot::StoredMembershipConfig {
                log_id: None,
                configs: Vec::new(),
                nodes: BTreeMap::new(),
            },
            transfer,
            offset,
            done,
        };
        let mut incoming = Incoming::default();
        assert_eq!(incoming.take(&chunk(1, 0, false), b"ab"), Ok(None));
        assert!(incoming.take(&chunk(2, 2, true), b"xy").is_err());
        assert!(incoming.take(&chunk(1, 1, true), b"xy").is_err());
        assert_eq!(
            incoming.take(&chunk(1, 2, true), b"cd"),
            Ok(Some(b"abcd".to_vec()))
        );
        assert_eq!(incoming.take(&chunk(1, 0, false), b"ab"), Ok(None));
        assert_eq!(
            incoming.take(&chunk(2, 0, true), b"x"),
            Ok(Some(b"x".to_vec()))
        );
    }

    /// An answer one byte beyond the cap is refused, read up to it only;
    /// one at the cap is taken.
    #[tokio::test(flavor = "current_thread")]
    async fn an_answer_beyond_the_cap_is_refused() {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        std::thread::spawn(move || {
            for len in [crate::peer::MAX_RESPONSE, crate::peer::MAX_RESPONSE + 1] {
                let (mut tcp, _) = listener.accept().unwrap();
                let mut buf = [0u8; 4096];
                let _ = tcp.read(&mut buf);
                let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {len}\r\n\r\n");
                let _ = tcp.write_all(head.as_bytes());
                let _ = tcp.write_all(&vec![b'x'; len]);
            }
        });
        for (len, taken) in [
            (crate::peer::MAX_RESPONSE, true),
            (crate::peer::MAX_RESPONSE + 1, false),
        ] {
            let mut sender = connect(&addr, None).await.unwrap();
            let sent = send(
                &mut sender,
                request(Method::POST, "x", "/peer/any", Vec::new()),
                crate::peer::MAX_RESPONSE,
            )
            .await;
            assert_eq!(sent.is_ok(), taken, "an answer of {len} bytes");
        }
    }
}
