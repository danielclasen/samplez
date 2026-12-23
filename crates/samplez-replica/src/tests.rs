use super::*;

/// The value of `samplez_replica_version_mismatch` with reason `reason`
/// among `samples`.
fn reason(samples: &[ReplicaMetric], reason: &str) -> f64 {
    let s = samples
        .iter()
        .find(|s| s.labels == [("reason", reason.to_owned())])
        .expect("a sample per reason");
    assert_eq!(s.name, "samplez_replica_version_mismatch");
    s.value
}

/// Each `version_mismatch` reason is exposed under its own label: the
/// one the replica is in reads 1, the other 0, and outside
/// `version_mismatch` both read 0.
#[test]
fn the_version_mismatch_reason_is_exposed_by_its_label() {
    use state::Mismatch::{AwaitingHandOver, BelowBaselineVersions};
    let below = mismatch_samples(Some(BelowBaselineVersions));
    assert_eq!(reason(&below, "below_baseline_versions"), 1.0);
    assert_eq!(reason(&below, "awaiting_hand_over"), 0.0);
    let awaiting = mismatch_samples(Some(AwaitingHandOver));
    assert_eq!(reason(&awaiting, "below_baseline_versions"), 0.0);
    assert_eq!(reason(&awaiting, "awaiting_hand_over"), 1.0);
    let none = mismatch_samples(None);
    assert_eq!(reason(&none, "below_baseline_versions"), 0.0);
    assert_eq!(reason(&none, "awaiting_hand_over"), 0.0);
}

/// Each reason a start is held is exposed under its own label: the one
/// holding the replica reads 1 and every other 0, and with none every
/// reason reads 0.
#[test]
fn the_start_hold_reason_is_exposed_by_its_label() {
    use contact::StartHold;
    let value = |samples: &[ReplicaMetric], reason: &str| {
        let s = samples
            .iter()
            .find(|s| s.labels == [("reason", reason.to_owned())])
            .expect("a sample per reason");
        assert_eq!(s.name, "samplez_replica_start_held");
        s.value
    };
    let holds = [
        StartHold::ClockUnverified,
        StartHold::HorizonHeld,
        StartHold::Applying {
            applied: 3,
            needed: 7,
        },
        StartHold::Rebuilding,
        StartHold::GenerationPending,
        StartHold::NotProcessing,
    ];
    for hold in holds {
        assert!(StartHold::REASONS.contains(&hold.reason()), "{hold:?}");
        let samples = start_hold_samples(Some(hold));
        assert_eq!(samples.len(), StartHold::REASONS.len());
        for reason in StartHold::REASONS {
            let want = if reason == hold.reason() { 1.0 } else { 0.0 };
            assert_eq!(value(&samples, reason), want, "{hold:?} under {reason}");
        }
    }
    let none = start_hold_samples(None);
    for reason in StartHold::REASONS {
        assert_eq!(value(&none, reason), 0.0, "{reason}");
    }
}

/// The value of `samplez_replica_disagreements_total` of `kind`.
fn disagreements(samples: &[ReplicaMetric], kind: &str) -> f64 {
    let s = samples
        .iter()
        .find(|s| s.labels == [("kind", kind.to_owned())])
        .expect("a sample per kind");
    assert_eq!(s.name, "samplez_replica_disagreements_total");
    s.value
}

/// Each kind of page disagreement the leader counts is exposed under
/// its own label: a cross-key one raises `cross_key` alone, one
/// without a majority among a key's hashes `no_majority` alone.
#[test]
fn disagreements_are_exposed_by_their_kind() {
    let cross = baseline::Counts {
        cross_key_disagreements: 1,
        ..baseline::Counts::default()
    };
    let samples = disagreement_samples(&cross);
    assert_eq!(disagreements(&samples, "cross_key"), 1.0);
    assert_eq!(disagreements(&samples, "no_majority"), 0.0);
    let same = baseline::Counts {
        disagreements: 1,
        ..baseline::Counts::default()
    };
    let samples = disagreement_samples(&same);
    assert_eq!(disagreements(&samples, "cross_key"), 0.0);
    assert_eq!(disagreements(&samples, "no_majority"), 1.0);
}

use crate::raft_types::{
    AppendError, AppendRequest, AppendResult, CommittedLeaderId, Entry, LogId, Membership,
    RpcError, Snapshot, SnapshotMeta, SnapshotResponse, StreamingError, Vote, VoteRequest,
    VoteResponse,
};
use crate::state_machine::tests::Paths;
use openraft::EntryPayload;
use openraft::error::{ReplicationClosed, Unreachable};
use openraft::network::{RPCOption, RaftNetworkV2};
use openraft::storage::RaftLogStorage;
use std::path::PathBuf;

const ID: NodeId = 7;

/// A writer cancelled while it awaits the marker's commit releases
/// the hold, so a later writer appends the marker rather than write
/// every flag unflagged.
#[test]
fn a_cancelled_marker_write_releases_the_hold() {
    let flag = AtomicBool::new(false);
    let mut write = Box::pin(async {
        let _held = Marking::take(&flag).expect("free");
        std::future::pending::<()>().await;
    });
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(write.as_mut().poll(&mut cx).is_pending());
    assert!(Marking::take(&flag).is_none(), "held while it writes");
    drop(write);
    assert!(Marking::take(&flag).is_some(), "released when cancelled");
}

/// A product that drives an engine refuses a command asking for an
/// index beyond the earliest; one that does not keeps it, and an
/// index at or before the earliest, or none, is never refused.
#[test]
fn only_an_engine_product_refuses_a_scheduled_index() {
    assert!(scheduled(true, Some(4848), 4800));
    assert!(!scheduled(true, Some(4800), 4800));
    assert!(!scheduled(true, None, 4800));
    assert!(!scheduled(false, Some(48_000), 4800));
}

/// An entry carries commands asking for one index only: the engine
/// applies a log entry at one index, so a command asking for a later
/// one is not folded into an entry applied earlier.
#[test]
fn commands_asking_for_other_indexes_take_entries_of_their_own() {
    let command = |at_index, bytes: usize| Command {
        generation: None,
        origin: Origin {
            principal: "p".into(),
            session: "s".into(),
            role: samplez_service::Role::Operator,
            connection: "c".into(),
        },
        id: "1".into(),
        at_index,
        body: vec![0; bytes],
    };
    let first = command(None, 10);
    assert!(joins(&first, 1, 10, &command(None, 10)));
    assert!(!joins(&first, 1, 10, &command(Some(4800), 10)));
    assert!(!joins(&command(Some(4800), 10), 1, 10, &command(None, 10)));
    assert!(joins(
        &command(Some(4800), 10),
        1,
        10,
        &command(Some(4800), 10)
    ));
    let size = command(None, 0).size();
    assert!(!joins(&first, 1, MAX_ENTRY_BYTES - size, &command(None, 1)));
    // At most MAX_ENTRY_COMMANDS: the checks before each joins stay
    // bounded.
    assert!(joins(
        &first,
        MAX_ENTRY_COMMANDS - 1,
        10,
        &command(None, 10)
    ));
    assert!(!joins(&first, MAX_ENTRY_COMMANDS, 10, &command(None, 10)));
}

/// A network that reaches no one; a set of one voter sends nothing.
struct Nobody;

fn unreachable() -> RpcError {
    RpcError::Unreachable(Unreachable::new(&std::io::Error::other("nobody")))
}

impl RaftNetworkFactory<TypeConfig> for Nobody {
    type Network = Nobody;
    async fn new_client(&mut self, _: NodeId, _: &BasicNode) -> Nobody {
        Nobody
    }
}

impl RaftNetworkV2<TypeConfig> for Nobody {
    type SnapshotData = Vec<u8>;

    async fn append_entries(
        &mut self,
        _: AppendRequest,
        _: RPCOption,
    ) -> Result<AppendResult, RpcError> {
        Err(unreachable())
    }
    async fn full_snapshot(
        &mut self,
        _: Vote,
        _: Snapshot,
        _: impl Future<Output = ReplicationClosed> + Send + 'static,
        _: RPCOption,
    ) -> Result<SnapshotResponse, StreamingError> {
        Err(unreachable().into())
    }
    async fn vote(&mut self, _: VoteRequest, _: RPCOption) -> Result<VoteResponse, RpcError> {
        Err(unreachable())
    }
}

impl PeerClient for Nobody {
    fn call<'a>(
        &'a self,
        _: Option<NodeId>,
        _: &'a str,
        _: PeerRequest,
        _: Duration,
    ) -> BoxFuture<'a, Result<PeerReply, String>> {
        Box::pin(async { Err("nobody".to_owned()) })
    }
}

fn dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("samplez-replica-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn open(dir: &Path) -> Store<Paths> {
    Store::open(dir, Arc::new(Paths::default), Limits::defaults(48_000)).expect("opens")
}

async fn start(store: Store<Paths>) -> Replica<Paths> {
    let settings = Settings {
        id: ID,
        epoch: 1,
        limits: Limits::defaults(48_000),
        block: 48,
        write_timeout: Duration::from_secs(2),
        addr: "local".to_owned(),
        peers: vec![],
        voters: None,
    };
    Replica::with_store(
        settings,
        raft_config("lone"),
        store,
        Nobody,
        Arc::new(Nobody),
        Arc::new(|| 0),
    )
    .await
    .expect("starts")
}

/// The replica follows the ramps of plain gain entries at its limits'
/// ramp length and block size, so audio whose engine has others is
/// refused with an error naming both.
#[test]
fn audio_with_another_ramp_length_or_block_is_refused() {
    let limits = Limits::defaults(48_000);
    assert!(check_ramp_config(&limits, Some((limits.ramp_samples, limits.block))).is_ok());
    assert!(check_ramp_config(&limits, None).is_ok());
    for engine in [
        (limits.ramp_samples + 1, limits.block),
        (limits.ramp_samples, 96),
    ] {
        let e = check_ramp_config(&limits, Some(engine))
            .unwrap_err()
            .to_string();
        assert!(
            e.contains(&engine.0.to_string()) && e.contains(&engine.1.to_string()),
            "{e}"
        );
        assert!(
            e.contains("ramp_samples") && e.contains("rampSamples"),
            "{e}"
        );
    }
}

/// A vote takes this long to save, longer than openraft's tick of
/// 1.5 heartbeats (75 ms).
const SLOW: Duration = Duration::from_millis(100);

async fn leads(replica: &Replica<Paths>, what: &'static str) {
    let leads = replica
        .raft()
        .wait(Some(Duration::from_secs(5)))
        .state(ServerState::Leader, what)
        .await;
    assert!(leads.is_ok(), "{leads:?}");
}

/// openraft elects the only voter on a tick it does not lead, and
/// counts its own vote only once the vote is saved. Up to 0.9.25 it
/// also elected while that vote was still being saved, so the next
/// term overtook every slow vote and the replica never led.
#[tokio::test(start_paused = true)]
async fn a_set_of_one_voter_whose_vote_takes_longer_than_the_tick_to_save_still_leads() {
    let dir = dir("lone-fresh");
    let replica = start(open(&dir).with_sync_delay(SLOW)).await;
    replica
        .initialize([(ID, "local".to_owned())])
        .await
        .expect("initializes");
    leads(&replica, "a fresh set of one voter leads").await;
    replica.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// As above, for a volume whose only voter is itself and whose last
/// vote never counted: startup does not restore leadership, so the
/// replica has to elect itself.
#[tokio::test(start_paused = true)]
async fn a_reopened_set_of_one_voter_whose_vote_takes_longer_than_the_tick_to_save_still_leads() {
    let dir = dir("lone-reopened");
    let mut store = open(&dir);
    let membership = Membership::new(
        vec![std::collections::BTreeSet::from([ID])],
        BTreeMap::from([(ID, BasicNode::new("local"))]),
    )
    .expect("the voter has a node");
    store
        .append_to_log([Entry {
            log_id: LogId::new(
                CommittedLeaderId {
                    term: 0,
                    node_id: 0,
                },
                0,
            ),
            payload: EntryPayload::Membership(membership),
        }])
        .await
        .expect("appends");
    store.save_vote(&Vote::new(1, ID)).await.expect("votes");
    drop(store);
    let replica = start(open(&dir).with_sync_delay(SLOW)).await;
    leads(&replica, "a reopened set of one voter leads").await;
    replica.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_default_timing_is_valid_and_reaches_openraft() {
    assert_eq!(RaftTiming::default(), RaftTiming::DEFAULT);
    assert!(RaftTiming::DEFAULT.validate().is_ok());
    let config = raft_config("t");
    let ms = |d: Duration| d.as_millis() as u64;
    assert_eq!(
        (
            config.election_timeout_min,
            config.election_timeout_max,
            config.heartbeat_interval
        ),
        (
            ms(RaftTiming::DEFAULT.election_min),
            ms(RaftTiming::DEFAULT.election_max),
            ms(RaftTiming::DEFAULT.heartbeat)
        ),
        "the heartbeat, which openraft also gives an AppendEntries, is the configured one"
    );
    assert!(config.validate().is_ok(), "openraft accepts it");
}

#[test]
fn a_timing_out_of_order_is_refused() {
    let ms = Duration::from_millis;
    let with = |election_min, election_max, heartbeat| {
        raft_config_with(
            "t",
            &RaftTiming {
                election_min: ms(election_min),
                election_max: ms(election_max),
                heartbeat: ms(heartbeat),
            },
        )
    };
    assert!(with(500, 1000, 100).is_ok());
    assert!(with(500, 1000, 0).is_err(), "no heartbeat");
    assert!(with(500, 1000, 500).is_err(), "heartbeat at the minimum");
    assert!(with(500, 1000, 600).is_err(), "heartbeat past the minimum");
    assert!(with(500, 500, 100).is_err(), "no range to draw from");
    assert!(with(500, 400, 100).is_err(), "maximum below minimum");
}

/// An accepted request counts for the leader and term of its committed
/// vote alone, and only within the lease; a candidate's uncommitted
/// vote is no leader's.
#[tokio::test(start_paused = true)]
async fn a_heard_leader_counts_for_its_own_vote_within_the_lease() {
    let lease = Duration::from_secs(2);
    let heard = Heard::default();
    let leader = Vote::new_committed(3, 1);
    assert!(!heard.within(&leader, lease), "nothing taken");
    heard.took(Vote::new(3, 1));
    assert!(!heard.within(&Vote::new(3, 1), lease), "a candidate's vote");
    heard.took(leader);
    assert!(heard.within(&leader, lease));
    assert!(
        !heard.within(&Vote::new_committed(4, 1), lease),
        "a later term"
    );
    assert!(
        !heard.within(&Vote::new_committed(3, 2), lease),
        "another leader"
    );
    tokio::time::advance(lease + Duration::from_millis(1)).await;
    assert!(!heard.within(&leader, lease), "past the lease");
}

/// The leader a replica took is recorded from what its raft answered:
/// an AppendEntries answered Conflict or Success took the sender's vote,
/// one answered `HigherVote` did not, nor an InstallSnapshot answered
/// with another vote.
#[tokio::test]
async fn rpcs_record_only_a_vote_the_raft_accepted() {
    let dir = dir("rpcs");
    let replica = start(open(&dir)).await;
    let rpcs = replica.rpcs();
    let lease = Duration::from_mins(1);
    let heard = |vote: &Vote| replica.shared.heard.within(vote, lease);
    let append = |vote: Vote, prev: Option<LogId>| AppendRequest {
        vote,
        prev_log_id: prev,
        entries: Vec::new(),
        leader_commit: None,
    };
    let five = Vote::new_committed(5, 1);
    let behind = LogId::new(
        CommittedLeaderId {
            term: 5,
            node_id: 1,
        },
        10,
    );
    let reply = rpcs.append_entries(append(five, Some(behind))).await;
    assert!(
        matches!(reply, Ok(Err(AppendError::Conflict { .. }))),
        "{reply:?}"
    );
    assert!(heard(&five), "a conflict took the vote");
    let six = Vote::new_committed(6, 2);
    let reply = rpcs.append_entries(append(six, None)).await;
    assert!(matches!(reply, Ok(Ok(_))), "{reply:?}");
    assert!(heard(&six));
    let four = Vote::new_committed(4, 1);
    let reply = rpcs.append_entries(append(four, None)).await;
    assert!(
        matches!(reply, Ok(Err(AppendError::HigherVote(_)))),
        "{reply:?}"
    );
    assert!(
        !heard(&four) && heard(&six),
        "a refused append records nothing"
    );
    let snapshot = Snapshot {
        meta: SnapshotMeta::default(),
        snapshot: Vec::new(),
    };
    let reply = rpcs
        .install_snapshot(four, snapshot)
        .await
        .expect("answers");
    assert_eq!(reply.vote, six);
    assert!(
        !heard(&four) && heard(&six),
        "a refused snapshot records nothing"
    );
    replica.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// What the replica's API errors say, word for word: products pass the
/// messages on to their operators.
mod error_messages {
    use super::*;

    #[test]
    fn invalid_raft_timing_names_the_values() {
        let ms = Duration::from_millis;
        let timing = |heartbeat, election_min, election_max| RaftTiming {
            election_min,
            election_max,
            heartbeat,
        };
        let refused = |t: RaftTiming| raft_config_with("x", &t).unwrap_err().to_string();
        assert_eq!(
            refused(timing(ms(0), ms(100), ms(200))),
            "raft heartbeat must not be zero"
        );
        assert_eq!(
            refused(timing(ms(150), ms(100), ms(200))),
            "raft heartbeat (150ms) must be below the election timeout minimum (100ms)"
        );
        assert_eq!(
            refused(timing(ms(50), ms(200), ms(200))),
            "raft election timeout minimum (200ms) must be below its maximum (200ms)"
        );
    }

    #[test]
    fn an_even_voter_count_names_it() {
        use crate::membership::Voters;
        let refused = |r, w| Voters::new(r, w).map(|_| ()).unwrap_err().to_string();
        assert_eq!(
            refused(2, false),
            "2 replicas without the witness are 2 voters; the count must be odd"
        );
        assert_eq!(
            refused(3, true),
            "3 replicas with the witness are 4 voters; the count must be odd"
        );
        assert_eq!(
            refused(0, true),
            "0 replicas with the witness are 1 voters; the count must be odd"
        );
    }

    #[test]
    fn fixed_refusals_say_what_they_are() {
        assert_eq!(
            Error::ProductOwnsInputs.to_string(),
            "the product owns the inputs' flows"
        );
    }

    /// An error that wraps another prints it once down its chain: as its
    /// own message, not again as its source.
    #[test]
    fn a_wrapped_error_prints_once_down_the_chain() {
        use std::error::Error as _;
        for e in [
            Error::Io(std::io::Error::other("disk gone")),
            Error::raft(std::io::Error::other("raft gone")),
        ] {
            let mut chain = vec![e.to_string()];
            let mut source = e.source();
            while let Some(s) = source {
                chain.push(s.to_string());
                source = s.source();
            }
            assert_eq!(chain.len(), 1, "{chain:?}");
        }
    }

    #[test]
    fn another_ramp_or_block_names_both() {
        let limits = Limits::defaults(48_000);
        let e = check_ramp_config(&limits, Some((7, 96)))
            .unwrap_err()
            .to_string();
        assert_eq!(
            e,
            format!(
                "the replica's ramp_samples {} and block {} are not the engine's \
                 rampSamples 7 and blockSize 96: they must be equal",
                limits.ramp_samples, limits.block
            )
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn contact_started_twice_is_refused() {
        let dir = dir("contact-twice");
        let replica = start(open(&dir)).await;
        let timing = contact::Timing::defaults(48);
        let clocks = || Arc::new(contact::SystemClocks);
        replica.contact(timing, clocks(), None).expect("starts");
        let again = replica.contact(timing, clocks(), None).unwrap_err();
        assert_eq!(again.to_string(), "contact runs already");
        replica.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_store_that_cannot_open_passes_its_error_on() {
        let file = dir("not-a-dir");
        std::fs::write(&file, b"").unwrap();
        let settings = Settings {
            id: ID,
            epoch: 1,
            limits: Limits::defaults(48_000),
            block: 48,
            write_timeout: Duration::from_secs(2),
            addr: "local".to_owned(),
            peers: vec![],
            voters: None,
        };
        let opened = Store::open(&file, Arc::new(Paths::default), settings.limits)
            .map(|_| ())
            .unwrap_err()
            .to_string();
        let started = Replica::start(
            settings,
            raft_config("lone"),
            &file,
            Arc::new(Paths::default),
            Nobody,
            Arc::new(Nobody),
            Arc::new(|| 0),
        )
        .await
        .map(|_| ())
        .unwrap_err()
        .to_string();
        assert_eq!(started, opened);
        assert!(!started.is_empty());
        let _ = std::fs::remove_file(&file);
    }
}

/// Three voters' volume whose saved vote is node 1's as leader of term 3,
/// which this replica followed.
async fn followed(dir: &Path) -> Store<Paths> {
    let mut store = open(dir);
    let voters = [ID, 1, 2];
    let membership = Membership::new(
        vec![voters.into()],
        BTreeMap::from(voters.map(|id| (id, BasicNode::new(id.to_string())))),
    )
    .expect("every voter has a node");
    store
        .append_to_log([Entry {
            log_id: LogId::new(
                CommittedLeaderId {
                    term: 0,
                    node_id: 1,
                },
                0,
            ),
            payload: EntryPayload::Membership(membership),
        }])
        .await
        .expect("appends");
    store
        .save_vote(&Vote::new_committed(3, 1))
        .await
        .expect("votes");
    store
}

/// A follower that restarts refuses a candidate for the leader lease,
/// `election_max` from its start, and no longer. A follower campaigns
/// only after a longer silence, so a restart before the leader is lost
/// does not delay the next one.
#[tokio::test(start_paused = true)]
async fn a_restarted_follower_votes_again_after_the_leader_lease() {
    let timing = RaftTiming::DEFAULT;
    let dir = dir("restarted-follower");
    let replica = start(followed(&dir).await).await;
    let started = Instant::now();
    let rpcs = replica.rpcs();
    let candidate = || {
        VoteRequest::new(
            Vote::new(4, 2),
            Some(LogId::new(
                CommittedLeaderId {
                    term: 0,
                    node_id: 1,
                },
                0,
            )),
        )
    };
    let reply = rpcs.vote(candidate()).await.expect("answers");
    assert!(!reply.vote_granted, "within the lease: {reply:?}");
    tokio::time::sleep_until(started + timing.election_max + Duration::from_millis(1)).await;
    let reply = rpcs.vote(candidate()).await.expect("answers");
    assert!(reply.vote_granted, "past the lease: {reply:?}");
    replica.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Another voter that votes for anyone and takes every entry, until cut
/// off.
#[derive(Clone, Default)]
struct Yes {
    cut: Arc<AtomicBool>,
}

impl Yes {
    fn answers<T>(&self, reply: T) -> Result<T, RpcError> {
        if self.cut.load(Ordering::SeqCst) {
            return Err(unreachable());
        }
        Ok(reply)
    }
}

impl RaftNetworkFactory<TypeConfig> for Yes {
    type Network = Yes;
    async fn new_client(&mut self, _: NodeId, _: &BasicNode) -> Yes {
        self.clone()
    }
}

impl RaftNetworkV2<TypeConfig> for Yes {
    type SnapshotData = Vec<u8>;

    async fn append_entries(
        &mut self,
        rpc: AppendRequest,
        _: RPCOption,
    ) -> Result<AppendResult, RpcError> {
        self.answers(Ok(rpc.entries.last().map(|e| e.log_id).or(rpc.prev_log_id)))
    }
    async fn full_snapshot(
        &mut self,
        vote: Vote,
        _: Snapshot,
        _: impl Future<Output = ReplicationClosed> + Send + 'static,
        _: RPCOption,
    ) -> Result<SnapshotResponse, StreamingError> {
        Ok(self.answers(SnapshotResponse::new(vote))?)
    }
    async fn vote(&mut self, rpc: VoteRequest, _: RPCOption) -> Result<VoteResponse, RpcError> {
        self.answers(VoteResponse::new(rpc.vote, rpc.last_log_id, true))
    }
}

/// openraft refuses the writes of a leader whose lease lapsed while its
/// metrics call it the leader still. Its commands then try again at a
/// pace until their deadline.
#[tokio::test(start_paused = true)]
async fn a_leader_past_its_lease_does_not_spin_on_a_command() {
    let dir = dir("lapsed-lease");
    let write_timeout = Duration::from_secs(2);
    let settings = Settings {
        id: ID,
        epoch: 1,
        limits: Limits::defaults(48_000),
        block: 48,
        write_timeout,
        addr: "local".to_owned(),
        peers: vec![],
        voters: None,
    };
    let network = Yes::default();
    let stamps = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = stamps.clone();
    let config = raft_config("lapsed");
    let replica = Replica::with_store(
        settings,
        config,
        open(&dir),
        network.clone(),
        Arc::new(Nobody),
        Arc::new(move || {
            counted.fetch_add(1, Ordering::SeqCst);
            0
        }),
    )
    .await
    .expect("starts");
    replica
        .initialize([(ID, "local".to_owned()), (1, "other".to_owned())])
        .await
        .expect("initializes");
    leads(&replica, "leads with the other's vote").await;
    replica.shared.counted.store(true, Ordering::SeqCst);
    network.cut.store(true, Ordering::SeqCst);
    tokio::time::sleep(2 * RaftTiming::DEFAULT.election_max).await;
    let state = replica.raft().metrics().borrow_watched().state;
    assert_eq!(state, ServerState::Leader, "it learned of no other");
    stamps.store(0, Ordering::SeqCst);
    let owner = samplez_service::Owner {
        principal: "p".into(),
        session: "s".into(),
        role: samplez_service::Role::Operator,
        connection: "c".into(),
    };
    let mut submit = Box::pin(replica.submit(&owner, "1", axum::body::Bytes::from("gain=1@1")));
    // Moved by hand: a loop that never waits would stop the paused clock.
    let deadline = Instant::now() + 2 * write_timeout;
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    loop {
        if let std::task::Poll::Ready(result) = submit.as_mut().poll(&mut cx) {
            assert!(
                matches!(&result, Err(e) if e.reason == Reason::Unavailable),
                "no quorum: {result:?}"
            );
            break;
        }
        assert!(Instant::now() < deadline, "answered by its deadline");
        tokio::time::advance(Duration::from_millis(1)).await;
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
    }
    // A try reads the estimate twice, for the stamp and for the age of
    // its commands, and the expiry of leases reads it every 100 ms.
    let reads = stamps.load(Ordering::SeqCst) as u128;
    let pause = RaftTiming::DEFAULT.heartbeat / 10;
    let tries = write_timeout.as_millis() / pause.as_millis();
    assert!(reads > 2, "it tried again: {reads}");
    assert!(reads <= 3 * tries, "{reads} reads for {tries} tries");
    drop(submit);
    replica.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Requests as the last release on openraft 0.9 sends them, raft version
/// 1, reach nothing: each gets 404 and the volume stays as it is. On this
/// version's paths the same vote request is taken.
#[tokio::test]
async fn requests_of_raft_version_1_are_refused() {
    let dir = dir("version-1");
    let mut store = open(&dir);
    store.save_vote(&Vote::new(1, 1)).await.expect("votes");
    let replica = Arc::new(start(store).await);
    let tcp = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("binds");
    let addr = tcp.local_addr().expect("bound").to_string();
    let router = peer::router(replica.clone());
    let server = tokio::spawn(async move { axum::serve(tcp, router).await });
    let post = async |path: &str, body: &[u8]| {
        let mut sender = net::connect(&addr, None).await.expect("connects");
        let request = net::request(hyper::Method::POST, "x", path, body.to_vec());
        let (status, body) = net::send(&mut sender, request, 1 << 20)
            .await
            .expect("answers");
        (status.as_u16(), body)
    };
    let vote =
        br#"{"vote":{"term":9,"node":2,"committed":false},"last":{"term":8,"node":1,"index":50}}"#;
    let append = br#"{"vote":{"term":9,"node":2,"committed":true},"prev":null,"entries":[{"log_id":{"term":0,"node":0,"index":0},"payload":{"Membership":{"log_id":null,"configs":[[1,2,7]],"nodes":{"1":"a","2":"b","7":"c"}}}}],"commit":{"term":0,"node":0,"index":0}}"#;
    let header = br#"{"vote":{"term":9,"node":2,"committed":true},"last_log_id":{"term":8,"node":1,"index":50},"membership":{"log_id":null,"configs":[[1,2,7]],"nodes":{"1":"a","2":"b","7":"c"}},"id":"8-1-50-1","offset":0,"done":false}"#;
    let mut snapshot = (header.len() as u32).to_be_bytes().to_vec();
    snapshot.extend_from_slice(header);
    snapshot.extend_from_slice(b"{}");
    let before = std::fs::read(dir.join("log")).expect("the log");
    for (path, body) in [
        ("/raft/7/vote", &vote[..]),
        ("/raft/7/append", append),
        ("/raft/7/snapshot", &snapshot),
        ("/peer/any", br#""Member""#),
        ("/peer/7", br#""ReadIndex""#),
        ("/peer/7", br#""Core""#),
        ("/peer/7", br#"{"Join":{"id":9,"addr":"x","cluster":1}}"#),
        ("/peer/7", br#"{"Forward":{"commands":[]}}"#),
    ] {
        assert_eq!(post(path, body).await.0, 404, "{path}");
    }
    assert_eq!(std::fs::read(dir.join("log")).expect("the log"), before);
    assert_eq!(replica.raft().metrics().borrow_watched().current_term, 1);
    // 404 means another version only.
    let own = |path: &str| format!("/v{}{path}", net::RAFT_VERSION);
    assert_eq!(
        post(&own("/raft/8/vote"), vote).await.0,
        421,
        "another node"
    );
    assert_eq!(post(&own("/raft/7/other"), vote).await.0, 400);
    let (status, reply) = post(&own("/raft/7/vote"), vote).await;
    assert_eq!(status, 200);
    assert!(
        String::from_utf8_lossy(&reply).contains(r#""granted":true"#),
        "{reply:?}"
    );
    server.abort();
    replica.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Two peers: `empty` answers that it is a member of no set, `other` does
/// not, and counts as one of another raft version while `refuses`.
struct OneRefuses {
    refuses: AtomicBool,
}

impl PeerClient for OneRefuses {
    fn call<'a>(
        &'a self,
        _: Option<NodeId>,
        addr: &'a str,
        _: PeerRequest,
        _: Duration,
    ) -> BoxFuture<'a, Result<PeerReply, String>> {
        Box::pin(async move {
            match addr {
                "empty" => Ok(Ok(PeerResponse::Member(false))),
                _ => Err("no answer".to_owned()),
            }
        })
    }

    fn refusing(&self) -> Vec<String> {
        let refuses = self.refuses.load(Ordering::SeqCst);
        refuses.then(|| "other".to_owned()).into_iter().collect()
    }
}

/// An empty volume starts no new set while a peer runs another raft
/// version, though a majority is empty too: that peer may hold the set
/// and cannot say so. One merely down does not hold it back.
#[tokio::test]
async fn an_empty_volume_starts_no_set_beside_another_raft_version() {
    let dir = dir("beside-version-1");
    let peers = Arc::new(OneRefuses {
        refuses: AtomicBool::new(true),
    });
    let settings = Settings {
        id: ID,
        epoch: 0,
        limits: Limits::defaults(48_000),
        block: 48,
        write_timeout: Duration::from_secs(2),
        addr: "local".to_owned(),
        peers: ["local", "empty", "other"].map(str::to_owned).into(),
        voters: None,
    };
    let replica = Replica::with_store(
        settings,
        raft_config("beside"),
        open(&dir),
        Nobody,
        peers.clone(),
        Arc::new(|| 0),
    )
    .await
    .expect("starts");
    assert!(!replica.shared.alone().await);
    let status = replica.status().expect("a status");
    assert!(
        status.contains("another raft version runs at other"),
        "{status}"
    );
    peers.refuses.store(false, Ordering::SeqCst);
    assert!(replica.shared.alone().await);
    assert_eq!(replica.status(), None);
    replica.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A chunk from a leader deposed since does not displace the snapshot its
/// successor is sending: it is answered with the newer vote.
#[tokio::test]
async fn a_deposed_leaders_chunk_leaves_its_successors_snapshot_alone() {
    let dir = dir("stale-chunk");
    let mut store = open(&dir);
    store.save_vote(&Vote::new(3, 2)).await.expect("votes");
    let replica = Arc::new(start(store).await);
    // openraft publishes the vote it loaded once its core runs.
    replica.raft().is_initialized().await.expect("runs");
    let tcp = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("binds");
    let addr = tcp.local_addr().expect("bound").to_string();
    let router = peer::router(replica.clone());
    let server = tokio::spawn(async move { axum::serve(tcp, router).await });
    let chunk = async |term, node, transfer, offset| {
        let header = net::SnapshotWire {
            vote: (&Vote::new_committed(term, node)).into(),
            last_log_id: None,
            membership: crate::snapshot::StoredMembershipConfig {
                log_id: None,
                configs: Vec::new(),
                nodes: std::collections::BTreeMap::new(),
            },
            transfer,
            offset,
            done: false,
        };
        let path = format!("/v{}/raft/7/snapshot", net::RAFT_VERSION);
        let body = net::frame(&header, b"ab");
        let mut sender = net::connect(&addr, None).await.expect("connects");
        let request = net::request(hyper::Method::POST, "x", &path, body);
        let (status, reply) = net::send(&mut sender, request, 1 << 20)
            .await
            .expect("answers");
        assert_eq!(status.as_u16(), 200);
        String::from_utf8_lossy(&reply).into_owned()
    };
    let taken = chunk(3, 2, 1, 0).await;
    assert!(taken.contains(r#""Ok""#), "{taken}");
    let stale = chunk(2, 1, 2, 0).await;
    assert!(stale.contains(r#""term":3"#), "{stale}");
    let next = chunk(3, 2, 1, 2).await;
    assert!(next.contains(r#""Ok""#), "displaced: {next}");
    server.abort();
    replica.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
