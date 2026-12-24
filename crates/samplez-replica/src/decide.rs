//! The leader's decisions on unresolved entries (plan 2.11, Unresolved
//! entries). Audio replicas report the entries they hold unresolved; the
//! leader decides each one once the baseline committed the block holding
//! its `at_index`, or once every live audio replica withheld that block:
//! it stands when the baseline applied it there, and nothing is appended;
//! else a `Restamp` gives it a fresh `at_index`, or a `Void` resolves it
//! when it is an engine body a later committed entry supersedes, or once
//! three restamps of an engine body were late. It waits until the
//! baseline reported how late it applied the entry, so that the next
//! restamp is stamped with a lead that covers it. A product entry is
//! restamped until it is in time, which re-asserts the state at its own
//! place, so no later entry is undone. An id the
//! leader's log does not hold is voided once the leader committed an
//! entry of its own term, or draws a purge-point verdict at or below the
//! leader's purge point. Replicas that hold an entry unresolved where it
//! stands contradict the log's decision: page verdict rule (1) diverges
//! them.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use samplez::blocks::{Kind, Standing};
use tokio::time::Instant;

use crate::baseline::Voter;
use crate::contact::{Timing, UNLISTED_BIT};
use crate::entry::{Baseline, Body, NodeId, Request};
use crate::report::{Own, status_of};
use crate::snapshot::StoredLogId;

/// Restamps of an engine body at most; a fourth late one voids it, and
/// the leader decides its input anew. A product entry is restamped until
/// it is in time: the state holds what it set, so voided late it would
/// never reach an engine.
pub const RESTAMPS_MAX: u32 = 3;

/// How long a decision appended is not appended again while the log does
/// not show it.
const INFLIGHT: Duration = Duration::from_secs(1);

/// How long an entry waits at most for the baseline to report how late it
/// applied it ([`LeaderLog::answered`]) before it is restamped all the
/// same: half of [`PASSED`](crate::state_machine::PASSED), before the
/// state forgets the entry.
const ANSWER_MAX: Duration = Duration::from_secs(5);

/// How long after a product entry was restamped past [`RESTAMPS_MAX`], and
/// the baseline applied it, the leader refuses commands
/// ([`crate::contact::Contact::behind`]).
const BEHIND: Duration = Duration::from_secs(3);

/// Decisions kept in flight at most; the oldest goes first.
const INFLIGHT_MAX: usize = 1024;

/// The leader's log as the decisions read it.
pub(crate) struct LeaderLog<'a> {
    pub log_id_at: &'a dyn Fn(u64) -> Option<StoredLogId>,
    /// The highest index the leader knows committed.
    pub committed: u64,
    /// The index of the leader's last purged log id, 0 for none.
    pub purged: u64,
    /// The leader committed an entry of its own term.
    pub own_term_committed: bool,
    /// The restamps behind the entry at an index.
    pub restamps: &'a dyn Fn(u64) -> u32,
    /// Whether a later committed entry sets every engine target the entry
    /// at an index, through the restamps behind it, sets: a restamp would
    /// undo it.
    pub superseded: &'a dyn Fn(u64) -> bool,
    /// Whether the entry at an index, through the restamps behind it, is
    /// an engine body, not one that changed the product.
    pub engine_body: &'a dyn Fn(u64) -> bool,
    /// Whether nothing more is to be learned of how late a replica applied
    /// the entry at an index: a restamp before would be ordered with a lead
    /// that failed already, and wait there behind the entry. True early
    /// where the replica knew the commit and has not applied it, which
    /// costs a restamp.
    pub answered: &'a dyn Fn(NodeId, u64) -> bool,
    /// Whether the entry at an index, late at an `at_index`, was first
    /// ordered longer before that than any lead covers, or was restamped
    /// more than [`RESTAMPS_MAX`] times.
    pub outlasted: &'a dyn Fn(u64, u64) -> bool,
    /// A decision on (index, term) is in the log, committed or not.
    pub decided: &'a dyn Fn(u64, u64) -> bool,
}

/// What the leader decided this period.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Decided {
    pub append: Vec<Body>,
    /// Replicas that hold unresolved an entry that stands.
    pub contradicting: BTreeSet<NodeId>,
}

/// Counted while this voter led.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    pub restamps: u64,
    pub voids: u64,
    /// Entries late again after three restamps.
    pub command_late: u64,
    pub purge_points: u64,
    /// Unresolved entries found standing.
    pub stood: u64,
}

#[derive(Debug, Default)]
pub(crate) struct Decider {
    inflight: BTreeMap<(u64, u64, u64), Instant>,
    /// What the reports showed of an entry's block while its commit was
    /// not yet known here: the statuses a report carries span only the
    /// latest blocks, so a commit learned later would find none.
    seen: BTreeMap<(u64, u64, u64), Seen>,
    /// Since when an entry waits for an answer ([`ANSWER_MAX`]): anew
    /// under another leader, and once no live replica lists it for a
    /// period.
    waits: BTreeMap<(u64, u64, u64), Instant>,
    /// The product entry last restamped past [`RESTAMPS_MAX`], longer after
    /// its first order than a lead covers, and when, or when the baseline
    /// was last seen not to have applied it.
    behind: Option<(Instant, u64)>,
    /// The baseline named last, until it applies.
    renamed: Option<(NodeId, Instant)>,
    pub counts: Counts,
}

type Key = (u64, u64, u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Seen {
    /// The baseline committed the block with the entry applied.
    Stands,
    /// The baseline committed it without the entry, or nobody did.
    Decide,
}

fn key(id: StoredLogId) -> Key {
    (id.index, id.term, id.node)
}

fn lists(own: &Own, id: StoredLogId) -> bool {
    own.unresolved.iter().any(|l| l.id == id)
}

/// Whether `own` committed block `k`: by its status, or committing since
/// before it on every output that commits.
fn committed(own: &Own, k: u64, block: u64) -> bool {
    let by_status = own
        .statuses
        .iter()
        .any(|runs| status_of(runs, k).is_some_and(|s| s.kind == Kind::Committed));
    let by_standing = own.processed.is_some_and(|p| p >= k)
        && own
            .standing
            .iter()
            .any(|s| matches!(s, Standing::Committing { from } if *from <= k * block));
    by_status || by_standing
}

/// Whether `own` reported block `k` withheld on every output it reports
/// it on, and on at least one.
fn withheld(own: &Own, k: u64) -> bool {
    let mut seen = false;
    for runs in &own.statuses {
        if let Some(s) = status_of(runs, k) {
            if s.kind != Kind::Withheld {
                return false;
            }
            seen = true;
        }
    }
    seen
}

impl Decider {
    /// Leadership is lost: a new term decides again from the reports.
    pub fn step_down(&mut self) {
        self.inflight.clear();
        self.seen.clear();
        self.waits.clear();
        self.renamed = None;
        self.behind = None;
    }

    /// A product entry was restamped past [`RESTAMPS_MAX`] lately.
    pub fn behind(&self, now: Instant) -> bool {
        self.behind
            .is_some_and(|(at, _)| now.duration_since(at) < BEHIND)
    }

    /// The decisions on the entries the live audio replicas report
    /// unresolved, and on those a newly named baseline holds unresolved:
    /// `renamed` is the `Baseline` the leader appends this period.
    pub fn decide(
        &mut self,
        audio: &[Voter],
        baseline: Option<&Baseline>,
        renamed: Option<&Baseline>,
        log: &LeaderLog,
        timing: &Timing,
        now: Instant,
    ) -> Decided {
        self.inflight
            .retain(|_, at| now.duration_since(*at) < INFLIGHT);
        let live: Vec<&Voter> = audio.iter().filter(|a| !a.silent).collect();
        let mut reported: BTreeMap<Key, (StoredLogId, u64, BTreeSet<NodeId>)> = BTreeMap::new();
        for a in &live {
            for l in a.own.map(|o| &o.unresolved[..]).unwrap_or(&[]) {
                reported
                    .entry(key(l.id))
                    .or_insert((l.id, l.at_index, BTreeSet::new()))
                    .2
                    .insert(a.id);
            }
        }
        self.waits.retain(|k, _| reported.contains_key(k));
        self.renamed.take_if(|(id, at)| {
            now.duration_since(*at) >= INFLIGHT || baseline.is_some_and(|b| b.replica == *id)
        });
        let mut out = Decided::default();
        let base = baseline.and_then(|b| live.iter().find(|a| a.id == b.replica));
        if self.behind(now)
            && let (Some((at, index)), Some(b)) = (&mut self.behind, base)
            && !(log.answered)(b.id, *index)
        {
            *at = now;
        }
        if let Some(b) = renamed {
            self.renamed = Some((b.replica, now));
        }
        let next = (self.renamed).and_then(|(id, _)| live.iter().find(|a| a.id == id));
        for (k, (id, at, by)) in reported {
            if id.index & UNLISTED_BIT != 0
                || self.inflight.contains_key(&k)
                || (log.decided)(id.index, id.term)
            {
                continue;
            }
            if (log.log_id_at)(id.index) != Some(id) {
                // An id the leader's log lacks.
                if id.index <= log.purged {
                    for replica in by {
                        self.counts.purge_points += 1;
                        out.append.push(Body::PurgePoint {
                            replica,
                            index: id.index,
                        });
                    }
                } else if log.own_term_committed {
                    self.counts.voids += 1;
                    out.append.push(Body::Void {
                        revision: id.index,
                        term: id.term,
                        // The leader stamps it on append.
                        at_index: Some(0),
                        generation: None,
                    });
                } else {
                    continue;
                }
                self.hold(k, now);
                continue;
            }
            let kb = at / timing.block;
            // A newly named baseline holding it unresolved: re-decided
            // with the rename, and not standing on the old one until that
            // applies.
            let on_next = next.is_some_and(|n| n.own.is_some_and(|o| lists(o, id)));
            let now_seen = match base.and_then(|b| b.own) {
                _ if on_next => Some(Seen::Decide),
                Some(own) if committed(own, kb, timing.block) => Some(if lists(own, id) {
                    Seen::Decide
                } else {
                    Seen::Stands
                }),
                // Nobody committed the block: every live audio replica
                // withheld it or is silent about it.
                _ if !live.is_empty()
                    && live.iter().all(|a| a.own.is_some_and(|o| withheld(o, kb))) =>
                {
                    Some(Seen::Decide)
                }
                _ => None,
            };
            if let Some(seen) = now_seen {
                self.seen.insert(k, seen);
                while self.seen.len() > INFLIGHT_MAX {
                    self.seen.pop_first();
                }
            }
            if id.index > log.committed {
                continue;
            }
            match self.seen.get(&k) {
                None => continue,
                Some(Seen::Stands) => {
                    // It stands: applied where the baseline committed.
                    self.counts.stood += 1;
                    out.contradicting.extend(by);
                    continue;
                }
                Some(Seen::Decide) => {}
            }
            let superseded = (log.superseded)(id.index);
            // The baseline listing it no longer, as one named since: then
            // those that do.
            let answered = match base.filter(|b| by.contains(&b.id)) {
                Some(b) => (log.answered)(b.id, id.index),
                None => by.iter().all(|&r| (log.answered)(r, id.index)),
            };
            if !superseded && !answered {
                let since = *self.waits.entry(k).or_insert(now);
                if now.duration_since(since) < ANSWER_MAX {
                    continue;
                }
            }
            self.seen.remove(&k);
            let late = (log.restamps)(id.index);
            let late_again = late >= RESTAMPS_MAX;
            let last = late_again && (log.engine_body)(id.index);
            if late_again && !last && (log.outlasted)(id.index, at) {
                self.behind = Some((now, id.index));
            }
            self.counts.command_late += u64::from(late == RESTAMPS_MAX);
            if last || superseded {
                self.counts.voids += 1;
                out.append.push(Body::Void {
                    revision: id.index,
                    term: id.term,
                    // The leader stamps it on append.
                    at_index: Some(0),
                    generation: None,
                });
            } else {
                self.counts.restamps += 1;
                // The leader stamps the fresh at_index on append.
                out.append.push(Body::Restamp {
                    revision: id.index,
                    term: id.term,
                    at_index: 0,
                    paths: Vec::new(),
                    generation: None,
                });
            }
            self.hold(k, now);
        }
        out
    }

    fn hold(&mut self, k: Key, now: Instant) {
        self.inflight.insert(k, now);
        while self.inflight.len() > INFLIGHT_MAX {
            self.inflight.pop_first();
        }
    }
}

/// Whether `later`, an entry after `earlier`, sets every engine target
/// `earlier` sets: then restamping `earlier` would undo it.
pub fn supersedes(earlier: &Request, later: &Request) -> bool {
    fn target(body: &Body) -> Option<(u8, u64)> {
        match body {
            Body::InputDown { slot, .. } | Body::InputUp { slot, .. } => {
                Some((0, u64::from(*slot)))
            }
            Body::MasterEnable { .. } => Some((1, 0)),
            _ => None,
        }
    }
    target(&earlier.body).is_some_and(|t| target(&later.body) == Some(t))
}

#[cfg(test)]
mod tests {
    use samplez::blocks::{BlockStatus, Cause, HEALTHY, Range};

    use super::*;
    use crate::report::{Listed, runs};

    const B: u64 = 48;
    const AT: u64 = 1_000 * B;
    const KA: u64 = AT / B;

    fn id(index: u64, term: u64) -> StoredLogId {
        StoredLogId {
            term,
            node: 1,
            index,
        }
    }

    fn status(kind: Kind) -> BlockStatus {
        BlockStatus {
            k: KA,
            kind,
            range: Range::Whole,
            through: false,
            rank: 0,
            cause: Cause::None,
            on_silence_of: 0,
            digest: Some(HEALTHY),
        }
    }

    /// A replica that reported block `KA` as `kind`, holding `unresolved`.
    fn own(kind: Kind, unresolved: &[StoredLogId]) -> Own {
        Own {
            processed: Some(KA + 2),
            statuses: vec![runs([Some(status(kind))])],
            standing: vec![Standing::Withdrawn { since: 0 }],
            unresolved: unresolved
                .iter()
                .map(|&id| Listed {
                    id,
                    at_index: AT,
                    baseline: false,
                })
                .collect(),
            ..Own::default()
        }
    }

    fn baseline(replica: NodeId) -> Baseline {
        Baseline {
            replica,
            order: Vec::new(),
            at_index: 0,
            key: None,
            versions: None,
        }
    }

    struct Log {
        held: Vec<StoredLogId>,
        committed: u64,
        purged: u64,
        own_term: bool,
        restamps: u32,
        superseded: bool,
        engine_body: bool,
        decided: bool,
        /// The replica that has not answered.
        unanswered: Option<NodeId>,
        outlasted: bool,
    }

    impl Default for Log {
        fn default() -> Log {
            Log {
                held: vec![id(7, 2)],
                committed: 9,
                purged: 0,
                own_term: true,
                restamps: 0,
                superseded: false,
                engine_body: true,
                decided: false,
                unanswered: None,
                outlasted: true,
            }
        }
    }

    fn decide(
        d: &mut Decider,
        owns: &[(NodeId, bool, Own)],
        base: Option<NodeId>,
        log: &Log,
    ) -> Decided {
        let audio: Vec<Voter> = owns
            .iter()
            .map(|(id, silent, own)| Voter {
                id: *id,
                silent: *silent,
                own: Some(own),
            })
            .collect();
        let held = |i: u64| log.held.iter().copied().find(|h| h.index == i);
        let restamps = |_| log.restamps;
        let superseded = |_| log.superseded;
        let decided = |_, _| log.decided;
        let engine_body = |_| log.engine_body;
        let view = LeaderLog {
            log_id_at: &held,
            committed: log.committed,
            purged: log.purged,
            own_term_committed: log.own_term,
            restamps: &restamps,
            superseded: &superseded,
            engine_body: &engine_body,
            answered: &|r, _| log.unanswered != Some(r),
            outlasted: &|_, _| log.outlasted,
            decided: &decided,
        };
        let b = base.map(baseline);
        d.decide(
            &audio,
            b.as_ref(),
            None,
            &view,
            &Timing::defaults(B),
            Instant::now(),
        )
    }

    fn restamp(index: u64, term: u64) -> Body {
        Body::Restamp {
            revision: index,
            term,
            at_index: 0,
            paths: Vec::new(),
            generation: None,
        }
    }

    /// An entry appended after its apply deadline is unresolved wherever
    /// it arrives, so on the baseline too: once the baseline commits the
    /// block holding its `at_index` the leader restamps it, once.
    #[tokio::test(start_paused = true)]
    async fn an_entry_late_on_the_baseline_is_restamped_once_the_baseline_commits_its_block() {
        let e = id(7, 2);
        let mut owns = vec![
            (1, false, own(Kind::Held, &[e])),
            (2, false, own(Kind::Committed, &[e])),
        ];
        let mut d = Decider::default();
        assert_eq!(
            decide(&mut d, &owns, Some(1), &Log::default()).append,
            [],
            "the baseline has not committed the block"
        );
        owns[0].2 = own(Kind::Committed, &[e]);
        let out = decide(&mut d, &owns, Some(1), &Log::default());
        assert_eq!(out.append, [restamp(7, 2)]);
        assert_eq!(decide(&mut d, &owns, Some(1), &Log::default()).append, []);
        tokio::time::advance(INFLIGHT).await;
        assert_eq!(
            decide(&mut d, &owns, Some(1), &Log::default()).append,
            [restamp(7, 2)],
            "decided again once the first is not seen in the log"
        );
    }

    /// A decision the log holds, committed or not, is never appended again:
    /// not after the in-flight window lapses (a stalled leader), nor by a
    /// new leader. Only the log says whether the id was decided.
    #[tokio::test(start_paused = true)]
    async fn an_id_the_log_holds_a_decision_on_is_not_decided_again() {
        let e = id(7, 2);
        let owns = vec![
            (1, false, own(Kind::Committed, &[e])),
            (2, false, own(Kind::Committed, &[e])),
        ];
        let mut d = Decider::default();
        assert_eq!(
            decide(&mut d, &owns, Some(1), &Log::default()).append,
            [restamp(7, 2)]
        );
        let held = Log {
            decided: true,
            ..Log::default()
        };
        tokio::time::advance(INFLIGHT).await;
        assert_eq!(decide(&mut d, &owns, Some(1), &held).append, []);
        d.step_down();
        assert_eq!(
            decide(&mut Decider::default(), &owns, Some(1), &held).append,
            []
        );
    }

    /// An entry whose `at_index` block every live audio replica withheld
    /// was committed by nobody: restamped without waiting for the
    /// baseline. A silent replica does not hold it up; one that committed
    /// the block does.
    #[tokio::test(start_paused = true)]
    async fn an_entry_whose_block_every_live_replica_withheld_is_restamped() {
        let e = id(7, 2);
        let mut owns = vec![
            (1, false, own(Kind::Withheld, &[e])),
            (2, false, own(Kind::Withheld, &[e])),
            (3, true, own(Kind::Held, &[])),
        ];
        let out = decide(&mut Decider::default(), &owns, Some(1), &Log::default());
        assert_eq!(out.append, [restamp(7, 2)]);
        owns[2].1 = false;
        let out = decide(&mut Decider::default(), &owns, Some(1), &Log::default());
        assert_eq!(out.append, [], "a live replica still holds the block");
    }

    /// Applied where the baseline committed: the entry stands, nothing is
    /// appended, and the replicas holding it unresolved contradict the
    /// log, which page verdict rule (1) diverges.
    #[tokio::test(start_paused = true)]
    async fn an_entry_the_baseline_applied_stands_and_contradicts_who_lacks_it() {
        let e = id(7, 2);
        let owns = vec![
            (1, false, own(Kind::Committed, &[])),
            (2, false, own(Kind::Committed, &[e])),
        ];
        let out = decide(&mut Decider::default(), &owns, Some(1), &Log::default());
        assert_eq!(out.append, []);
        assert_eq!(out.contradicting, [2].into());
        let page = |hash| crate::report::Page {
            output: 0,
            page: 3,
            hash,
            fingerprint: 1,
            committed: true,
            degraded: false,
            digest: Some(HEALTHY),
        };
        let judged =
            crate::verdict::judge(&[(1, page(5)), (2, page(5))], Some(1), &out.contradicting);
        assert_eq!(judged.diverged, [2].into(), "equal hashes, still diverged");
    }

    /// Three restamps late again void an engine body and count
    /// `command_late`;
    /// an entry a later committed one fully supersedes is voided at once.
    #[tokio::test(start_paused = true)]
    async fn a_fourth_late_decision_voids_the_entry() {
        let e = id(7, 2);
        let owns = vec![(1, false, own(Kind::Committed, &[e]))];
        let void = Body::Void {
            revision: 7,
            term: 2,
            at_index: Some(0),
            generation: None,
        };
        for (restamps, superseded, want, late) in [
            (2, false, restamp(7, 2), 0),
            (3, false, void.clone(), 1),
            (0, true, void.clone(), 0),
        ] {
            let log = Log {
                restamps,
                superseded,
                ..Log::default()
            };
            let mut d = Decider::default();
            assert_eq!(decide(&mut d, &owns, Some(1), &log).append, [want]);
            assert_eq!(d.counts.command_late, late);
        }
    }

    /// A product entry late again after three restamps is restamped on,
    /// never voided: the state holds what it set. It counts once, and the
    /// leader is behind until none was for [`BEHIND`].
    #[tokio::test(start_paused = true)]
    async fn a_product_entry_is_restamped_until_it_is_in_time() {
        let owns = vec![(1, false, own(Kind::Committed, &[id(7, 2)]))];
        let mut d = Decider::default();
        for restamps in [2, 3, 4] {
            let log = Log {
                restamps,
                engine_body: false,
                ..Log::default()
            };
            d.inflight.clear();
            assert_eq!(decide(&mut d, &owns, Some(1), &log).append, [restamp(7, 2)]);
            assert_eq!(d.behind(Instant::now()), restamps >= RESTAMPS_MAX);
        }
        assert_eq!((d.counts.command_late, d.counts.voids), (1, 0));
        tokio::time::advance(BEHIND).await;
        assert!(!d.behind(Instant::now()));
    }

    /// Late four times within what a lead covers, as while the lead rises,
    /// the leader is not behind.
    #[tokio::test(start_paused = true)]
    async fn late_again_within_what_a_lead_covers_is_not_behind() {
        let owns = vec![(1, false, own(Kind::Committed, &[id(7, 2)]))];
        let mut d = Decider::default();
        let log = Log {
            restamps: RESTAMPS_MAX,
            engine_body: false,
            outlasted: false,
            ..Log::default()
        };
        assert_eq!(decide(&mut d, &owns, Some(1), &log).append, [restamp(7, 2)]);
        assert!(!d.behind(Instant::now()));
    }

    /// An entry is restamped once the baseline reported how late it
    /// applied it, else after [`ANSWER_MAX`]; where the baseline does not
    /// list it, as one named since the block was judged, once those that
    /// do reported.
    #[tokio::test(start_paused = true)]
    async fn an_entry_is_restamped_once_its_lateness_is_known() {
        let e = id(7, 2);
        let listed = |kind| own(kind, &[e]);
        let baseline = vec![
            (1, false, listed(Kind::Committed)),
            (2, false, listed(Kind::Committed)),
        ];
        let other = vec![
            (1, false, own(Kind::Withheld, &[])),
            (2, false, listed(Kind::Withheld)),
        ];
        for (owns, waits_for) in [(&baseline, 1), (&other, 2)] {
            for answers in [false, true] {
                let mut d = Decider::default();
                let mut log = Log {
                    unanswered: Some(waits_for),
                    ..Log::default()
                };
                assert_eq!(decide(&mut d, owns, Some(1), &log).append, []);
                if answers {
                    log.unanswered = Some(3 - waits_for);
                } else {
                    tokio::time::advance(ANSWER_MAX).await;
                }
                let out = decide(&mut d, owns, Some(1), &log);
                assert_eq!(out.append, [restamp(7, 2)]);
            }
        }
    }

    /// An unresolved id from an earlier term the leader's log lacks is
    /// voided once the leader committed an entry of its own term, never
    /// before; at or below the leader's purge point the reporter gets a
    /// purge-point verdict instead.
    #[tokio::test(start_paused = true)]
    async fn an_id_the_leaders_log_lacks_is_voided_or_draws_a_purge_point_verdict() {
        let lost = id(8, 1);
        let owns = vec![
            (1, false, own(Kind::Committed, &[])),
            (2, false, own(Kind::Withheld, &[lost])),
        ];
        let waiting = Log {
            own_term: false,
            ..Log::default()
        };
        assert_eq!(
            decide(&mut Decider::default(), &owns, Some(1), &waiting).append,
            []
        );
        assert_eq!(
            decide(&mut Decider::default(), &owns, Some(1), &Log::default()).append,
            [Body::Void {
                revision: 8,
                term: 1,
                at_index: Some(0),
                generation: None,
            }]
        );
        let purged = Log {
            purged: 8,
            own_term: false,
            ..Log::default()
        };
        assert_eq!(
            decide(&mut Decider::default(), &owns, Some(1), &purged).append,
            [Body::PurgePoint {
                replica: 2,
                index: 8
            }]
        );
    }

    /// A rename re-decides what the new baseline holds unresolved, before
    /// the old baseline's block decides anything.
    #[tokio::test(start_paused = true)]
    async fn a_rename_restamps_what_the_new_baseline_holds_unresolved() {
        let e = id(7, 2);
        let owns = [
            (1, false, own(Kind::Held, &[])),
            (2, false, own(Kind::Committed, &[e])),
        ];
        let mut audio: Vec<Voter> = owns
            .iter()
            .map(|(id, silent, own)| Voter {
                id: *id,
                silent: *silent,
                own: Some(own),
            })
            .collect();
        let log = Log::default();
        let held = |i: u64| log.held.iter().copied().find(|h| h.index == i);
        let zero = |_| 0;
        let whole = |_| false;
        let no = |_, _| false;
        let view = LeaderLog {
            log_id_at: &held,
            committed: 9,
            purged: 0,
            own_term_committed: true,
            restamps: &zero,
            superseded: &whole,
            engine_body: &|_| true,
            answered: &|_, _| true,
            outlasted: &|_, _| false,
            decided: &no,
        };
        let (old, new) = (baseline(1), baseline(2));
        let mut d = Decider::default();
        let t = Timing::defaults(B);
        let none = d.decide(&audio, Some(&old), None, &view, &t, Instant::now());
        assert_eq!(none.append, []);
        let again = d.decide(&audio, Some(&old), Some(&new), &view, &t, Instant::now());
        assert_eq!(again.append, [restamp(7, 2)]);

        // Waiting for another that lists it, it does not stand on the old
        // baseline before the rename applied.
        let third = Voter { id: 3, ..audio[1] };
        audio.push(third);
        let stands = own(Kind::Committed, &[]);
        audio[0].own = Some(&stands);
        let mut d = Decider::default();
        let now = Instant::now();
        let waiting = LeaderLog {
            answered: &|r, _| r != 3,
            ..view
        };
        let first = d.decide(&audio, Some(&old), Some(&new), &waiting, &t, now);
        assert_eq!(first, Decided::default());
        let applying = d.decide(&audio, Some(&old), None, &waiting, &t, now);
        assert_eq!(applying, Decided::default());
        let applied = d.decide(&audio, Some(&new), None, &waiting, &t, now);
        assert_eq!(applied.append, [restamp(7, 2)]);
    }

    #[test]
    fn a_later_entry_on_the_same_target_supersedes() {
        let down = |slot, at_index| Request {
            stamp: 0,
            body: Body::InputDown { slot, at_index },
        };
        let up = Request {
            stamp: 0,
            body: Body::InputUp {
                slot: 1,
                at_index: 9,
            },
        };
        assert!(supersedes(&down(1, 5), &up));
        assert!(!supersedes(&down(2, 5), &up));
    }
}
