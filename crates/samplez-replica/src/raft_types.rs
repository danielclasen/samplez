//! openraft's generic types at [`TypeConfig`].

use openraft::alias;

use crate::TypeConfig;
use crate::log_store::Machine;

pub type Raft = openraft::Raft<TypeConfig, Machine>;
pub type RaftMetrics = openraft::RaftMetrics<TypeConfig>;
pub type MetricsReceiver = alias::WatchReceiverOf<TypeConfig, RaftMetrics>;
pub type Vote = alias::VoteOf<TypeConfig>;
pub type LogId = alias::LogIdOf<TypeConfig>;
pub type CommittedLeaderId = alias::CommittedLeaderIdOf<TypeConfig>;
pub type Entry = alias::EntryOf<TypeConfig>;
pub type Membership = alias::MembershipOf<TypeConfig>;
pub type StoredMembership = alias::StoredMembershipOf<TypeConfig>;
pub type SnapshotMeta = alias::SnapshotMetaOf<TypeConfig>;
/// A snapshot as [`crate::snapshot::StoredSnapshot`] encodes it.
pub type Snapshot = alias::SnapshotOf<TypeConfig, Vec<u8>>;
pub type AppendRequest = openraft::raft::AppendEntriesRequest<TypeConfig>;
pub type AppendResult = openraft::raft::AppendResult<TypeConfig>;
pub type AppendError = openraft::raft::AppendError<TypeConfig>;
pub type VoteRequest = openraft::raft::VoteRequest<TypeConfig>;
pub type VoteResponse = openraft::raft::VoteResponse<TypeConfig>;
pub type SnapshotResponse = openraft::raft::SnapshotResponse<TypeConfig>;
pub type RpcError = openraft::error::RPCError<TypeConfig>;
pub type StreamingError = openraft::error::StreamingError<TypeConfig>;
pub type RaftError<E = openraft::error::Infallible> = openraft::error::RaftError<TypeConfig, E>;
pub type Fatal = openraft::error::Fatal<TypeConfig>;
