use std::collections::BTreeMap;

use corro_api_types::SqliteValue;
use serde::{Deserialize, Serialize};
use speedy::{Readable, Writable};

use crate::{actor::ActorId, base::CrsqlDbVersion};

/// Number of leaf buckets per table in the 4-level Hexary Merkle Trie (16^4 = 65,536).
pub const MERKLE_BUCKET_COUNT: usize = 65_536;

/// Deterministic 32-byte BLAKE3 hash used for frontier fingerprints and Merkle nodes.
pub type GcHash = [u8; 32];

/// Monotonic GC epoch counter.
pub type GcEpoch = u64;

/// Agreed-upon garbage collection watermark per ActorId (site_id).
/// Any clock/tombstone metadata for `actor_id` with `db_version < version` has been purged.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, Readable, Writable)]
pub struct GcFrontier {
    pub epoch: GcEpoch,
    pub watermarks: BTreeMap<ActorId, u64>,
}

impl GcFrontier {
    pub fn new(epoch: GcEpoch, watermarks: BTreeMap<ActorId, CrsqlDbVersion>) -> Self {
        Self {
            epoch,
            watermarks: watermarks.into_iter().map(|(k, v)| (k, v.0)).collect(),
        }
    }

    /// Computes a deterministic 32-byte BLAKE3 hash over the sorted (ActorId, db_version) pairs.
    pub fn hash(&self) -> GcHash {
        let mut hasher = blake3::Hasher::new();
        hasher.update(&self.epoch.to_le_bytes());
        hasher.update(&(self.watermarks.len() as u64).to_le_bytes());
        for (actor_id, version) in &self.watermarks {
            hasher.update(actor_id.as_bytes());
            hasher.update(&version.to_le_bytes());
        }
        *hasher.finalize().as_bytes()
    }

    /// Returns the GC watermark for a given actor, defaulting to version 0 (nothing collected).
    pub fn watermark_for(&self, actor_id: &ActorId) -> CrsqlDbVersion {
        CrsqlDbVersion(self.watermarks.get(actor_id).copied().unwrap_or(0))
    }

    /// Computes a conservative candidate frontier across all live SWIM members `M`.
    /// Formula: F_cand[S] = min(V_age[S], min_{n in M} K_n[S])
    pub fn compute_candidate(
        next_epoch: GcEpoch,
        age_bounded_versions: &BTreeMap<ActorId, CrsqlDbVersion>,
        member_knowledge: &[BTreeMap<ActorId, CrsqlDbVersion>],
    ) -> Self {
        let mut watermarks = BTreeMap::new();

        if member_knowledge.is_empty() {
            return Self {
                epoch: next_epoch,
                watermarks,
            };
        }

        for (actor_id, &age_limit) in age_bounded_versions {
            let min_seen_by_cluster = member_knowledge
                .iter()
                .map(|k| k.get(actor_id).copied().unwrap_or(CrsqlDbVersion(0)))
                .min()
                .unwrap_or(CrsqlDbVersion(0));

            let safe_version = std::cmp::min(age_limit, min_seen_by_cluster);
            if safe_version.0 > 0 {
                watermarks.insert(*actor_id, safe_version.0);
            }
        }

        Self {
            epoch: next_epoch,
            watermarks,
        }
    }
}

/// Control-plane messages for the lightweight 2-Phase Commit of `GcFrontier`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Readable, Writable)]
pub enum GcControlMsgV1 {
    PrepareGc {
        epoch: GcEpoch,
        membership_hash: GcHash,
        proposed_frontier: GcFrontier,
    },
    AckGc {
        epoch: GcEpoch,
        voter: ActorId,
    },
    CommitGc {
        epoch: GcEpoch,
        frontier_hash: GcHash,
    },
}

/// Anti-entropy messages for reconciling divergent Base Snapshots via the Hexary Merkle Trie.
#[derive(Debug, Clone, PartialEq, Readable, Writable)]
pub enum MerkleSyncMsgV1 {
    TreeSummaryRequest {
        table_name: String,
        target_epoch: GcEpoch,
    },
    TreeSummaryResponse {
        table_name: String,
        root_hash: GcHash,
        prefix_hashes: Vec<GcHash>,
    },
    LeafRangeRequest {
        table_name: String,
        prefix_index: u8,
    },
    LeafRangeResponse {
        table_name: String,
        prefix_index: u8,
        leaf_hashes: Vec<GcHash>,
    },
    BucketRowsRequest {
        table_name: String,
        bucket_id: u16,
    },
    BucketRowsResponse {
        table_name: String,
        bucket_id: u16,
        rows: Vec<WireSnapshotRow>,
        frontier: GcFrontier,
    },
}

/// Wire-serializable representation of `SqliteValue` for `speedy` transport.
#[derive(Debug, Clone, PartialEq, Readable, Writable)]
pub enum WireSqliteValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

impl From<&SqliteValue> for WireSqliteValue {
    fn from(val: &SqliteValue) -> Self {
        match val {
            SqliteValue::Null => Self::Null,
            SqliteValue::Integer(i) => Self::Integer(*i),
            SqliteValue::Real(r) => Self::Real(r.0),
            SqliteValue::Text(s) => Self::Text(s.to_string()),
            SqliteValue::Blob(b) => Self::Blob(b.to_vec()),
        }
    }
}

impl From<WireSqliteValue> for SqliteValue {
    fn from(val: WireSqliteValue) -> Self {
        match val {
            WireSqliteValue::Null => SqliteValue::Null,
            WireSqliteValue::Integer(i) => SqliteValue::Integer(i),
            WireSqliteValue::Real(f) => SqliteValue::Real(corro_api_types::Real(f)),
            WireSqliteValue::Text(s) => SqliteValue::Text(s.into()),
            WireSqliteValue::Blob(b) => SqliteValue::Blob(b.into()),
        }
    }
}

/// Wire-serializable Base Snapshot row transferred during Merkle anti-entropy.
#[derive(Debug, Clone, PartialEq, Readable, Writable)]
pub struct WireSnapshotRow {
    pub pk_vals: Vec<WireSqliteValue>,
    pub non_pk_vals: Vec<WireSqliteValue>,
}

/// Canonical deterministic encoding of a `SqliteValue` so row hashes match across architectures.
pub fn encode_canonical_sqlite_value(hasher: &mut blake3::Hasher, val: &SqliteValue) {
    match val {
        SqliteValue::Null => {
            hasher.update(&[0x00]);
        }
        SqliteValue::Integer(i) => {
            hasher.update(&[0x01]);
            hasher.update(&i.to_le_bytes());
        }
        SqliteValue::Real(f) => {
            hasher.update(&[0x02]);
            let raw: f64 = f.0;
            let bits = if raw == 0.0 {
                0.0f64.to_bits()
            } else if raw.is_nan() {
                f64::NAN.to_bits()
            } else {
                raw.to_bits()
            };
            hasher.update(&bits.to_le_bytes());
        }
        SqliteValue::Text(s) => {
            hasher.update(&[0x03]);
            hasher.update(&(s.len() as u64).to_le_bytes());
            hasher.update(s.as_bytes());
        }
        SqliteValue::Blob(b) => {
            hasher.update(&[0x04]);
            hasher.update(&(b.len() as u64).to_le_bytes());
            hasher.update(b);
        }
    }
}

/// Maps a primary key tuple to its deterministic leaf bucket index `0..65535`.
pub fn pk_bucket_id(table_name: &str, pk_cols: &[SqliteValue]) -> u16 {
    let mut hasher = blake3::Hasher::new();
    hasher.update(table_name.as_bytes());
    hasher.update(&[0x00]);
    for pk in pk_cols {
        encode_canonical_sqlite_value(&mut hasher, pk);
    }
    let digest = hasher.finalize();
    let bytes = digest.as_bytes();
    u16::from_be_bytes([bytes[0], bytes[1]])
}

/// Computes the deterministic leaf hash for a Base Snapshot row (post-GC metadata-free row).
pub fn compute_row_leaf_hash(
    table_name: &str,
    pk_cols: &[SqliteValue],
    non_pk_cols: &[SqliteValue],
) -> GcHash {
    let mut hasher = blake3::Hasher::new();
    hasher.update(table_name.as_bytes());
    hasher.update(&[0x00]);
    for pk in pk_cols {
        encode_canonical_sqlite_value(&mut hasher, pk);
    }
    hasher.update(&[0xFF]);
    for col in non_pk_cols {
        encode_canonical_sqlite_value(&mut hasher, col);
    }
    *hasher.finalize().as_bytes()
}

/// In-memory representation of a table's 65,536 leaf buckets for fast tree rollups and diffing.
#[derive(Clone)]
pub struct TableMerkleTree {
    pub leaves: Vec<GcHash>,
}

impl Default for TableMerkleTree {
    fn default() -> Self {
        Self {
            leaves: vec![[0u8; 32]; MERKLE_BUCKET_COUNT],
        }
    }
}

impl TableMerkleTree {
    /// Toggles (adds or removes) a row leaf hash in its corresponding bucket via XOR.
    pub fn toggle_row(&mut self, bucket_id: u16, row_leaf_hash: &GcHash) {
        let bucket = &mut self.leaves[bucket_id as usize];
        for (b, r) in bucket.iter_mut().zip(row_leaf_hash.iter()) {
            *b ^= *r;
        }
    }

    /// Computes the 256 level-2 prefix hashes (each aggregating 256 leaf buckets).
    pub fn level2_prefixes(&self) -> Vec<GcHash> {
        self.leaves
            .chunks_exact(256)
            .map(|chunk| {
                let mut hasher = blake3::Hasher::new();
                for leaf in chunk {
                    hasher.update(leaf);
                }
                *hasher.finalize().as_bytes()
            })
            .collect()
    }

    /// Computes the single 32-byte Merkle root hash over all 65,536 buckets.
    pub fn root_hash(&self) -> GcHash {
        let prefixes = self.level2_prefixes();
        let mut hasher = blake3::Hasher::new();
        for p in &prefixes {
            hasher.update(p);
        }
        *hasher.finalize().as_bytes()
    }
}

use parking_lot::RwLock;
use std::sync::atomic::{AtomicBool, Ordering};

/// Shared in-memory runtime state for Active GC & Admission Quarantine.
pub struct GcRuntimeState {
    quarantined: AtomicBool,
    frontier: RwLock<GcFrontier>,
    prev_frontier_hash: RwLock<Option<GcHash>>,
}

impl Default for GcRuntimeState {
    fn default() -> Self {
        Self {
            quarantined: AtomicBool::new(false),
            frontier: RwLock::new(GcFrontier::default()),
            prev_frontier_hash: RwLock::new(None),
        }
    }
}

impl GcRuntimeState {
    pub fn is_quarantined(&self) -> bool {
        self.quarantined.load(Ordering::Acquire)
    }

    pub fn set_quarantined(&self, val: bool) {
        self.quarantined.store(val, Ordering::Release);
    }

    pub fn current_frontier(&self) -> GcFrontier {
        self.frontier.read().clone()
    }

    pub fn current_frontier_hash(&self) -> GcHash {
        self.frontier.read().hash()
    }

    pub fn matches_or_previous_hash(&self, peer_hash: &GcHash) -> bool {
        let current = self.frontier.read().hash();
        if &current == peer_hash {
            return true;
        }
        if let Some(prev) = *self.prev_frontier_hash.read() {
            if &prev == peer_hash {
                return true;
            }
        }
        false
    }

    pub fn advance_frontier(&self, new_frontier: GcFrontier) {
        let mut curr = self.frontier.write();
        let old_hash = curr.hash();
        *self.prev_frontier_hash.write() = Some(old_hash);
        *curr = new_frontier;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[test]
    fn test_merkle_xor_commutativity_and_diff() {
        let mut tree_a = TableMerkleTree::default();
        let mut tree_b = TableMerkleTree::default();

        let pk1 = vec![SqliteValue::Integer(1)];
        let cols1 = vec![SqliteValue::Text("alpha".into())];
        let b1 = pk_bucket_id("services", &pk1);
        let h1 = compute_row_leaf_hash("services", &pk1, &cols1);

        let pk2 = vec![SqliteValue::Integer(2)];
        let cols2 = vec![SqliteValue::Text("beta".into())];
        let b2 = pk_bucket_id("services", &pk2);
        let h2 = compute_row_leaf_hash("services", &pk2, &cols2);

        tree_a.toggle_row(b1, &h1);
        tree_a.toggle_row(b2, &h2);

        tree_b.toggle_row(b2, &h2);
        tree_b.toggle_row(b1, &h1);

        assert_eq!(tree_a.root_hash(), tree_b.root_hash());

        tree_b.toggle_row(b2, &h2);
        assert_ne!(tree_a.root_hash(), tree_b.root_hash());

        let pref_a = tree_a.level2_prefixes();
        let pref_b = tree_b.level2_prefixes();
        let expected_prefix = (b2 >> 8) as usize;
        assert_ne!(pref_a[expected_prefix], pref_b[expected_prefix]);
    }

    #[test]
    fn test_frontier_candidate_selection() {
        let actor1 = ActorId(Uuid::new_v4());
        let actor2 = ActorId(Uuid::new_v4());

        let mut age_bounds = BTreeMap::new();
        age_bounds.insert(actor1, CrsqlDbVersion(100));
        age_bounds.insert(actor2, CrsqlDbVersion(50));

        let mut k1 = BTreeMap::new();
        k1.insert(actor1, CrsqlDbVersion(120));
        k1.insert(actor2, CrsqlDbVersion(40));

        let mut k2 = BTreeMap::new();
        k2.insert(actor1, CrsqlDbVersion(90));
        k2.insert(actor2, CrsqlDbVersion(60));

        let cand = GcFrontier::compute_candidate(1, &age_bounds, &[k1, k2]);
        assert_eq!(cand.watermark_for(&actor1), CrsqlDbVersion(90));
        assert_eq!(cand.watermark_for(&actor2), CrsqlDbVersion(40));
    }
}
