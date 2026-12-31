use std::collections::BTreeMap;

use crate::error::{Result, TremulaError};

/// Default number of slots in a Tremula cluster.
pub const DEFAULT_SLOTS: usize = 256;

const FNV_OFFSET_BASIS: u64 = 14_695_981_039_346_656_037; // 0xcbf29ce484222325
const FNV_PRIME: u64 = 1_099_511_628_211; // 0x100000001b3

/// Routing outcome for a Tremula path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteResult {
    /// Target slot in `0..slot_count`, or `None` if the path spans multiple slots (scatter).
    pub slot: Option<usize>,
    /// Dot-joined ownership root keys, or `None` if scattered.
    pub owner_key: Option<String>,
}

impl RouteResult {
    pub fn scatter() -> Self {
        Self {
            slot: None,
            owner_key: None,
        }
    }

    pub fn is_single_shard(&self) -> bool {
        self.slot.is_some()
    }
}

/// FNV-1a 64-bit slot router matching Tremula's namespace shard-depth rules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardRouter {
    slot_count: usize,
    default_depth: usize,
    /// Prefix rules sorted longest-prefix-first for deterministic first-match lookup.
    rules: Vec<(Vec<String>, usize)>,
}

impl ShardRouter {
    /// Creates a new `ShardRouter` with the given slot count, default depth, and prefix depth rules.
    pub fn new(
        slot_count: usize,
        default_depth: usize,
        rules: BTreeMap<String, usize>,
    ) -> Result<Self> {
        if slot_count == 0 {
            return Err(TremulaError::Protocol("slot_count must be >= 1".into()));
        }
        if default_depth == 0 {
            return Err(TremulaError::Protocol("default_depth must be >= 1".into()));
        }
        let mut router = Self {
            slot_count,
            default_depth,
            rules: Vec::new(),
        };
        for (prefix, depth) in rules {
            router.set_depth(&prefix, depth)?;
        }
        Ok(router)
    }

    pub fn slot_count(&self) -> usize {
        self.slot_count
    }

    pub fn default_depth(&self) -> usize {
        self.default_depth
    }

    /// Sets or replaces a namespace prefix depth rule (e.g. `"sessions"` -> `2`).
    pub fn set_depth(&mut self, prefix: &str, depth: usize) -> Result<()> {
        if depth == 0 {
            return Err(TremulaError::InvalidPath("shard depth must be >= 1".into()));
        }
        let keys = parse_simple_prefix(prefix)?;
        if depth < keys.len() {
            return Err(TremulaError::InvalidPath(format!(
                "shard depth ({depth}) cannot be smaller than prefix length ({})",
                keys.len()
            )));
        }
        if let Some(existing) = self.rules.iter_mut().find(|(k, _)| *k == keys) {
            existing.1 = depth;
        } else {
            self.rules.push((keys, depth));
            self.rules
                .sort_by(|a, b| b.0.len().cmp(&a.0.len()).then_with(|| a.0.cmp(&b.0)));
        }
        Ok(())
    }

    /// Removes a previously configured prefix rule.
    pub fn remove_depth(&mut self, prefix: &str) -> Result<bool> {
        let keys = parse_simple_prefix(prefix)?;
        let before = self.rules.len();
        self.rules.retain(|(k, _)| *k != keys);
        Ok(self.rules.len() != before)
    }

    /// Returns all active shard depth rules keyed by dotted prefix.
    pub fn rules(&self) -> BTreeMap<String, usize> {
        self.rules
            .iter()
            .map(|(keys, depth)| (keys.join("."), *depth))
            .collect()
    }

    /// Routes `path` to a single slot or returns [`RouteResult::scatter()`].
    pub fn route(&self, path: &str) -> RouteResult {
        let leading = extract_leading_keys(path);
        if leading.is_empty() {
            return RouteResult::scatter();
        }
        let target_depth = self.depth_for(&leading);
        if leading.len() < target_depth {
            return RouteResult::scatter();
        }
        let owner_segments = &leading[..target_depth];
        let hash = fnv1a_64_segments(owner_segments);
        let slot = (hash % (self.slot_count as u64)) as usize;
        let owner_key = owner_segments.join(".");
        RouteResult {
            slot: Some(slot),
            owner_key: Some(owner_key),
        }
    }

    /// Computes the slot directly for a raw owner key string (without splitting).
    pub fn slot_for(&self, owner_key: &str) -> usize {
        let hash = fnv1a_64_bytes(owner_key.as_bytes());
        (hash % (self.slot_count as u64)) as usize
    }

    fn depth_for(&self, leading: &[&str]) -> usize {
        for (prefix_keys, depth) in &self.rules {
            if prefix_keys.len() > leading.len() {
                continue;
            }
            if prefix_keys
                .iter()
                .zip(leading.iter())
                .all(|(p, l)| p.as_str() == *l)
            {
                return *depth;
            }
        }
        self.default_depth
    }
}

/// Extracts leading simple key segments (`[A-Za-z0-9_-]+`) separated by `.`.
/// Stops before `[`, `*`, `..`, `?`, or any non-simple-key character.
pub fn extract_leading_keys(path: &str) -> Vec<&str> {
    let bytes = path.as_bytes();
    let mut pos = 0;
    let mut keys = Vec::new();
    while pos < bytes.len() {
        let start = pos;
        while pos < bytes.len() && is_simple_key_byte(bytes[pos]) {
            pos += 1;
        }
        if pos == start {
            break;
        }
        keys.push(&path[start..pos]);
        if pos < bytes.len() && bytes[pos] == b'.' {
            pos += 1;
        } else {
            break;
        }
    }
    keys
}

fn parse_simple_prefix(prefix: &str) -> Result<Vec<String>> {
    if prefix.is_empty() {
        return Err(TremulaError::InvalidPath(
            "shard rule prefix must not be empty".into(),
        ));
    }
    let mut keys = Vec::new();
    for seg in prefix.split('.') {
        if seg.is_empty() || !seg.bytes().all(is_simple_key_byte) {
            return Err(TremulaError::InvalidPath(format!(
                "shard rule prefix must consist of simple key segments: {prefix:?}"
            )));
        }
        keys.push(seg.to_owned());
    }
    Ok(keys)
}

#[inline]
fn is_simple_key_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'-'
}

/// Computes unsigned 64-bit FNV-1a over `segments` joined by a single `0x00` byte.
pub fn fnv1a_64_segments(segments: &[&str]) -> u64 {
    let mut hash = FNV_OFFSET_BASIS;
    for (idx, seg) in segments.iter().enumerate() {
        if idx > 0 {
            hash ^= 0;
            hash = hash.wrapping_mul(FNV_PRIME);
        }
        for &b in seg.as_bytes() {
            hash ^= u64::from(b);
            hash = hash.wrapping_mul(FNV_PRIME);
        }
    }
    hash
}

fn fnv1a_64_bytes(bytes: &[u8]) -> u64 {
    let mut hash = FNV_OFFSET_BASIS;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}
