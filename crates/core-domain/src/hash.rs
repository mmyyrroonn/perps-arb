//! Stable domain hashing primitives.
//!
//! - `stable_payload_hash` — blake3 over raw payload bytes (storage / event payload integrity).
//! - `domain_hash` — length-prefixed multi-part blake3 for typed ID construction.
//!   Length prefixes make the hash collision-resistant across variable-length fields
//!   (fail-closed: `"ab"||"c"` ≠ `"a"||"bc"`).

/// Blake3 hash of an opaque payload. Used for `stable_payload_hash` columns.
pub fn stable_payload_hash(bytes: &[u8]) -> [u8; 32] {
    *blake3::hash(bytes).as_bytes()
}

/// Domain-separated multi-part hash for deterministic ID construction.
///
/// Each part is length-prefixed (`u64` LE) before its bytes so variable-length
/// inputs cannot collide under concatenation.
pub fn domain_hash(parts: &[&[u8]]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    for part in parts {
        hasher.update(&(part.len() as u64).to_le_bytes());
        hasher.update(part);
    }
    *hasher.finalize().as_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn domain_hash_is_order_sensitive() {
        let ab_c = domain_hash(&[b"ab", b"c"]);
        let a_bc = domain_hash(&[b"a", b"bc"]);
        assert_ne!(ab_c, a_bc);
    }

    #[test]
    fn stable_payload_hash_is_deterministic() {
        assert_eq!(stable_payload_hash(b"hello"), stable_payload_hash(b"hello"));
        assert_ne!(stable_payload_hash(b"hello"), stable_payload_hash(b"world"));
    }
}
