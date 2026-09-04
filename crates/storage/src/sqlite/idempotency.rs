//! Ingress activation idempotency mapping (`request_id` → ingest seq / raw location).

use rusqlite::{params, Connection, OptionalExtension};

use crate::error::StorageResult;

/// One ingress idempotency mapping row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IngressIdempotencyRow {
    pub request_id: Vec<u8>,
    pub activation_ingest_seq: u64,
    pub raw_location: String,
    pub payload_hash: [u8; 32],
}

/// Lookup mapping by activation request id.
pub fn get(conn: &Connection, request_id: &[u8]) -> StorageResult<Option<IngressIdempotencyRow>> {
    let row = conn
        .query_row(
            r#"
            SELECT request_id, activation_ingest_seq, raw_location, payload_hash
            FROM ingress_idempotency
            WHERE request_id = ?1
            "#,
            [request_id],
            |r| {
                let hash_vec: Vec<u8> = r.get(3)?;
                let mut hash = [0u8; 32];
                if hash_vec.len() == 32 {
                    hash.copy_from_slice(&hash_vec);
                }
                Ok(IngressIdempotencyRow {
                    request_id: r.get(0)?,
                    activation_ingest_seq: r.get::<_, i64>(1)? as u64,
                    raw_location: r.get(2)?,
                    payload_hash: hash,
                })
            },
        )
        .optional()?;
    Ok(row)
}

/// Insert mapping. Returns `true` if inserted, `false` if PK already existed.
pub fn insert(conn: &Connection, row: &IngressIdempotencyRow) -> StorageResult<bool> {
    let n = conn.execute(
        r#"
        INSERT OR IGNORE INTO ingress_idempotency (
            request_id, activation_ingest_seq, raw_location, payload_hash
        ) VALUES (?1, ?2, ?3, ?4)
        "#,
        params![
            row.request_id,
            row.activation_ingest_seq as i64,
            row.raw_location,
            row.payload_hash.as_slice(),
        ],
    )?;
    Ok(n > 0)
}

/// Upsert helper used during recovery rebuild (overwrite only if same payload_hash;
/// different hash is a determinism problem left to caller).
pub fn put(conn: &Connection, row: &IngressIdempotencyRow) -> StorageResult<()> {
    conn.execute(
        r#"
        INSERT INTO ingress_idempotency (
            request_id, activation_ingest_seq, raw_location, payload_hash
        ) VALUES (?1, ?2, ?3, ?4)
        ON CONFLICT(request_id) DO UPDATE SET
            activation_ingest_seq = excluded.activation_ingest_seq,
            raw_location = excluded.raw_location,
            payload_hash = excluded.payload_hash
        "#,
        params![
            row.request_id,
            row.activation_ingest_seq as i64,
            row.raw_location,
            row.payload_hash.as_slice(),
        ],
    )?;
    Ok(())
}
