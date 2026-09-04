//! Activation outbox row helpers.

use rusqlite::{params, Connection, OptionalExtension};

use crate::error::StorageResult;

/// Outbox delivery state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutboxState {
    Pending,
    Delivered,
}

impl OutboxState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "Pending",
            Self::Delivered => "Delivered",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "Pending" => Some(Self::Pending),
            "Delivered" => Some(Self::Delivered),
            _ => None,
        }
    }
}

/// Insert payload for a new activation outbox row (always `Pending` on insert).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActivationOutboxInsert {
    pub activation_request_id: Vec<u8>,
    pub cost_model_payload: Vec<u8>,
    pub cost_model_payload_hash: [u8; 32],
    pub created_utc_ns: i64,
}

/// Stored activation outbox row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActivationOutboxRow {
    pub activation_request_id: Vec<u8>,
    pub cost_model_payload: Vec<u8>,
    pub cost_model_payload_hash: [u8; 32],
    pub state: OutboxState,
    pub created_utc_ns: i64,
}

/// `INSERT OR IGNORE` a Pending outbox row (same TX as stage batch).
pub(crate) fn insert_pending(conn: &Connection, row: &ActivationOutboxInsert) -> StorageResult<()> {
    conn.execute(
        r#"
        INSERT OR IGNORE INTO activation_outbox (
            activation_request_id,
            cost_model_payload,
            cost_model_payload_hash,
            state,
            created_utc_ns
        ) VALUES (?1, ?2, ?3, 'Pending', ?4)
        "#,
        params![
            row.activation_request_id,
            row.cost_model_payload,
            row.cost_model_payload_hash.as_slice(),
            row.created_utc_ns,
        ],
    )?;
    Ok(())
}

/// Lookup by request id.
pub fn get_outbox(
    conn: &Connection,
    request_id: &[u8],
) -> StorageResult<Option<ActivationOutboxRow>> {
    let row = conn
        .query_row(
            r#"
            SELECT activation_request_id, cost_model_payload, cost_model_payload_hash,
                   state, created_utc_ns
            FROM activation_outbox
            WHERE activation_request_id = ?1
            "#,
            [request_id],
            |r| {
                let hash_vec: Vec<u8> = r.get(2)?;
                let mut hash = [0u8; 32];
                if hash_vec.len() == 32 {
                    hash.copy_from_slice(&hash_vec);
                }
                let state_s: String = r.get(3)?;
                Ok(ActivationOutboxRow {
                    activation_request_id: r.get(0)?,
                    cost_model_payload: r.get(1)?,
                    cost_model_payload_hash: hash,
                    state: OutboxState::parse(&state_s).unwrap_or(OutboxState::Pending),
                    created_utc_ns: r.get(4)?,
                })
            },
        )
        .optional()?;
    Ok(row)
}

/// Mark Delivered (idempotent if already Delivered).
pub fn mark_delivered(conn: &Connection, request_id: &[u8]) -> StorageResult<bool> {
    let n = conn.execute(
        "UPDATE activation_outbox SET state = 'Delivered' WHERE activation_request_id = ?1",
        [request_id],
    )?;
    Ok(n > 0)
}

/// List Pending request ids (dispatcher scan).
pub fn list_pending_ids(conn: &Connection) -> StorageResult<Vec<Vec<u8>>> {
    let mut stmt = conn.prepare(
        "SELECT activation_request_id FROM activation_outbox WHERE state = 'Pending' ORDER BY created_utc_ns ASC",
    )?;
    let rows = stmt.query_map([], |r| r.get(0))?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row?);
    }
    Ok(out)
}
