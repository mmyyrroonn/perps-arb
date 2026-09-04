//! SQLite open + migration application (WAL + `001_init.sql`).

use std::path::Path;

use rusqlite::Connection;

use crate::error::{StorageError, StorageResult};

/// Embedded schema migration (tables + WAL pragma).
pub const MIGRATION_001: &str = include_str!("../../migrations/001_init.sql");

/// Open a SQLite database at `path`, create parent dirs, apply init schema if needed.
pub fn open_connection(path: &Path) -> StorageResult<Connection> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|e| StorageError::io(parent, e))?;
        }
    }

    let conn = Connection::open(path)?;
    // WAL mode first (also present in migration; safe to re-run).
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    apply_init_if_needed(&conn)?;
    Ok(conn)
}

fn apply_init_if_needed(conn: &Connection) -> StorageResult<()> {
    let exists: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'derived_events'",
        [],
        |row| row.get(0),
    )?;
    if exists == 0 {
        // Full migration including PRAGMA journal_mode=WAL.
        conn.execute_batch(MIGRATION_001)?;
    }
    Ok(())
}

/// True when all M0 tables exist.
pub fn tables_ready(conn: &Connection) -> StorageResult<bool> {
    let required = [
        "derived_events",
        "derived_batches",
        "derived_checkpoint",
        "activation_outbox",
        "ingress_idempotency",
    ];
    for name in required {
        let n: i64 = conn.query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
            [name],
            |row| row.get(0),
        )?;
        if n == 0 {
            return Ok(false);
        }
    }
    Ok(true)
}
