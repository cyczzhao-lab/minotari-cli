use log::{debug, warn};
use rusqlite::{Connection, OptionalExtension, named_params};
use serde::Deserialize;
use serde_rusqlite::from_rows;

use crate::db::error::{WalletDbError, WalletDbResult};
use crate::models::ScannedTipBlock;

const RECENT_BLOCKS_TO_KEEP: u64 = 1000;
const OLD_BLOCKS_PRUNING_INTERVAL: u64 = 500;

#[derive(Deserialize)]
struct ScannedTipBlockRow {
    pub id: i64,
    pub account_id: i64,
    pub height: i64,
    pub hash: Vec<u8>,
}

#[derive(Deserialize)]
struct ScannedTipBlockWithTimestampRow {
    pub height: i64,
    pub hash: Vec<u8>,
    pub created_at: String,
}

/// Information about the latest scanned block including timestamp.
#[derive(Debug, Clone)]
pub struct LatestScannedBlock {
    pub height: u64,
    pub hash: Vec<u8>,
    pub scanned_at: String,
}

pub fn get_scanned_tip_blocks_by_account(conn: &Connection, account_id: i64) -> WalletDbResult<Vec<ScannedTipBlock>> {
    let mut stmt = conn.prepare_cached(
        r#"
        SELECT id, account_id, height, hash
        FROM scanned_tip_blocks
        WHERE account_id = :account_id
        ORDER BY height DESC, id DESC
        "#,
    )?;

    let rows = stmt.query(named_params! { ":account_id": account_id })?;
    let result = from_rows::<ScannedTipBlock>(rows).collect::<Result<Vec<_>, _>>()?;

    Ok(result)
}

pub fn get_latest_scanned_tip_block_by_account(
    conn: &Connection,
    account_id: i64,
) -> WalletDbResult<Option<ScannedTipBlock>> {
    let mut stmt = conn.prepare_cached(
        r#"
        SELECT id, account_id, height, hash
        FROM scanned_tip_blocks
        WHERE account_id = :account_id
        ORDER BY height DESC, id DESC
        LIMIT 1
        "#,
    )?;

    let rows = stmt.query(named_params! { ":account_id": account_id })?;
    let row = from_rows::<ScannedTipBlockRow>(rows).next().transpose()?;

    row.map(|r| {
        let height = u64::try_from(r.height)
            .map_err(|_| WalletDbError::Decoding(format!("Negative scanned block height: {}", r.height)))?;
        Ok(ScannedTipBlock {
            id: r.id,
            account_id: r.account_id,
            height,
            hash: r.hash,
        })
    })
    .transpose()
}

/// Retrieves the latest scanned block for an account including the timestamp.
///
/// # Parameters
///
/// * `conn` - Database connection
/// * `account_id` - The account to query
///
/// # Returns
///
/// The latest scanned block with height, hash, and timestamp, or None if no blocks scanned.
pub fn get_latest_scanned_block_with_timestamp(
    conn: &Connection,
    account_id: i64,
) -> WalletDbResult<Option<LatestScannedBlock>> {
    debug!(
        account_id = account_id;
        "DB: Get latest scanned block with timestamp"
    );

    let mut stmt = conn.prepare_cached(
        r#"
        SELECT height, hash, created_at
        FROM scanned_tip_blocks
        WHERE account_id = :account_id
        ORDER BY height DESC, id DESC
        LIMIT 1
        "#,
    )?;

    let rows = stmt.query(named_params! { ":account_id": account_id })?;
    let row = from_rows::<ScannedTipBlockWithTimestampRow>(rows).next().transpose()?;

    row.map(|r| {
        let height = u64::try_from(r.height)
            .map_err(|_| WalletDbError::Decoding(format!("Negative scanned block height: {}", r.height)))?;
        Ok(LatestScannedBlock {
            height,
            hash: r.hash,
            scanned_at: r.created_at,
        })
    })
    .transpose()
}

/// The hash of the scanned block at `height` for the account, if it is still
/// recorded (old blocks are pruned).
pub fn get_scanned_tip_block_hash_at_height(
    conn: &Connection,
    account_id: i64,
    height: u64,
) -> WalletDbResult<Option<Vec<u8>>> {
    let Ok(height) = i64::try_from(height) else {
        return Ok(None);
    };
    let hash = conn
        .query_row(
            "SELECT hash FROM scanned_tip_blocks WHERE account_id = :account_id AND height = :height ORDER BY id DESC LIMIT 1",
            named_params! { ":account_id": account_id, ":height": height },
            |row| row.get(0),
        )
        .optional()?;
    Ok(hash)
}

/// Whether the account has scanned a block at `height`, but none with `hash`.
/// An older database can hold two blocks at one height, so any of them
/// matching counts.
pub fn is_other_block_scanned_at_height(
    conn: &Connection,
    account_id: i64,
    height: u64,
    hash: &[u8],
) -> WalletDbResult<bool> {
    let Ok(height) = i64::try_from(height) else {
        return Ok(false);
    };
    let other: bool = conn.query_row(
        r#"
        SELECT EXISTS (SELECT 1 FROM scanned_tip_blocks WHERE account_id = :account_id AND height = :height)
           AND NOT EXISTS (
               SELECT 1 FROM scanned_tip_blocks WHERE account_id = :account_id AND height = :height AND hash = :hash
           )
        "#,
        named_params! {
            ":account_id": account_id,
            ":height": height,
            ":hash": hash,
        },
        |row| row.get(0),
    )?;
    Ok(other)
}

pub fn insert_scanned_tip_block(conn: &Connection, account_id: i64, height: i64, hash: &[u8]) -> WalletDbResult<()> {
    if height < 0 {
        return Err(WalletDbError::InvalidInput(format!(
            "Scanned block height must be non-negative, got {height}"
        )));
    }
    debug!(
        account_id = account_id,
        height = height;
        "DB: Inserting scanned tip block"
    );

    conn.execute(
        r#"
        INSERT OR IGNORE INTO scanned_tip_blocks (account_id, height, hash)
        VALUES (:account_id, :height, :hash)
        "#,
        named_params! {
            ":account_id": account_id,
            ":height": height,
            ":hash": hash
        },
    )?;

    Ok(())
}

pub fn delete_scanned_tip_blocks_from_height(conn: &Connection, account_id: i64, height: u64) -> WalletDbResult<()> {
    warn!(
        target: "audit",
        account_id = account_id,
        height = height;
        "DB: Deleting scanned tip blocks (Reorg)"
    );
    let Ok(height) = i64::try_from(height) else {
        return Ok(());
    };
    conn.execute(
        r#"
        DELETE FROM scanned_tip_blocks
        WHERE account_id = :account_id AND height >= :height
        "#,
        named_params! {
            ":account_id": account_id,
            ":height": height
        },
    )?;

    Ok(())
}

pub fn prune_scanned_tip_blocks(conn: &Connection, account_id: i64, current_tip_height: u64) -> WalletDbResult<()> {
    debug!(
        account_id = account_id,
        tip = current_tip_height;
        "DB: Pruning scanned tip blocks"
    );

    // Keep the last RECENT_BLOCKS_TO_KEEP blocks
    let min_height_for_recent =
        i64::try_from(current_tip_height.saturating_sub(RECENT_BLOCKS_TO_KEEP)).unwrap_or(i64::MAX);
    let interval = i64::try_from(OLD_BLOCKS_PRUNING_INTERVAL).unwrap_or(i64::MAX);

    // Delete blocks older than min_height_for_recent that are not at the pruning interval
    conn.execute(
        r#"
        DELETE FROM scanned_tip_blocks
        WHERE account_id = :account_id
          AND height < :min_height
          AND height >= 0
          AND (height % :interval != 0)
          AND NOT EXISTS (
              SELECT 1 FROM burn_proofs b
              WHERE b.account_id = scanned_tip_blocks.account_id
                AND b.status = 'pending_merkle'
                AND b.mined_height = scanned_tip_blocks.height
          )
        "#,
        named_params! {
            ":account_id": account_id,
            ":min_height": min_height_for_recent,
            ":interval": interval
        },
    )?;

    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::indexing_slicing)]

    use super::*;
    use crate::db::{WalletDbError, create_account, get_account_by_name, init_db};
    use tari_common_types::seeds::cipher_seed::CipherSeed;
    use tari_transaction_components::key_manager::wallet_types::{SeedWordsWallet, WalletType};

    #[test]
    fn duplicate_height_queries_prefer_latest_recorded_block() {
        let dir = tempfile::tempdir().expect("tempdir");
        let pool = init_db(dir.path().join("tips.db")).expect("init db");
        let conn = pool.get().expect("conn");
        let wallet = WalletType::SeedWords(SeedWordsWallet::construct_new(CipherSeed::random()).expect("wallet"));
        create_account(&conn, "default", &wallet, "password").expect("account");
        let account = get_account_by_name(&conn, "default").expect("query").expect("exists");

        let stale_hash = vec![0x01; 32];
        let canonical_hash = vec![0xAA; 32];
        insert_scanned_tip_block(&conn, account.id, 100, &stale_hash).expect("stale");
        insert_scanned_tip_block(&conn, account.id, 100, &canonical_hash).expect("canonical");

        assert_eq!(
            get_scanned_tip_block_hash_at_height(&conn, account.id, 100).expect("hash at height"),
            Some(canonical_hash.clone())
        );
        assert_eq!(
            get_latest_scanned_tip_block_by_account(&conn, account.id)
                .expect("latest tip")
                .expect("present")
                .hash,
            canonical_hash
        );
        assert_eq!(
            get_latest_scanned_block_with_timestamp(&conn, account.id)
                .expect("latest with timestamp")
                .expect("present")
                .hash,
            canonical_hash
        );
        let blocks = get_scanned_tip_blocks_by_account(&conn, account.id).expect("all blocks");
        assert_eq!(blocks.len(), 2);
        assert_eq!(blocks[0].hash, canonical_hash);
        assert_eq!(blocks[1].hash, stale_hash);
    }

    #[test]
    fn height_bounds_reject_negative_inserts_and_prevent_u64_wraparound_deletes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let pool = init_db(dir.path().join("bounds.db")).expect("init db");
        let conn = pool.get().expect("conn");
        let wallet = WalletType::SeedWords(SeedWordsWallet::construct_new(CipherSeed::random()).expect("wallet"));
        create_account(&conn, "default", &wallet, "password").expect("account");
        let account = get_account_by_name(&conn, "default").expect("query").expect("exists");

        assert!(matches!(
            insert_scanned_tip_block(&conn, account.id, -1, &[0x11; 32]),
            Err(WalletDbError::InvalidInput(_))
        ));

        insert_scanned_tip_block(&conn, account.id, 100, &[0x22; 32]).expect("valid tip");
        let wrapped_height = (i64::MAX as u64).saturating_add(1);
        assert_eq!(
            get_scanned_tip_block_hash_at_height(&conn, account.id, wrapped_height).expect("overflow height"),
            None
        );
        delete_scanned_tip_blocks_from_height(&conn, account.id, wrapped_height).expect("delete above i64::MAX");
        assert_eq!(
            get_scanned_tip_block_hash_at_height(&conn, account.id, 100).expect("tip preserved"),
            Some(vec![0x22; 32])
        );
    }
}
