use chrono::NaiveDateTime;
use log::{debug, info};
use rusqlite::{Connection, named_params};
use serde::{Deserialize, Serialize};

use crate::WalletEvent;
use crate::db::error::WalletDbResult;

/// A database row representation of a wallet event.
///
/// This struct is used for deserializing wallet events from the database
/// and serializing them for API responses.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct DbWalletEvent {
    /// Unique identifier for this event
    pub id: i64,
    /// Account this event belongs to
    pub account_id: i64,
    /// The type of event (e.g., "OutputDetected", "TransactionConfirmed")
    pub event_type: String,
    /// Human-readable description of the event
    pub description: String,
    /// JSON data containing event-specific details
    pub data_json: Option<String>,
    /// Timestamp when the event was created
    #[cfg_attr(feature = "utoipa", schema(value_type = String))]
    pub created_at: NaiveDateTime,
}

pub fn insert_wallet_event(conn: &Connection, account_id: i64, event: &WalletEvent) -> WalletDbResult<i64> {
    info!(
        target: "audit",
        account_id = account_id,
        event_type = &*event.event_type.to_key_string();
        "DB: Inserting wallet event"
    );

    let event_type = &event.event_type.to_key_string();
    let description = &event.description;
    let data_json = serde_json::to_value(&event.event_type)?.to_string();

    conn.execute(
        r#"
       INSERT INTO events (account_id, event_type, description, data_json)
         VALUES (:account_id, :event_type, :description, :data_json)
        "#,
        named_params! {
            ":account_id": account_id,
            ":event_type": event_type,
            ":description": description,
            ":data_json": data_json
        },
    )?;

    let event_id = conn.last_insert_rowid();

    Ok(event_id)
}

pub fn get_events_by_account_id(
    conn: &Connection,
    account_id: i64,
    limit: i64,
    offset: i64,
) -> WalletDbResult<Vec<DbWalletEvent>> {
    let limit = limit.max(0);
    let offset = offset.max(0);
    debug!(
        account_id = account_id,
        limit = limit,
        offset = offset;
        "DB: Fetching events with pagination"
    );

    let mut stmt = conn.prepare_cached(
        r#"
        SELECT
            id,
            account_id,
            event_type,
            description,
            data_json,
            created_at
        FROM events
        WHERE account_id = :account_id
        ORDER BY julianday(created_at) DESC, id DESC
        LIMIT :limit OFFSET :offset
        "#,
    )?;

    let rows = stmt.query_map(
        named_params! {
            ":account_id": account_id,
            ":limit": limit,
            ":offset": offset
        },
        |row| {
            let raw_created_at: String = row.get(5)?;
            let created_at = crate::db::sqlite_time::parse(&raw_created_at).ok_or_else(|| {
                rusqlite::Error::FromSqlConversionFailure(
                    5,
                    rusqlite::types::Type::Text,
                    format!("unrecognised timestamp: {raw_created_at}").into(),
                )
            })?;
            Ok(DbWalletEvent {
                id: row.get(0)?,
                account_id: row.get(1)?,
                event_type: row.get(2)?,
                description: row.get(3)?,
                data_json: row.get(4)?,
                created_at,
            })
        },
    )?;

    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::indexing_slicing)]

    use super::*;
    use crate::db::{create_account, get_account_by_name, init_db};
    use crate::models::WalletEventType;
    use tari_common_types::seeds::cipher_seed::CipherSeed;
    use tari_transaction_components::key_manager::wallet_types::{SeedWordsWallet, WalletType};

    #[test]
    fn get_events_parses_timezone_timestamps_orders_chronologically_and_clamps_negative_limits() {
        let dir = tempfile::tempdir().expect("tempdir");
        let pool = init_db(dir.path().join("events.db")).expect("init db");
        let conn = pool.get().expect("conn");
        let wallet = WalletType::SeedWords(SeedWordsWallet::construct_new(CipherSeed::random()).expect("wallet"));
        create_account(&conn, "default", &wallet, "password").expect("account");
        let account = get_account_by_name(&conn, "default").expect("query").expect("exists");

        let e1 = WalletEvent {
            id: 0,
            account_id: account.id,
            event_type: WalletEventType::TransactionConfirmed {
                tx_id: 1u64.into(),
                mined_height: 10,
                confirmation_height: 13,
            },
            description: "older".to_string(),
        };
        let e2 = WalletEvent {
            id: 0,
            account_id: account.id,
            event_type: WalletEventType::TransactionConfirmed {
                tx_id: 2u64.into(),
                mined_height: 11,
                confirmation_height: 14,
            },
            description: "newer".to_string(),
        };
        let id1 = insert_wallet_event(&conn, account.id, &e1).expect("e1");
        let id2 = insert_wallet_event(&conn, account.id, &e2).expect("e2");

        conn.execute(
            "UPDATE events SET created_at = '2026-12-05T04:00:00.250+00:00' WHERE id = ?1",
            [id1],
        )
        .expect("ts1");
        conn.execute(
            "UPDATE events SET created_at = '2026-12-05 09:00:00' WHERE id = ?1",
            [id2],
        )
        .expect("ts2");

        assert!(
            get_events_by_account_id(&conn, account.id, -1, 0)
                .expect("negative limit")
                .is_empty()
        );
        let events = get_events_by_account_id(&conn, account.id, 10, 0).expect("events");
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].id, id2);
        assert_eq!(events[1].id, id1);
    }
}
