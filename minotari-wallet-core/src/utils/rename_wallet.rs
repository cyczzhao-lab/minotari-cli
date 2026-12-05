use crate::db::{self, WalletDbError, init_db};
use crate::session;
use anyhow::Context;
use rusqlite::Connection;
use std::path::Path;

/// Renames a wallet account in the database and locks its key session.
///
/// # Parameters
///
/// * `database_file` - Path to the SQLite database file
/// * `current_name` - The current friendly name of the account
/// * `new_name` - The desired new friendly name
pub fn rename_wallet(database_file: &Path, current_name: &str, new_name: &str) -> Result<(), anyhow::Error> {
    let pool = init_db(database_file.to_path_buf()).context("Failed to initialize database")?;
    let mut conn = pool.get().context("Failed to get DB connection from pool")?;
    rename_wallet_with_conn(&mut conn, current_name, new_name)
}

/// Like [`rename_wallet`], on an open connection.
pub fn rename_wallet_with_conn(conn: &mut Connection, current_name: &str, new_name: &str) -> Result<(), anyhow::Error> {
    if new_name.trim().is_empty() {
        return Err(WalletDbError::InvalidInput("New account name cannot be empty".to_string()).into());
    }
    // Held through the commit so no unlock can re-store the session from the old row.
    let mut session_changes = session::changes_guard();
    session_changes.record_lock(current_name);
    session_changes.record_lock(new_name);
    // BEGIN IMMEDIATE: the rename reads before it writes; see `delete_wallet_with_conn`.
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;

    let account = db::get_account_by_name(&tx, current_name)?
        .ok_or_else(|| WalletDbError::InvalidInput(format!("Account '{}' not found", current_name)))?;
    db::update_account_name(&tx, current_name, new_name)?;

    tx.commit()?;
    session::remove_session_for(&account);

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{create_account, get_account_by_name};
    use tari_common_types::seeds::cipher_seed::CipherSeed;
    use tari_transaction_components::key_manager::wallet_types::{SeedWordsWallet, WalletType};

    #[test]
    fn rename_wallet_rejects_empty_or_whitespace_target_name() {
        let dir = tempfile::tempdir().expect("tempdir");
        let pool = init_db(dir.path().join("rename.db")).expect("init db");
        let mut conn = pool.get().expect("conn");
        let wallet = WalletType::SeedWords(SeedWordsWallet::construct_new(CipherSeed::random()).expect("wallet"));
        create_account(&conn, "primary", &wallet, "password").expect("account");
        session::unlock(&conn, "primary", "password").expect("unlock");

        for invalid in ["", "   "] {
            let err = rename_wallet_with_conn(&mut conn, "primary", invalid).expect_err("must reject blank name");
            assert!(
                err.downcast_ref::<WalletDbError>()
                    .is_some_and(|e| matches!(e, WalletDbError::InvalidInput(_))),
                "unexpected error: {err:?}"
            );
        }

        assert!(get_account_by_name(&conn, "primary").expect("query").is_some());
        assert!(session::is_unlocked(&conn, "primary").expect("still unlocked"));
        session::lock("primary");
    }
}
