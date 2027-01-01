use std::{fs, path::Path};

use anyhow::{Context, Result, anyhow, ensure};
use rusqlite::{Connection, OpenFlags, Row, limits::Limit, types::ValueRef};

use super::{Candidate, INVALID, LIMIT, MAGNET, MAX_JOBS, Settings, Snapshot, decode};

const DATABASE: &str = "Не удалось прочитать базу qBittorrent. Проверьте копию профиля";

pub(super) fn scan(snapshot: &mut Snapshot<'_>, profile: &Path) -> Result<Vec<Candidate>> {
    // Never let SQLite open the original, create locks there, or replay
    // uncommitted changes. A closed client must have checkpointed the WAL.
    for name in ["torrents.db-wal", "torrents.db-journal", "torrents.db-shm"] {
        ensure!(
            snapshot.probe(&profile.join(name))?.unwrap_or_default() == 0,
            crate::i18n::text("База qBittorrent ещё открыта. Закройте клиент и повторите поиск")
        );
    }
    let bytes = snapshot.read(&profile.join("torrents.db"), 256 * 1024 * 1024)?;
    ensure!(
        bytes.starts_with(b"SQLite format 3\0"),
        crate::i18n::text(DATABASE)
    );
    let temp = tempfile::tempdir().context(crate::i18n::text(DATABASE))?;
    let path = temp.path().join("copy.db");
    fs::write(&path, bytes).context(crate::i18n::text(DATABASE))?;
    snapshot.running()?;
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .context(crate::i18n::text(DATABASE))?;
    db.execute_batch("PRAGMA trusted_schema=OFF; PRAGMA query_only=ON; PRAGMA temp_store=MEMORY;")
        .context(crate::i18n::text(DATABASE))?;
    db.set_limit(Limit::SQLITE_LIMIT_LENGTH, 12 * 1024 * 1024)
        .context(crate::i18n::text(DATABASE))?;
    let tables: i64 = db
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name IN ('meta','torrents')
         AND type='table' AND upper(sql) LIKE 'CREATE TABLE %'",
            [],
            |row| row.get(0),
        )
        .context(crate::i18n::text(DATABASE))?;
    ensure!(tables == 2, crate::i18n::text(DATABASE));
    let version: i64 = db
        .query_row("SELECT value FROM meta WHERE name = 'version'", [], |row| {
            row.get(0)
        })
        .context(crate::i18n::text(DATABASE))?;
    // v2 (qBittorrent 4.4.5) through v11 keep all selected columns.
    // v1 predates download_path. Never upgrade or guess an unknown schema.
    ensure!(
        (2..=11).contains(&version),
        crate::i18n::text("Неподдерживаемая версия базы qBittorrent")
    );
    let mut statement = db
        .prepare(
            "SELECT torrent_id, metadata, libtorrent_resume_data, stopped,
                content_layout, target_save_path, download_path FROM torrents",
        )
        .context(crate::i18n::text(DATABASE))?;
    let mut rows = statement.query([]).context(crate::i18n::text(DATABASE))?;
    let mut results = Vec::new();
    while let Some(row) = rows.next().context(crate::i18n::text(DATABASE))? {
        snapshot.running()?;
        ensure!(results.len() < MAX_JOBS, crate::i18n::text(LIMIT));
        results.push(Candidate::read(results.len(), |item| load(item, row)));
    }
    Ok(results)
}

fn load(item: &mut Candidate, row: &Row<'_>) -> Result<()> {
    let id = row
        .get_ref(0)
        .context(crate::i18n::text(INVALID))?
        .as_bytes()
        .map_err(|_| anyhow!(crate::i18n::text(INVALID)))?;
    item.metadata = match row.get_ref(1).context(crate::i18n::text(INVALID))? {
        ValueRef::Blob(bytes) if !bytes.is_empty() => bytes.to_vec(),
        ValueRef::Null | ValueRef::Blob(_) => anyhow::bail!(crate::i18n::text(MAGNET)),
        _ => anyhow::bail!(crate::i18n::text(INVALID)),
    };
    let resume = row
        .get_ref(2)
        .context(crate::i18n::text(INVALID))?
        .as_blob()
        .map_err(|_| anyhow!(crate::i18n::text(INVALID)))?;
    let stopped: i64 = row.get(3).context(crate::i18n::text(INVALID))?;
    ensure!(matches!(stopped, 0 | 1), crate::i18n::text(INVALID));
    let layout: String = row.get(4).context(crate::i18n::text(INVALID))?;
    let target: Option<String> = row.get(5).context(crate::i18n::text(INVALID))?;
    let temporary: Option<String> = row.get(6).context(crate::i18n::text(INVALID))?;
    let settings = Settings {
        layout: &layout,
        stopped: stopped == 1,
        target: target.as_deref(),
        temporary: temporary.as_deref(),
    };
    decode(item, id, resume, Some(settings))
}
