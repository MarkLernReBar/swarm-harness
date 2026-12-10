//! An append-only SQLite event log. Transactions serialize claim changes across
//! connections. The current lease is derived from its last event, so replay never
//! needs a separately updated claims table.
use anyhow::{Context, Result, bail, ensure};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::ffi::OsString;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS events (
        seq INTEGER PRIMARY KEY,
        run_id TEXT NOT NULL,
        at_ms INTEGER NOT NULL CHECK(at_ms >= 0),
        kind TEXT NOT NULL,
        data TEXT NOT NULL CHECK(json_valid(data))
    );
    CREATE INDEX IF NOT EXISTS run_history ON events(run_id, seq);
    CREATE UNIQUE INDEX IF NOT EXISTS one_start ON events(run_id) WHERE kind = 'run_started';
    CREATE INDEX IF NOT EXISTS task_leases
        ON events(run_id, json_extract(data, '$.task_id'), seq DESC)
        WHERE kind IN ('claim_acquired', 'claim_released', 'claim_expired');
    CREATE TRIGGER IF NOT EXISTS immutable_update BEFORE UPDATE ON events
        BEGIN SELECT RAISE(ABORT, 'events are append-only'); END;
    CREATE TRIGGER IF NOT EXISTS immutable_delete BEFORE DELETE ON events
        BEGIN SELECT RAISE(ABORT, 'events are append-only'); END;
    CREATE TRIGGER IF NOT EXISTS immutable_replace BEFORE INSERT ON events
        WHEN EXISTS(SELECT 1 FROM events WHERE seq = NEW.seq)
          OR (NEW.kind = 'run_started' AND EXISTS(
              SELECT 1 FROM events WHERE run_id = NEW.run_id AND kind = 'run_started'))
        BEGIN SELECT RAISE(ABORT, 'events are append-only'); END;
    CREATE TABLE IF NOT EXISTS writer_keys (
        id INTEGER PRIMARY KEY,
        run_id TEXT NOT NULL UNIQUE
    );";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Event {
    pub seq: i64,
    pub at_ms: u64,
    pub kind: String,
    pub data: Value,
}

pub struct Ledger {
    db: Connection,
    lock_dir: PathBuf,
}

/// The OS releases this lock when the file closes, including on process exit.
/// Lock files stay in place so competing processes always lock the same inode.
#[must_use]
pub struct RunLock {
    _file: File,
}

#[derive(Serialize, Deserialize)]
struct Lease {
    task_id: String,
    owner: String,
    token: i64,
    expires_at_ms: u64,
}

fn clock_ms() -> Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis()
        .try_into()?)
}

fn append_event(db: &Connection, run: &str, kind: &str, at_ms: u64, data: &Value) -> Result<()> {
    db.execute(
        "INSERT INTO events(run_id, at_ms, kind, data) VALUES (?1, ?2, ?3, ?4)",
        params![
            run,
            i64::try_from(at_ms)?,
            kind,
            serde_json::to_string(data)?
        ],
    )?;
    Ok(())
}

fn append_user_events(
    db: &Connection,
    run: &str,
    at_ms: u64,
    events: &[(&str, Value)],
) -> Result<()> {
    for (kind, data) in events {
        match *kind {
            "run_started" | "claim_acquired" | "claim_released" | "claim_expired" => {
                bail!("'{kind}' is reserved for a ledger operation")
            }
            _ => ensure!(!kind.trim().is_empty(), "empty event kind"),
        }
        append_event(db, run, kind, at_ms, data)?;
    }
    Ok(())
}

fn require_run(db: &Connection, run: &str) -> Result<()> {
    let started: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM events WHERE run_id = ?1 AND kind = 'run_started')",
        [run],
        |row| row.get(0),
    )?;
    ensure!(started, "unknown run '{run}'");
    Ok(())
}

fn latest_lease(db: &Connection, run: &str, task: &str) -> Result<Option<(String, Lease)>> {
    let event: Option<(String, String)> = db
        .query_row(
            "SELECT kind, data FROM events
         WHERE run_id = ?1 AND json_extract(data, '$.task_id') = ?2
           AND kind IN ('claim_acquired', 'claim_released', 'claim_expired')
         ORDER BY seq DESC LIMIT 1",
            params![run, task],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    event
        .map(|(kind, data)| Ok((kind, serde_json::from_str(&data)?)))
        .transpose()
}

fn current_lease(
    db: &Connection,
    run: &str,
    task: &str,
    token: i64,
    at_ms: u64,
) -> Result<Option<Lease>> {
    Ok(latest_lease(db, run, task)?
        .filter(|(kind, lease)| {
            kind == "claim_acquired" && lease.token == token && lease.expires_at_ms > at_ms
        })
        .map(|(_, lease)| lease))
}

impl Ledger {
    /// Opens a file-backed ledger. Separate connections can read while another
    /// process appends in WAL mode.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        ensure!(
            path != Path::new(":memory:") && !path.as_os_str().is_empty(),
            "the ledger requires a database file path"
        );
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        let db =
            Connection::open(path).with_context(|| format!("open ledger {}", path.display()))?;
        db.busy_timeout(Duration::from_secs(10))?;
        db.pragma_update(None, "journal_mode", "WAL")?;
        db.pragma_update(None, "synchronous", "FULL")?;
        db.execute_batch(SCHEMA)?;
        let mut lock_dir: OsString = fs::canonicalize(path)?.into_os_string();
        lock_dir.push(".locks");
        Ok(Self {
            db,
            lock_dir: lock_dir.into(),
        })
    }

    /// Exclusive orchestration/review lock for one run. Readers need no lock.
    /// The small SQLite key keeps arbitrary run IDs out of filesystem paths.
    pub fn writer(&self, run: &str) -> Result<RunLock> {
        ensure!(!run.trim().is_empty(), "empty run ID");
        self.db.execute(
            "INSERT INTO writer_keys(run_id) VALUES (?1) ON CONFLICT(run_id) DO NOTHING",
            [run],
        )?;
        let id: i64 = self.db.query_row(
            "SELECT id FROM writer_keys WHERE run_id = ?1",
            [run],
            |row| row.get(0),
        )?;
        fs::create_dir_all(&self.lock_dir)?;
        let file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.lock_dir.join(id.to_string()))?;
        file.try_lock()
            .map_err(|err| anyhow::anyhow!("cannot acquire writer lock for run '{run}': {err}"))?;
        Ok(RunLock { _file: file })
    }

    pub fn start(&self, run: &str, config: &Value) -> Result<()> {
        ensure!(!run.trim().is_empty(), "empty run ID");
        append_event(&self.db, run, "run_started", clock_ms()?, config)
            .with_context(|| format!("start run '{run}' (run IDs must be unique)"))
    }

    pub fn append(&self, run: &str, kind: &str, data: &Value) -> Result<()> {
        self.batch(run, &[(kind, data.clone())])
    }

    /// All events in a batch commit together in the supplied order.
    pub fn batch(&self, run: &str, events: &[(&str, Value)]) -> Result<()> {
        self.batch_releasing(run, events, &[])
    }

    /// Atomically fences open claims on invalidated tasks and records their
    /// replacement plan or review outcome. Call while holding the run writer.
    pub fn batch_releasing(
        &self,
        run: &str,
        events: &[(&str, Value)],
        tasks: &[&str],
    ) -> Result<()> {
        let tx = self.write_transaction()?;
        require_run(&tx, run)?;
        let at_ms = clock_ms()?;
        for &task in tasks {
            if let Some((kind, lease)) = latest_lease(&tx, run, task)?
                && kind == "claim_acquired"
            {
                append_event(
                    &tx,
                    run,
                    "claim_released",
                    at_ms,
                    &serde_json::to_value(lease)?,
                )?;
            }
        }
        append_user_events(&tx, run, at_ms, events)?;
        tx.commit()?;
        Ok(())
    }

    /// Publishes a worker completion and releases its lease in one transaction.
    /// A stale, expired or previously completed claim writes zero events.
    pub fn batch_if_current(
        &self,
        run: &str,
        task: &str,
        token: i64,
        at_ms: u64,
        events: &[(&str, Value)],
    ) -> Result<bool> {
        let tx = self.write_transaction()?;
        require_run(&tx, run)?;
        let Some(lease) = current_lease(&tx, run, task, token, at_ms)? else {
            return Ok(false);
        };
        append_user_events(&tx, run, at_ms, events)?;
        append_event(
            &tx,
            run,
            "claim_released",
            at_ms,
            &serde_json::to_value(lease)?,
        )?;
        tx.commit()?;
        Ok(true)
    }

    fn write_transaction(&self) -> Result<Transaction<'_>> {
        Ok(Transaction::new_unchecked(
            &self.db,
            TransactionBehavior::Immediate,
        )?)
    }

    /// Observe the last appended sequence in this run. The caller must hold the
    /// writer lock to use the sequence for reserving any subsequent event IDs.
    pub fn last_seq(&self, run: &str) -> Result<i64> {
        self.db
            .query_row(
                "SELECT seq FROM events WHERE run_id = ?1 ORDER BY seq DESC LIMIT 1",
                [run],
                |row| row.get(0),
            )
            .with_context(|| format!("read last event for run '{run}'"))
    }

    pub fn events(&self, run: &str) -> Result<Vec<Event>> {
        self.events_after(run, 0)
    }

    pub fn events_after(&self, run: &str, seq: i64) -> Result<Vec<Event>> {
        require_run(&self.db, run)?;
        let mut stmt = self.db.prepare(
            "SELECT seq, at_ms, kind, data FROM events WHERE run_id = ?1 AND seq > ?2 ORDER BY seq",
        )?;
        let mut rows = stmt.query(params![run, seq])?;
        let mut history = Vec::new();
        while let Some(row) = rows.next()? {
            let raw: String = row.get(3)?;
            history.push(Event {
                seq: row.get(0)?,
                at_ms: row.get::<_, i64>(1)?.try_into()?,
                kind: row.get(2)?,
                data: serde_json::from_str(&raw)?,
            });
        }
        Ok(history)
    }

    /// Returns an increasing fencing token for this task, or None while another
    /// unexpired claim is open. All three claim event kinds carry task_id,
    /// owner, token and expires_at_ms. Expiry is recorded on replacement.
    pub fn claim(
        &self,
        run: &str,
        task: &str,
        owner: &str,
        now_ms: u64,
        lease_ms: u64,
    ) -> Result<Option<i64>> {
        ensure!(
            !task.trim().is_empty() && !owner.trim().is_empty(),
            "empty task or owner"
        );
        ensure!(lease_ms > 0, "lease duration must be positive");
        let expires_at_ms = now_ms
            .checked_add(lease_ms)
            .context("lease expiry overflow")?;
        let tx = self.write_transaction()?;
        require_run(&tx, run)?;
        let mut token = 1;
        if let Some((kind, previous)) = latest_lease(&tx, run, task)? {
            if kind == "claim_acquired" {
                if previous.expires_at_ms > now_ms {
                    return Ok(None);
                }
                append_event(
                    &tx,
                    run,
                    "claim_expired",
                    now_ms,
                    &serde_json::to_value(&previous)?,
                )?;
            }
            token = previous
                .token
                .checked_add(1)
                .context("claim token overflow")?;
        }
        let lease = Lease {
            task_id: task.to_owned(),
            owner: owner.to_owned(),
            token,
            expires_at_ms,
        };
        append_event(
            &tx,
            run,
            "claim_acquired",
            now_ms,
            &serde_json::to_value(lease)?,
        )?;
        tx.commit()?;
        Ok(Some(token))
    }

    /// Explicitly relinquishes a claim, including for re-planning. A superseded
    /// or already released token cannot affect another assignment.
    pub fn release(&self, run: &str, task: &str, token: i64) -> Result<bool> {
        let tx = self.write_transaction()?;
        require_run(&tx, run)?;
        let Some((kind, lease)) = latest_lease(&tx, run, task)? else {
            return Ok(false);
        };
        if kind != "claim_acquired" || lease.token != token {
            return Ok(false);
        }
        append_event(
            &tx,
            run,
            "claim_released",
            clock_ms()?,
            &serde_json::to_value(lease)?,
        )?;
        tx.commit()?;
        Ok(true)
    }

    pub fn current(&self, run: &str, task: &str, token: i64, now_ms: u64) -> Result<bool> {
        require_run(&self.db, run)?;
        Ok(current_lease(&self.db, run, task, token, now_ms)?.is_some())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::{Arc, Barrier};

    #[test]
    fn independent_connections_race_for_one_lease_and_fence_old_results() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("runs.db");
        let reader = Ledger::open(&path)?;
        reader.start("r", &json!({}))?;
        let barrier = Arc::new(Barrier::new(8));
        let mut claims = Vec::new();
        for index in 0..8 {
            let contender = Ledger::open(&path)?;
            let barrier = barrier.clone();
            claims.push(std::thread::spawn(move || {
                barrier.wait();
                contender.claim("r", "t", &index.to_string(), 10, 5)
            }));
        }
        let tokens: Vec<_> = claims
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect();
        assert_eq!(tokens.len(), 1);
        let expired = tokens[0];
        assert!(reader.current("r", "t", expired, 14)?);
        assert!(!reader.current("r", "t", expired, 15)?);
        let next = reader.claim("r", "t", "new owner", 15, 5)?.unwrap();
        assert!(next > expired);
        assert!(!reader.release("r", "t", expired)?);
        assert!(reader.current("r", "t", next, 15)?);
        assert!(reader.release("r", "t", next)?);
        assert!(!reader.release("r", "t", next)?);
        let reopened = Ledger::open(&path)?;
        let history = reopened.events("r")?;
        assert_eq!(
            history.iter().map(|e| e.kind.as_str()).collect::<Vec<_>>(),
            [
                "run_started",
                "claim_acquired",
                "claim_expired",
                "claim_acquired",
                "claim_released"
            ]
        );
        Ok(())
    }

    #[test]
    fn batch_rolls_back_and_run_writers_exclude_each_other() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("runs.db");
        let a = Ledger::open(&path)?;
        let b = Ledger::open(&path)?;
        let owner = a.writer("../r")?;
        assert!(b.writer("../r").is_err());
        let _other_run = b.writer("another")?;
        a.start("../r", &json!({"version":1}))?;
        assert!(b.start("../r", &Value::Null).is_err());
        assert!(
            a.batch(
                "../r",
                &[("work", Value::Null), ("claim_acquired", Value::Null)]
            )
            .is_err()
        );
        assert_eq!(b.events("../r")?.len(), 1);
        assert!(
            a.db.execute("UPDATE events SET kind = 'changed'", [])
                .is_err()
        );
        assert!(a.db.execute("DELETE FROM events", []).is_err());
        assert!(
            a.db.execute(
                "INSERT OR REPLACE INTO events(seq, run_id, at_ms, kind, data)
             VALUES (1, 'replacement', 0, 'other', 'null')",
                [],
            )
            .is_err()
        );
        drop(owner);
        let _successor = b.writer("../r")?;
        Ok(())
    }

    #[test]
    fn invalidated_claim_and_review_commit_atomically() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = Ledger::open(dir.path().join("runs.db"))?;
        db.start("r", &Value::Null)?;
        let token = db.claim("r", "t", "worker", 10, 5)?.unwrap();
        let cursor = db.last_seq("r")?;
        assert!(
            db.batch_releasing("r", &[("run_started", Value::Null)], &["t"])
                .is_err()
        );
        assert!(db.current("r", "t", token, 11)?);
        assert!(db.events_after("r", cursor)?.is_empty());
        db.batch_releasing("r", &[("reviewed", Value::Null)], &["t"])?;
        assert!(!db.current("r", "t", token, 11)?);
        let events = db.events_after("r", cursor)?;
        assert_eq!(
            events.iter().map(|e| e.kind.as_str()).collect::<Vec<_>>(),
            ["claim_released", "reviewed"]
        );
        Ok(())
    }

    #[test]
    fn stale_completion_cannot_publish_or_release_the_new_owner() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("runs.db");
        let original = Ledger::open(&path)?;
        let replacement = Ledger::open(&path)?;
        original.start("r", &Value::Null)?;
        let first = original.claim("r", "t", "old", 10, 5)?.unwrap();
        let events = [("output", json!({"source":"worker"}))];
        assert!(original.current("r", "t", first, 14)?);
        assert!(!original.batch_if_current("r", "t", first, 15, &events)?);
        let second = replacement.claim("r", "t", "new", 15, 5)?.unwrap();
        let cursor = replacement.last_seq("r")?;
        assert!(!original.batch_if_current("r", "t", first, 14, &events)?);
        assert!(replacement.current("r", "t", second, 16)?);
        assert!(replacement.events_after("r", cursor)?.is_empty());
        assert!(replacement.batch_if_current("r", "t", second, 16, &events)?);
        assert!(!replacement.batch_if_current("r", "t", second, 16, &events)?);
        let history = original.events_after("r", cursor)?;
        assert_eq!(
            history.iter().map(|e| e.kind.as_str()).collect::<Vec<_>>(),
            ["output", "claim_released"]
        );
        Ok(())
    }
}
