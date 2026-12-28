//! Local persistent actor state. All writers must use the same SQLite authority.
//! An epoch is not a remote lease or an authentication credential.
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use std::{path::Path, time::Duration};

#[derive(Debug)]
pub enum Error {
    Sql(rusqlite::Error),
    Missing,
    StaleEpoch,
    RevisionMismatch,
    Exhausted,
    UnsupportedJournalMode,
}
impl From<rusqlite::Error> for Error {
    fn from(e: rusqlite::Error) -> Self { Self::Sql(e) }
}
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct State {
    pub epoch: i64,
    pub revision: i64,
    pub payload: Vec<u8>,
}

pub struct Store { db: Connection }
impl Store {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let db = Connection::open(path)?;
        db.busy_timeout(Duration::from_secs(5))?;
        let journal: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        if !journal.eq_ignore_ascii_case("wal") { return Err(Error::UnsupportedJournalMode); }
        db.execute_batch("PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS actors (
                actor TEXT PRIMARY KEY NOT NULL,
                epoch INTEGER NOT NULL CHECK(epoch > 0),
                revision INTEGER NOT NULL CHECK(revision >= 0),
                payload BLOB NOT NULL
            ) WITHOUT ROWID;")?;
        Ok(Self { db })
    }
    /// Acquire a new epoch without discarding existing actor state.
    /// Calling this requires an authorized placement decision by the caller.
    pub fn acquire(&mut self, actor: &str) -> Result<State> {
        let tx = self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = read(&tx, actor)?;
        let state = match previous {
            Some(mut state) => {
                state.epoch = state.epoch.checked_add(1).ok_or(Error::Exhausted)?;
                tx.execute("UPDATE actors SET epoch=?1 WHERE actor=?2", params![state.epoch, actor])?;
                state
            }
            None => {
                tx.execute("INSERT INTO actors(actor,epoch,revision,payload) VALUES (?1,1,0,X'')", [actor])?;
                State { epoch: 1, revision: 0, payload: Vec::new() }
            }
        };
        tx.commit()?;
        Ok(state)
    }
    pub fn load(&self, actor: &str) -> Result<Option<State>> { read(&self.db, actor) }

    /// Epoch validation, revision check, and payload replacement share a transaction.
    /// Successful return acknowledges local SQLite durability only.
    pub fn commit(&mut self, actor: &str, epoch: i64, expected_revision: i64, payload: &[u8]) -> Result<i64> {
        let tx = self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let state = read(&tx, actor)?.ok_or(Error::Missing)?;
        if epoch != state.epoch { return Err(Error::StaleEpoch); }
        if expected_revision != state.revision { return Err(Error::RevisionMismatch); }
        let next = state.revision.checked_add(1).ok_or(Error::Exhausted)?;
        let changed = tx.execute(
            "UPDATE actors SET revision=?1,payload=?2 WHERE actor=?3 AND epoch=?4 AND revision=?5",
            params![next, payload, actor, epoch, expected_revision],
        )?;
        if changed != 1 { return Err(Error::RevisionMismatch); }
        tx.commit()?;
        Ok(next)
    }
}
fn read(db: &Connection, actor: &str) -> Result<Option<State>> {
    Ok(db.query_row("SELECT epoch,revision,payload FROM actors WHERE actor=?1", [actor], |r| {
        Ok(State { epoch: r.get(0)?, revision: r.get(1)?, payload: r.get(2)? })
    }).optional()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_and_epoch_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("actor.db");
        let mut a = Store::open(&path).unwrap();
        let state = a.acquire("counter").unwrap();
        assert_eq!(a.commit("counter", state.epoch, state.revision, b"42").unwrap(), 1);
        drop(a);
        let mut b = Store::open(&path).unwrap();
        assert_eq!(b.load("counter").unwrap().unwrap().payload, b"42");
        let next = b.acquire("counter").unwrap();
        assert_eq!(next.epoch, 2);
        assert_eq!(next.revision, 1);
        assert_eq!(next.payload, b"42");
    }

    #[test]
    fn stale_connection_and_duplicate_revision_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("actor.db");
        let mut a = Store::open(&path).unwrap();
        let mut b = Store::open(&path).unwrap();
        let old = a.acquire("x").unwrap();
        let new = b.acquire("x").unwrap();
        assert!(matches!(a.commit("x", old.epoch, 0, b"bad"), Err(Error::StaleEpoch)));
        assert_eq!(b.commit("x", new.epoch, 0, b"good").unwrap(), 1);
        assert!(matches!(b.commit("x", new.epoch, 0, b"bad"), Err(Error::RevisionMismatch)));
        assert_eq!(a.load("x").unwrap().unwrap().payload, b"good");
    }

    #[test]
    fn actors_are_independent_and_missing_commit_does_not_create() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = Store::open(dir.path().join("actor.db")).unwrap();
        assert!(matches!(db.commit("missing", 1, 0, b"x"), Err(Error::Missing)));
        assert!(db.load("missing").unwrap().is_none());
        let a = db.acquire("a").unwrap();
        let b = db.acquire("b").unwrap();
        db.commit("a", a.epoch, a.revision, b"a").unwrap();
        assert!(db.load("b").unwrap().unwrap().payload.is_empty());
        assert_eq!(b.epoch, 1);
    }
}

pub mod cas;
