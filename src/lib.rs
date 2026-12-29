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
    InvalidMessage,
    MessageIdReuse,
    Retired,
}
impl From<rusqlite::Error> for Error {
    fn from(e: rusqlite::Error) -> Self {
        Self::Sql(e)
    }
}
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct State {
    pub epoch: i64,
    pub revision: i64,
    pub payload: Vec<u8>,
}

pub struct Store {
    db: Connection,
}
impl Store {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let db = Connection::open(path)?;
        db.busy_timeout(Duration::from_secs(5))?;
        let journal: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        if !journal.eq_ignore_ascii_case("wal") {
            return Err(Error::UnsupportedJournalMode);
        }
        db.execute_batch("PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS actors (
                actor TEXT PRIMARY KEY NOT NULL,
                epoch INTEGER NOT NULL CHECK(epoch > 0),
                revision INTEGER NOT NULL CHECK(revision >= 0),
                payload BLOB NOT NULL
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS actor_retirements(actor TEXT PRIMARY KEY, destination TEXT NOT NULL, epoch INTEGER NOT NULL) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS actor_inbox (
                actor TEXT NOT NULL, message TEXT NOT NULL, input BLOB NOT NULL,
                revision INTEGER NOT NULL CHECK(revision > 0), PRIMARY KEY(actor,message)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS actor_outbox (
                actor TEXT NOT NULL, message TEXT NOT NULL, payload BLOB NOT NULL,
                revision INTEGER NOT NULL CHECK(revision > 0),
                delivered INTEGER NOT NULL DEFAULT 0 CHECK(delivered IN (0,1)), PRIMARY KEY(actor,message)
            ) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS actor_outbox_pending ON actor_outbox(actor,revision,message) WHERE delivered=0;")?;
        Ok(Self { db })
    }
    /// Acquire a new epoch without discarding existing actor state.
    /// Calling this requires an authorized placement decision by the caller.
    pub fn acquire(&mut self, actor: &str) -> Result<State> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = read(&tx, actor)?;
        let state = match previous {
            Some(mut state) => {
                state.epoch = state.epoch.checked_add(1).ok_or(Error::Exhausted)?;
                tx.execute(
                    "UPDATE actors SET epoch=?1 WHERE actor=?2",
                    params![state.epoch, actor],
                )?;
                state
            }
            None => {
                tx.execute(
                    "INSERT INTO actors(actor,epoch,revision,payload) VALUES (?1,1,0,X'')",
                    [actor],
                )?;
                State {
                    epoch: 1,
                    revision: 0,
                    payload: Vec::new(),
                }
            }
        };
        tx.commit()?;
        Ok(state)
    }
    pub fn load(&self, actor: &str) -> Result<Option<State>> {
        read(&self.db, actor)
    }

    /// Epoch validation, revision check, and payload replacement share a transaction.
    /// Successful return acknowledges local SQLite durability only.
    pub fn commit(
        &mut self,
        actor: &str,
        epoch: i64,
        expected_revision: i64,
        payload: &[u8],
    ) -> Result<i64> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let state = read(&tx, actor)?.ok_or(Error::Missing)?;
        if epoch != state.epoch {
            return Err(Error::StaleEpoch);
        }
        if expected_revision != state.revision {
            return Err(Error::RevisionMismatch);
        }
        let next = state.revision.checked_add(1).ok_or(Error::Exhausted)?;
        let changed = tx.execute(
            "UPDATE actors SET revision=?1,payload=?2 WHERE actor=?3 AND epoch=?4 AND revision=?5",
            params![next, payload, actor, epoch, expected_revision],
        )?;
        if changed != 1 {
            return Err(Error::RevisionMismatch);
        }
        tx.commit()?;
        Ok(next)
    }
}
fn read(db: &Connection, actor: &str) -> Result<Option<State>> {
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM actor_retirements WHERE actor=?1)",
        [actor],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(Error::Retired);
    }
    read_snapshot(db, actor)
}
fn read_snapshot(db: &Connection, actor: &str) -> Result<Option<State>> {
    Ok(db
        .query_row(
            "SELECT epoch,revision,payload FROM actors WHERE actor=?1",
            [actor],
            |r| {
                Ok(State {
                    epoch: r.get(0)?,
                    revision: r.get(1)?,
                    payload: r.get(2)?,
                })
            },
        )
        .optional()?)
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
        assert_eq!(
            a.commit("counter", state.epoch, state.revision, b"42")
                .unwrap(),
            1
        );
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
        assert!(matches!(
            a.commit("x", old.epoch, 0, b"bad"),
            Err(Error::StaleEpoch)
        ));
        assert_eq!(b.commit("x", new.epoch, 0, b"good").unwrap(), 1);
        assert!(matches!(
            b.commit("x", new.epoch, 0, b"bad"),
            Err(Error::RevisionMismatch)
        ));
        assert_eq!(a.load("x").unwrap().unwrap().payload, b"good");
    }

    #[test]
    fn actors_are_independent_and_missing_commit_does_not_create() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = Store::open(dir.path().join("actor.db")).unwrap();
        assert!(matches!(
            db.commit("missing", 1, 0, b"x"),
            Err(Error::Missing)
        ));
        assert!(db.load("missing").unwrap().is_none());
        let a = db.acquire("a").unwrap();
        let b = db.acquire("b").unwrap();
        db.commit("a", a.epoch, a.revision, b"a").unwrap();
        assert!(db.load("b").unwrap().unwrap().payload.is_empty());
        assert_eq!(b.epoch, 1);
    }
}

pub mod cas;

pub mod messaging {
    //! One SQLite transaction covers epoch, actor state, receipt and outbox.
    //! External delivery is at-least-once; downstream must deduplicate.
    use super::*;
    const MAX_ID: usize = 256;
    const MAX_BYTES: usize = 1024 * 1024;
    const MAX_BATCH: u32 = 64;
    #[derive(Debug, PartialEq, Eq)]
    pub enum Receipt {
        Applied(i64),
        Duplicate(i64),
    }
    #[derive(Debug, PartialEq, Eq)]
    pub struct Delivery {
        pub message: String,
        pub revision: i64,
        pub payload: Vec<u8>,
    }
    fn id(value: &str) -> bool {
        !value.is_empty() && value.len() <= MAX_ID && !value.contains('\0')
    }
    impl Store {
        /// An old epoch cannot apply or replay a message, even if the ID exists.
        /// Replaying the same input under the current epoch returns original receipt.
        #[allow(clippy::too_many_arguments)]
        pub fn apply_message(
            &mut self,
            actor: &str,
            epoch: i64,
            expected: i64,
            message: &str,
            input: &[u8],
            next_state: &[u8],
            outgoing: &[u8],
        ) -> Result<Receipt> {
            if !id(actor)
                || !id(message)
                || expected < 0
                || [input.len(), next_state.len(), outgoing.len()]
                    .iter()
                    .any(|n| *n > MAX_BYTES)
            {
                return Err(Error::InvalidMessage);
            }
            let tx = self
                .db
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let state = read(&tx, actor)?.ok_or(Error::Missing)?;
            if state.epoch != epoch {
                return Err(Error::StaleEpoch);
            }
            let prior: Option<(Vec<u8>, i64)> = tx
                .query_row(
                    "SELECT input,revision FROM actor_inbox WHERE actor=?1 AND message=?2",
                    params![actor, message],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            if let Some((original, revision)) = prior {
                if original != input {
                    return Err(Error::MessageIdReuse);
                }
                return Ok(Receipt::Duplicate(revision));
            }
            if state.revision != expected {
                return Err(Error::RevisionMismatch);
            }
            let next = expected.checked_add(1).ok_or(Error::Exhausted)?;
            let n = tx.execute("UPDATE actors SET revision=?1,payload=?2 WHERE actor=?3 AND epoch=?4 AND revision=?5",
                params![next,next_state,actor,epoch,expected])?;
            if n != 1 {
                return Err(Error::RevisionMismatch);
            }
            tx.execute(
                "INSERT INTO actor_inbox(actor,message,input,revision) VALUES(?1,?2,?3,?4)",
                params![actor, message, input, next],
            )?;
            tx.execute(
                "INSERT INTO actor_outbox(actor,message,payload,revision) VALUES(?1,?2,?3,?4)",
                params![actor, message, outgoing, next],
            )?;
            tx.commit()?;
            Ok(Receipt::Applied(next))
        }
        /// This is a snapshot, not a transfer of ownership. A sender can be fenced
        /// immediately after returning; external recipients still need deduplication.
        pub fn pending_messages(
            &mut self,
            actor: &str,
            epoch: i64,
            limit: u32,
        ) -> Result<Vec<Delivery>> {
            if !id(actor) || limit == 0 || limit > MAX_BATCH {
                return Err(Error::InvalidMessage);
            }
            let tx = self.db.transaction()?;
            let state = read(&tx, actor)?.ok_or(Error::Missing)?;
            if state.epoch != epoch {
                return Err(Error::StaleEpoch);
            }
            let result = {
                let mut stmt = tx.prepare("SELECT message,revision,payload FROM actor_outbox WHERE actor=?1 AND delivered=0 ORDER BY revision,message LIMIT ?2")?;
                let rows = stmt.query_map(params![actor, limit], |r| {
                    Ok(Delivery {
                        message: r.get(0)?,
                        revision: r.get(1)?,
                        payload: r.get(2)?,
                    })
                })?;
                rows.collect::<std::result::Result<Vec<_>, _>>()?
            };
            tx.commit()?;
            Ok(result)
        }
        /// Only the current owner can acknowledge a known message after downstream confirmation.
        pub fn acknowledge_message(
            &mut self,
            actor: &str,
            epoch: i64,
            message: &str,
        ) -> Result<()> {
            if !id(actor) || !id(message) {
                return Err(Error::InvalidMessage);
            }
            let tx = self
                .db
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let state = read(&tx, actor)?.ok_or(Error::Missing)?;
            if state.epoch != epoch {
                return Err(Error::StaleEpoch);
            }
            if tx.execute(
                "UPDATE actor_outbox SET delivered=1 WHERE actor=?1 AND message=?2",
                params![actor, message],
            )? != 1
            {
                return Err(Error::Missing);
            }
            tx.commit()?;
            Ok(())
        }
    }
    #[cfg(test)]
    mod tests {
        use super::*;
        #[test]
        fn handoff_and_restart_preserve_receipt_and_pending_effect() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("actor.db");
            let mut old = Store::open(&path).unwrap();
            let a = old.acquire("a").unwrap();
            assert_eq!(
                old.apply_message("a", a.epoch, 0, "m", b"in", b"state", b"out")
                    .unwrap(),
                Receipt::Applied(1)
            );
            let mut new = Store::open(&path).unwrap();
            let b = new.acquire("a").unwrap();
            assert!(matches!(
                old.apply_message("a", a.epoch, 0, "m", b"in", b"x", b"x"),
                Err(Error::StaleEpoch)
            ));
            assert!(matches!(
                old.acknowledge_message("a", a.epoch, "m"),
                Err(Error::StaleEpoch)
            ));
            assert!(matches!(
                old.pending_messages("a", a.epoch, 1),
                Err(Error::StaleEpoch)
            ));
            drop(new);
            let mut new = Store::open(&path).unwrap();
            assert_eq!(
                new.apply_message("a", b.epoch, 0, "m", b"in", b"x", b"x")
                    .unwrap(),
                Receipt::Duplicate(1)
            );
            assert!(matches!(
                new.apply_message("a", b.epoch, 1, "m", b"bad", b"x", b"x"),
                Err(Error::MessageIdReuse)
            ));
            assert!(matches!(
                new.apply_message("a", b.epoch, 0, "n", b"in", b"x", b"x"),
                Err(Error::RevisionMismatch)
            ));
            assert_eq!(new.load("a").unwrap().unwrap().payload, b"state");
            assert_eq!(
                new.pending_messages("a", b.epoch, 1).unwrap(),
                vec![Delivery {
                    message: "m".into(),
                    revision: 1,
                    payload: b"out".to_vec()
                }]
            );
            new.acknowledge_message("a", b.epoch, "m").unwrap();
            new.acknowledge_message("a", b.epoch, "m").unwrap();
            assert!(new.pending_messages("a", b.epoch, 1).unwrap().is_empty());
            assert!(matches!(
                new.acknowledge_message("a", b.epoch, "n"),
                Err(Error::Missing)
            ));
        }
        #[test]
        fn simultaneous_duplicate_has_one_effect() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("actor.db");
            let mut a = Store::open(&path).unwrap();
            let epoch = a.acquire("a").unwrap().epoch;
            let mut b = Store::open(&path).unwrap();
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
            let other = barrier.clone();
            let t = std::thread::spawn(move || {
                other.wait();
                a.apply_message("a", epoch, 0, "m", b"in", b"state", b"out")
                    .unwrap()
            });
            barrier.wait();
            let second = b
                .apply_message("a", epoch, 0, "m", b"in", b"state", b"out")
                .unwrap();
            let first = t.join().unwrap();
            assert!(matches!(
                (first, second),
                (Receipt::Applied(1), Receipt::Duplicate(1))
                    | (Receipt::Duplicate(1), Receipt::Applied(1))
            ));
            assert_eq!(b.pending_messages("a", epoch, 64).unwrap().len(), 1);
            assert!(matches!(
                b.pending_messages("a", epoch, 65),
                Err(Error::InvalidMessage)
            ));
        }
        #[test]
        fn failed_outbox_insert_rolls_back_state_and_receipt() {
            let dir = tempfile::tempdir().unwrap();
            let mut a = Store::open(dir.path().join("actor.db")).unwrap();
            let epoch = a.acquire("a").unwrap().epoch;
            a.db.execute_batch("CREATE TRIGGER reject_outbox BEFORE INSERT ON actor_outbox BEGIN SELECT RAISE(ABORT,'fault'); END;").unwrap();
            assert!(matches!(
                a.apply_message("a", epoch, 0, "m", b"in", b"state", b"out"),
                Err(Error::Sql(_))
            ));
            assert_eq!(a.load("a").unwrap().unwrap().revision, 0);
            a.db.execute_batch("DROP TRIGGER reject_outbox;").unwrap();
            assert_eq!(
                a.apply_message("a", epoch, 0, "m", b"in", b"state", b"out")
                    .unwrap(),
                Receipt::Applied(1)
            );
        }
    }
}

pub mod branches;
pub mod snapshot;
