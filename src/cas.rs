//! Local durable conditional object-store authority; never share SQLite over an
//! unsupported network filesystem. No delete API: versions cannot regress.
use atto_object_store::{Condition, Error, Object, ObjectStore, Version};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use std::{path::Path, time::Duration};
const MAX_KEY: usize = 1024;
const MAX_PAYLOAD: usize = 16 * 1024 * 1024;
pub struct SqliteCas {
    db: Connection,
    scope: String,
}
fn sql(_: rusqlite::Error) -> Error {
    Error::Backend("SQLite conditional authority failed".into())
}
fn validate(key: &str) -> Result<(), Error> {
    if key.is_empty() || key.len() > MAX_KEY || key.contains('\0') {
        Err(Error::Backend("invalid object key".into()))
    } else {
        Ok(())
    }
}
fn token(scope: &str, key: &str, revision: i64) -> Version {
    Version(format!("{scope}:{}:{key}:{revision}", key.len()))
}
fn read(db: &Connection, key: &str) -> Result<Option<(i64, Vec<u8>)>, Error> {
    db.query_row(
        "SELECT revision,payload FROM cas_objects WHERE key=?1",
        [key],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .optional()
    .map_err(sql)
}
impl SqliteCas {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        let db = Connection::open(path).map_err(sql)?;
        db.busy_timeout(Duration::from_secs(5)).map_err(sql)?;
        let mode: String = db
            .query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))
            .map_err(sql)?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(Error::Backend("WAL required".into()));
        }
        db.execute_batch("PRAGMA synchronous=FULL;
          CREATE TABLE IF NOT EXISTS cas_meta(id INTEGER PRIMARY KEY CHECK(id=1),scope TEXT NOT NULL);
          INSERT OR IGNORE INTO cas_meta(id,scope) VALUES(1,lower(hex(randomblob(16))));
          CREATE TABLE IF NOT EXISTS cas_objects(key TEXT PRIMARY KEY,revision INTEGER NOT NULL CHECK(revision>0),payload BLOB NOT NULL CHECK(length(payload)<=16777216));").map_err(sql)?;
        let scope = db
            .query_row("SELECT scope FROM cas_meta WHERE id=1", [], |r| r.get(0))
            .map_err(sql)?;
        Ok(Self { db, scope })
    }
}
impl ObjectStore for SqliteCas {
    fn get(&self, key: &str) -> Result<Option<Object>, Error> {
        validate(key)?;
        Ok(read(&self.db, key)?.map(|(revision, bytes)| Object {
            version: token(&self.scope, key, revision),
            bytes,
        }))
    }
    fn put(&mut self, key: &str, bytes: Vec<u8>, condition: Condition) -> Result<Version, Error> {
        validate(key)?;
        if bytes.len() > MAX_PAYLOAD {
            return Err(Error::Backend("object exceeds local limit".into()));
        }
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql)?;
        let current: Option<i64> = tx
            .query_row(
                "SELECT revision FROM cas_objects WHERE key=?1",
                [key],
                |r| r.get(0),
            )
            .optional()
            .map_err(sql)?;
        let revision = match (current, condition) {
            (None, Condition::Absent) => 1,
            (Some(r), Condition::Match(v)) if v == token(&self.scope, key, r) => {
                r.checked_add(1).ok_or(Error::Exhausted)?
            }
            _ => return Err(Error::PreconditionFailed),
        };
        tx.execute("INSERT INTO cas_objects(key,revision,payload) VALUES(?1,?2,?3) ON CONFLICT(key) DO UPDATE SET revision=excluded.revision,payload=excluded.payload",params![key,revision,bytes]).map_err(sql)?;
        tx.commit().map_err(|_| {
            Error::Backend("SQLite commit outcome uncertain; reread authority".into())
        })?;
        Ok(token(&self.scope, key, revision))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn competing_connections_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cas.db");
        let mut a = SqliteCas::open(&path).unwrap();
        let mut b = SqliteCas::open(&path).unwrap();
        let v1 = a.put("actor", vec![1], Condition::Absent).unwrap();
        assert_eq!(
            b.put("actor", vec![2], Condition::Absent),
            Err(Error::PreconditionFailed)
        );
        let v2 = b
            .put("actor", vec![2], Condition::Match(v1.clone()))
            .unwrap();
        assert_eq!(
            a.put("actor", vec![3], Condition::Match(v1)),
            Err(Error::PreconditionFailed)
        );
        drop(a);
        drop(b);
        let mut c = SqliteCas::open(&path).unwrap();
        assert_eq!(c.get("actor").unwrap().unwrap().version, v2.clone());
        let v3 = c
            .put("actor", vec![1], Condition::Match(v2.clone()))
            .unwrap();
        assert_ne!(v2, v3);
        assert_eq!(
            c.put("other", vec![], Condition::Match(v3)),
            Err(Error::PreconditionFailed)
        );
    }
    #[test]
    fn competing_threads_have_one_winner() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cas.db");
        let mut db = SqliteCas::open(&path).unwrap();
        let v = db.put("a", vec![0], Condition::Absent).unwrap();
        let mut a = SqliteCas::open(&path).unwrap();
        let mut b = SqliteCas::open(&path).unwrap();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let other = barrier.clone();
        let vv = v.clone();
        let t = std::thread::spawn(move || {
            other.wait();
            a.put("a", vec![1], Condition::Match(vv))
        });
        barrier.wait();
        let y = b.put("a", vec![2], Condition::Match(v));
        let x = t.join().unwrap();
        assert_eq!(usize::from(x.is_ok()) + usize::from(y.is_ok()), 1);
        assert!(
            matches!(x, Err(Error::PreconditionFailed))
                || matches!(y, Err(Error::PreconditionFailed))
        );
    }
}
