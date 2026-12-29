//! Local sandbox branches of application payloads. Never copy an actor's
//! identity, outbox, credentials or permission to dispatch effects. Use one
//! database per trust domain. Only for payloads the caller has approved for forks.
use super::*;
const BLOCK: usize = 65536;
const LIMIT: usize = 16 * 1024 * 1024;
fn valid(id: &str) -> bool {
    !id.is_empty() && id.len() <= 128 && !id.contains('\0')
}
fn init(tx: &Connection) -> Result<()> {
    tx.execute_batch("CREATE TABLE IF NOT EXISTS sandbox_roots(name TEXT PRIMARY KEY NOT NULL,revision INTEGER NOT NULL,retired INTEGER NOT NULL DEFAULT 0);
 CREATE TABLE IF NOT EXISTS sandbox_blocks(id INTEGER PRIMARY KEY,bytes BLOB UNIQUE NOT NULL);
 CREATE TABLE IF NOT EXISTS sandbox_refs(name TEXT NOT NULL,slot INTEGER NOT NULL,block INTEGER NOT NULL,PRIMARY KEY(name,slot)) WITHOUT ROWID;
 CREATE INDEX IF NOT EXISTS sandbox_block_refs ON sandbox_refs(block);")?;
    Ok(())
}
fn reserve(tx: &Connection, name: &str) -> Result<()> {
    if !valid(name) {
        return Err(Error::InvalidMessage);
    }
    if tx.execute(
        "INSERT OR IGNORE INTO sandbox_roots(name,revision) VALUES(?1,1)",
        [name],
    )? != 1
    {
        return Err(Error::RevisionMismatch);
    }
    Ok(())
}
fn block(tx: &Connection, name: &str, slot: i64, bytes: &[u8]) -> Result<()> {
    tx.execute(
        "INSERT OR IGNORE INTO sandbox_blocks(bytes) VALUES(?1)",
        [bytes],
    )?;
    let changed=tx.execute("INSERT OR REPLACE INTO sandbox_refs(name,slot,block) SELECT ?1,?2,id FROM sandbox_blocks WHERE bytes=?3",params![name,slot,bytes])?;
    if changed != 1 {
        return Err(Error::Missing);
    }
    Ok(())
}
fn revision(tx: &Connection, name: &str) -> Result<i64> {
    tx.query_row(
        "SELECT revision FROM sandbox_roots WHERE name=?1 AND retired=0",
        [name],
        |r| r.get(0),
    )
    .optional()?
    .ok_or(Error::Missing)
}
impl Store {
    /// Capture one consistent application payload. The actor remains live.
    pub fn fork_payload(&mut self, actor: &str, epoch: i64, name: &str) -> Result<()> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        init(&tx)?;
        let state = read(&tx, actor)?.ok_or(Error::Missing)?;
        if state.epoch != epoch {
            return Err(Error::StaleEpoch);
        }
        if state.payload.len() > LIMIT {
            return Err(Error::InvalidMessage);
        }
        reserve(&tx, name)?;
        for (i, part) in state.payload.chunks(BLOCK).enumerate() {
            block(&tx, name, i as i64, part)?;
        }
        tx.commit()?;
        Ok(())
    }
    /// Copy only references, preserving the source generation.
    pub fn fork_branch(&mut self, source: &str, expected: i64, name: &str) -> Result<()> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        init(&tx)?;
        if revision(&tx, source)? != expected {
            return Err(Error::RevisionMismatch);
        }
        reserve(&tx, name)?;
        tx.execute("INSERT INTO sandbox_refs(name,slot,block) SELECT ?1,slot,block FROM sandbox_refs WHERE name=?2",params![name,source])?;
        tx.commit()?;
        Ok(())
    }
    pub fn branch_payload(&mut self, name: &str) -> Result<(i64, Vec<u8>)> {
        let tx = self.db.transaction()?;
        init(&tx)?;
        let rev = revision(&tx, name)?;
        let mut bytes = Vec::new();
        {
            let mut stmt=tx.prepare("SELECT r.slot,b.bytes FROM sandbox_refs r LEFT JOIN sandbox_blocks b ON b.id=r.block WHERE r.name=?1 ORDER BY r.slot")?;
            let mut rows = stmt.query([name])?;
            while let Some(row) = rows.next()? {
                let slot: i64 = row.get(0)?;
                let part: Vec<u8> = row.get(1)?;
                if slot < 0
                    || slot as usize != bytes.len() / BLOCK
                    || !bytes.len().is_multiple_of(BLOCK)
                    || part.is_empty()
                    || part.len() > BLOCK
                    || bytes.len() + part.len() > LIMIT
                {
                    return Err(Error::InvalidMessage);
                }
                bytes.extend_from_slice(&part);
            }
        }
        tx.commit()?;
        Ok((rev, bytes))
    }
    /// Fixed-length patch. A stale revision or out-of-range patch rolls back
    /// every touched block. A branch cannot be activated as a live actor.
    pub fn patch_branch(
        &mut self,
        name: &str,
        expected: i64,
        offset: usize,
        patch: &[u8],
    ) -> Result<i64> {
        if patch.is_empty()
            || offset
                .checked_add(patch.len())
                .is_none_or(|end| end > LIMIT)
        {
            return Err(Error::InvalidMessage);
        }
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        init(&tx)?;
        if revision(&tx, name)? != expected {
            return Err(Error::RevisionMismatch);
        }
        let next = expected.checked_add(1).ok_or(Error::Exhausted)?;
        let mut used = 0;
        while used < patch.len() {
            let at = offset + used;
            let slot = (at / BLOCK) as i64;
            let within = at % BLOCK;
            let mut data:Vec<u8>=tx.query_row("SELECT bytes FROM sandbox_blocks b JOIN sandbox_refs r ON r.block=b.id WHERE r.name=?1 AND r.slot=?2",params![name,slot],|r|r.get(0)).optional()?.ok_or(Error::InvalidMessage)?;
            if within >= data.len() {
                return Err(Error::InvalidMessage);
            }
            let n = (data.len() - within).min(patch.len() - used);
            data[within..within + n].copy_from_slice(&patch[used..used + n]);
            block(&tx, name, slot, &data)?;
            used += n;
        }
        tx.execute(
            "UPDATE sandbox_roots SET revision=?1 WHERE name=?2",
            params![next, name],
        )?;
        tx.commit()?;
        Ok(next)
    }
    /// Retain tombstones to prevent stale branch handles aliasing new data.
    pub fn retire_branch(&mut self, name: &str, expected: i64) -> Result<()> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        init(&tx)?;
        if tx.execute(
            "UPDATE sandbox_roots SET retired=1 WHERE name=?1 AND revision=?2 AND retired=0",
            params![name, expected],
        )? != 1
        {
            return Err(Error::RevisionMismatch);
        }
        tx.execute("DELETE FROM sandbox_refs WHERE name=?1", [name])?;
        tx.commit()?;
        Ok(())
    }
    /// Reclaim only unreferenced sandbox blocks in a bounded write transaction.
    pub fn collect_branch_blocks(&mut self, limit: u32) -> Result<usize> {
        if !(1..=256).contains(&limit) {
            return Err(Error::InvalidMessage);
        }
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        init(&tx)?;
        let n=tx.execute("DELETE FROM sandbox_blocks WHERE id IN (SELECT b.id FROM sandbox_blocks b WHERE NOT EXISTS (SELECT 1 FROM sandbox_refs r WHERE r.block=b.id) ORDER BY b.id LIMIT ?1)",[limit])?;
        tx.commit()?;
        Ok(n)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn copy_on_write_reopen_and_reclamation() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("db");
        let mut db = Store::open(&path).unwrap();
        db.acquire("x").unwrap();
        let original = vec![1; BLOCK + 1];
        db.commit("x", 1, 0, &original).unwrap();
        db.fork_payload("x", 1, "parent").unwrap();
        db.fork_branch("parent", 1, "child").unwrap();
        assert_eq!(
            db.db
                .query_row("SELECT count(*) FROM sandbox_blocks", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            2
        );
        assert!(db.patch_branch("child", 1, BLOCK - 1, &[2, 3, 4]).is_err());
        assert_eq!(db.branch_payload("child").unwrap().1, original);
        assert_eq!(db.patch_branch("child", 1, BLOCK - 1, &[2, 3]).unwrap(), 2);
        assert!(db.patch_branch("child", 1, 0, &[9]).is_err());
        assert_eq!(db.collect_branch_blocks(256).unwrap(), 0);
        drop(db);
        let mut db = Store::open(&path).unwrap();
        assert_eq!(db.branch_payload("parent").unwrap().1, original);
        db.retire_branch("parent", 1).unwrap();
        assert_eq!(db.collect_branch_blocks(1).unwrap(), 1);
        assert_eq!(db.collect_branch_blocks(256).unwrap(), 1);
        assert!(db.fork_branch("child", 2, "parent").is_err());
        assert_eq!(&db.branch_payload("child").unwrap().1[BLOCK - 1..], &[2, 3]);
        assert_eq!(db.load("x").unwrap().unwrap().payload, original);
    }
}
