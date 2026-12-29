//! Atomic recovery for a trusted checkpoint after external fencing.
//! The caller must retire the old writer and supply a fresh authorized epoch.
use super::*;
const LIMIT: usize = 16 * 1024 * 1024;
const FIELD: usize = 1024 * 1024;

fn put(buf: &mut Vec<u8>, bytes: &[u8], max: usize) -> Result<()> {
    if bytes.len() > max || buf.len() + 4 + bytes.len() > LIMIT {
        return Err(Error::InvalidMessage);
    }
    buf.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    buf.extend_from_slice(bytes);
    Ok(())
}
fn take<'a>(data: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    if data.len() < n {
        return Err(Error::InvalidMessage);
    }
    let (first, rest) = data.split_at(n);
    *data = rest;
    Ok(first)
}
fn field<'a>(data: &mut &'a [u8], max: usize) -> Result<&'a [u8]> {
    let n = u32::from_be_bytes(take(data, 4)?.try_into().unwrap()) as usize;
    if n > max {
        return Err(Error::InvalidMessage);
    }
    take(data, n)
}
fn name<'a>(data: &mut &'a [u8]) -> Result<&'a str> {
    let id = std::str::from_utf8(field(data, 256)?).map_err(|_| Error::InvalidMessage)?;
    if id.is_empty() || id.contains('\0') {
        return Err(Error::InvalidMessage);
    }
    Ok(id)
}
fn number(data: &mut &[u8]) -> Result<i64> {
    Ok(i64::from_be_bytes(take(data, 8)?.try_into().unwrap()))
}

#[derive(Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub epoch: i64,
    pub position: u64,
    pub bytes: Vec<u8>,
}
impl Store {
    /// Acknowledgements advance the checkpoint position independently of actor writes.
    /// The epoch lives in the enclosing manifest so an ownership change alone preserves bytes.
    pub fn snapshot(&mut self, actor: &str, epoch: i64) -> Result<Snapshot> {
        self.capture(actor, epoch, None)
    }
    /// Irreversible local retirement for an externally authorized handoff.
    /// Drain admissions and downstream deliveries first. All writers must use
    /// this version. Reissue with the same destination after a lost response.
    pub fn retire_for_handoff(
        &mut self,
        actor: &str,
        epoch: i64,
        destination: &str,
    ) -> Result<Snapshot> {
        if destination.is_empty()
            || destination.len() > 128
            || destination.contains('\0')
            || epoch == i64::MAX
        {
            return Err(Error::InvalidMessage);
        }
        self.capture(actor, epoch, Some(destination))
    }
    fn capture(&mut self, actor: &str, epoch: i64, destination: Option<&str>) -> Result<Snapshot> {
        if actor.is_empty() || actor.contains('\0') {
            return Err(Error::InvalidMessage);
        }
        let mode = if destination.is_some() {
            TransactionBehavior::Immediate
        } else {
            TransactionBehavior::Deferred
        };
        let tx = self.db.transaction_with_behavior(mode)?;
        let state = read_snapshot(&tx, actor)?.ok_or(Error::Missing)?;
        if let Some(target) = destination {
            tx.execute("INSERT INTO actor_retirements(actor,destination,epoch) VALUES(?1,?2,?3) ON CONFLICT(actor) DO NOTHING",params![actor,target,epoch])?;
            let same: bool = tx.query_row(
                "SELECT destination=?2 AND epoch=?3 FROM actor_retirements WHERE actor=?1",
                params![actor, target, epoch],
                |r| r.get(0),
            )?;
            if !same {
                return Err(Error::Retired);
            }
        }
        if state.epoch != epoch {
            return Err(Error::StaleEpoch);
        }
        let mut bytes = b"ATL1".to_vec();
        put(&mut bytes, actor.as_bytes(), 256)?;
        bytes.extend_from_slice(&state.revision.to_be_bytes());
        put(&mut bytes, &state.payload, LIMIT)?;
        let mut position = state.revision as u64;
        let count: i64 = tx.query_row(
            "SELECT count(*) FROM actor_outbox WHERE actor=?1",
            [actor],
            |r| r.get(0),
        )?;
        let mut seen = 0;
        let mut last = 0;
        {
            let mut stmt=tx.prepare("SELECT i.message,i.input,i.revision,o.payload,o.delivered FROM actor_inbox i LEFT JOIN actor_outbox o ON i.actor=o.actor AND i.message=o.message AND i.revision=o.revision WHERE i.actor=?1 ORDER BY i.revision,i.message")?;
            let mut rows = stmt.query([actor])?;
            while let Some(row) = rows.next()? {
                let id: String = row.get(0)?;
                let revision: i64 = row.get(2)?;
                let delivered: u8 = row.get(4)?;
                if id.is_empty()
                    || id.contains('\0')
                    || revision <= last
                    || revision > state.revision
                    || delivered > 1
                {
                    return Err(Error::InvalidMessage);
                }
                last = revision;
                seen += 1;
                position += u64::from(delivered);
                bytes.extend_from_slice(&revision.to_be_bytes());
                bytes.push(delivered);
                put(&mut bytes, id.as_bytes(), 256)?;
                put(&mut bytes, &row.get::<_, Vec<u8>>(1)?, FIELD)?;
                put(&mut bytes, &row.get::<_, Vec<u8>>(3)?, FIELD)?;
            }
        }
        if seen != count {
            return Err(Error::InvalidMessage);
        }
        bytes.extend_from_slice(&0i64.to_be_bytes());
        if bytes.len() > LIMIT {
            return Err(Error::InvalidMessage);
        }
        tx.commit()?;
        Ok(Snapshot {
            epoch,
            position,
            bytes,
        })
    }
    /// Import only into a vacant actor slot. Verify manifest integrity before calling.
    pub fn restore_snapshot(
        &mut self,
        actor: &str,
        next_epoch: i64,
        snapshot: &Snapshot,
    ) -> Result<()> {
        if snapshot.epoch <= 0 || next_epoch <= snapshot.epoch {
            return Err(Error::StaleEpoch);
        }
        let mut data = snapshot.bytes.as_slice();
        if data.len() > LIMIT || take(&mut data, 4)? != b"ATL1" || name(&mut data)? != actor {
            return Err(Error::InvalidMessage);
        }
        let revision = number(&mut data)?;
        if revision < 0 {
            return Err(Error::InvalidMessage);
        }
        let payload = field(&mut data, LIMIT)?;
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let occupied:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM actors WHERE actor=?1 UNION ALL SELECT 1 FROM actor_inbox WHERE actor=?1 UNION ALL SELECT 1 FROM actor_outbox WHERE actor=?1)",[actor],|r|r.get(0))?;
        if occupied {
            return Err(Error::RevisionMismatch);
        }
        tx.execute(
            "INSERT INTO actors(actor,epoch,revision,payload) VALUES(?1,?2,?3,?4)",
            params![actor, next_epoch, revision, payload],
        )?;
        let mut position = revision as u64;
        let mut last = 0;
        loop {
            let rev = number(&mut data)?;
            if rev == 0 {
                break;
            }
            let delivered = take(&mut data, 1)?[0];
            if rev <= last || rev > revision || delivered > 1 {
                return Err(Error::InvalidMessage);
            }
            last = rev;
            position += u64::from(delivered);
            let message = name(&mut data)?;
            let input = field(&mut data, FIELD)?;
            let outgoing = field(&mut data, FIELD)?;
            tx.execute(
                "INSERT INTO actor_inbox(actor,message,input,revision) VALUES(?1,?2,?3,?4)",
                params![actor, message, input, rev],
            )?;
            tx.execute("INSERT INTO actor_outbox(actor,message,payload,revision,delivered) VALUES(?1,?2,?3,?4,?5)",params![actor,message,outgoing,rev,delivered])?;
        }
        if !data.is_empty() || position != snapshot.position {
            return Err(Error::InvalidMessage);
        }
        tx.commit()?;
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::messaging::Receipt;
    #[test]
    fn retirement_survives_restart_and_blocks_every_old_writer() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("old");
        let mut a = Store::open(&path).unwrap();
        let mut b = Store::open(&path).unwrap();
        a.acquire("x").unwrap();
        a.apply_message("x", 1, 0, "m", b"in", b"state", b"out")
            .unwrap();
        assert!(a.retire_for_handoff("x", 2, "new").is_err());
        assert_eq!(b.pending_messages("x", 1, 10).unwrap().len(), 1);
        let cut = a.retire_for_handoff("x", 1, "new").unwrap();
        assert!(matches!(b.commit("x", 1, 1, b"bad"), Err(Error::Retired)));
        assert!(matches!(
            b.apply_message("x", 1, 1, "n", b"in", b"s", b"o"),
            Err(Error::Retired)
        ));
        assert!(matches!(
            b.pending_messages("x", 1, 10),
            Err(Error::Retired)
        ));
        assert!(matches!(
            b.acknowledge_message("x", 1, "m"),
            Err(Error::Retired)
        ));
        drop(a);
        drop(b);
        let mut c = Store::open(&path).unwrap();
        assert!(matches!(c.acquire("x"), Err(Error::Retired)));
        assert!(matches!(
            c.retire_for_handoff("x", 1, "other"),
            Err(Error::Retired)
        ));
        assert_eq!(c.retire_for_handoff("x", 1, "new").unwrap(), cut);
        assert_eq!(c.snapshot("x", 1).unwrap(), cut);
        c.acquire("unrelated").unwrap();
    }
    #[test]
    fn full_restore_and_atomic_rejection() {
        let d = tempfile::tempdir().unwrap();
        let mut a = Store::open(d.path().join("a")).unwrap();
        a.acquire("x").unwrap();
        for i in 0..2 {
            a.apply_message("x", 1, i, &i.to_string(), b"in", b"value", b"effect")
                .unwrap();
        }
        let before = a.snapshot("x", 1).unwrap();
        a.acknowledge_message("x", 1, "0").unwrap();
        let mut s = a.snapshot("x", 1).unwrap();
        assert_eq!(s.position, before.position + 1);
        let path = d.path().join("b");
        let mut b = Store::open(&path).unwrap();
        assert!(b.restore_snapshot("x", 1, &s).is_err());
        assert!(b.restore_snapshot("y", 2, &s).is_err());
        s.bytes.pop();
        assert!(b.restore_snapshot("x", 2, &s).is_err());
        assert!(b.load("x").unwrap().is_none());
        s.bytes.push(0);
        b.restore_snapshot("x", 2, &s).unwrap();
        drop(b);
        let mut b = Store::open(&path).unwrap();
        assert_eq!(b.snapshot("x", 2).unwrap().bytes, s.bytes);
        assert!(b.restore_snapshot("x", 3, &s).is_err());
        assert_eq!(b.pending_messages("x", 2, 10).unwrap()[0].message, "1");
        assert_eq!(b.pending_messages("x", 2, 10).unwrap().len(), 1);
        assert_eq!(
            b.apply_message("x", 2, 0, "0", b"in", b"bad", b"bad")
                .unwrap(),
            Receipt::Duplicate(1)
        );
        assert!(matches!(
            b.commit("x", 1, 2, b"bad"),
            Err(Error::StaleEpoch)
        ));
    }
}
