# Local durability contract

This Rust prototype persists an actor's epoch, revision and opaque payload in a file-backed SQLite database using WAL and FULL synchronous mode. The database is the only authority: all writers must share it on a supported local filesystem. Placement authorization is outside this crate; acquire must not be exposed to untrusted callers. Epoch and revision use signed 64-bit SQLite integers and exhaustion fails rather than wrapping.

Acquire preserves state and invalidates previous epochs. Commit checks epoch and expected revision inside the same immediate transaction as the write. A successful transaction is a local durability acknowledgement, subject to filesystem/device guarantees. Reopening is tested; power loss, corrupt files, journals, replication, remote durability and real deployment are not qualified.

Run cargo test --all-targets.
