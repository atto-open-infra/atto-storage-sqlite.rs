# SQLite conditional authority

A single file-backed SQLite database owns a persistent random scope and monotonically increasing per-key revisions. Every conditional write uses an immediate transaction; version comparison and payload mutation are atomic. WAL/FULL mode and bounded keys/objects (1 KiB / 16 MiB) are enforced. The tests cover independent connections, competing threads, restart, and ABA with identical payloads.

Use only on supported local filesystems. This is a durable single authority for local development and test services; no quorum, network sharing, distributed failover, or power-loss guarantee is implied. Protect the file and prohibit rollback/deletion; restoring an old database can reuse authority versions. No remote provider or production service is deployed.
