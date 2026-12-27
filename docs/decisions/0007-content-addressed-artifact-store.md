# 0007. Content-addressed artifact store on a shared directory

## Status

Accepted (2026-12-27). Proposed the same day; open questions OQ-1 to OQ-7
were decided by the project owner before acceptance.

## Context

Phase A needs checkpoint bytes that survive the death of the worker that wrote
them and can be read by a replacement. Checkpoints are large (MiB to hundreds
of MiB) compared with job rows, and a partially written or damaged one must
never be used. The deployment is one host (or Docker Compose) with one
PostgreSQL.

## Decision

1. **A directory shared by workers and the coordinator** (`--blob-dir`; a named
   volume `artifacts` in Compose), on a local filesystem with atomic `rename`.
2. **Content addressing with SHA-256** (OpenSSL libcrypto EVP). Layout:
   `epochflow-blobstore` (marker), `tmp/`, `sha256/<2 hex>/<64 hex>`. All 256
   shard directories are created at initialization. `tmp/` and the shards must
   be on one device.
3. **Put takes bytes and returns their digest;** callers never supply one, so a
   replacement can never overwrite a good blob with other content. It computes
   SHA-256 over exactly the bytes it writes: unique file in `tmp/` with
   `O_EXCL`, write, `fsync`, `rename` over the final name, `fsync` the shard
   directory. An existing file is always replaced, so a damaged copy is
   repaired. Any error fails the Put; a failed `fsync` is never retried on the
   same file.
4. **Free-space reserve:** Put refuses a write that would leave less than the
   configured reserve (`statvfs`), and treats it like `ENOSPC`.
5. **Verify on every read:** size, SHA-256, and the codec header.
6. **Initialization** `fsync`s the root, `sha256/`, and every new shard
   directory, and writes the marker last. Only the coordinator initializes, while
   holding the lock of item 8. The marker holds the store identity (PostgreSQL
   `system_identifier`, database name and schema name); on later starts the coordinator refuses
   a mismatch. Workers only check that the marker exists and `tmp/` is writable.
7. **PostgreSQL holds the references.** The store has no index of its own.
8. **One coordinator collects garbage**, enforced: with `--blob-dir` it holds a
   PostgreSQL session advisory lock and refuses to start without it. Commits and
   GC are gated by an in-process reader/writer lock.
   *Amended 2026-12-27 during implementation* (was "shared mutex"): the lock
   prefers the writer and GC gives up waiting for it after 10 s; GC queries the
   references on a pool connection and requires the same lock session before and
   after, which is equivalent to querying on the lock connection; it unlinks a
   file only if its inode and mtime are unchanged since it was listed, checks the
   session again every 32 unlinks, and unlinks for at most 1 s per cycle.
9. **GC grace** defaults to 2 minutes with a floor of 30 s (lower only with a
   test-only flag). It is a safety margin: after an ambiguous `COMMIT` or a
   coordinator crash the backend may commit after the gate is gone.

## Consequences

- A name implies its content, so duplicate and retried writes are harmless and
  identical states are stored once.
- Durability of checkpoints is that of one disk. Losing it costs recomputation,
  not correctness: a resume verifies before use.
- Replacement workers must mount the same directory; multi-host deployment is
  not supported. Upgrade trigger: a worker on a host that cannot mount it.
- Only one coordinator per schema can commit checkpoints (narrows ADR 0004).
  Upgrade trigger: a second one is needed; the gate must then be redesigned.
- One artifact directory per database schema. A worker pointed at another
  coordinator's correctly marked directory is not detected; loads verify
  digests, so this wastes or skips checkpoints but cannot corrupt results.
- A physical copy of the cluster keeps the same identity, so a copy pointed at
  the original's directory is not detected.
- The directory should be on a filesystem separate from PostgreSQL's, or a
  full disk can stop the database with a WAL `ENOSPC` PANIC.
- Power-loss behavior relies on the filesystem honoring `fsync` of files and
  directory `fsync`; process-kill tests cannot verify it.
- A new direct dependency, libcrypto (amendment to ADR 0001).

## Alternatives considered

- **`bytea` rows in PostgreSQL:** one transaction would cover bytes and
  reference, with no second store and no GC race. Rejected: every checkpoint
  passes through the coordinator and gRPC (message size limits), is written to
  WAL and replicated in backups, and leaves dead tuples; this puts bulk I/O on
  the database that serves leases.
- **PostgreSQL large objects:** avoids the single-value size limit but keeps the
  WAL and coordinator-path costs and adds its own orphan cleanup.
- **Object storage (S3 or MinIO):** reachable from any host and durable, but
  adds a service, credentials, and a client dependency before any multi-host
  need exists.
- **Per-job directories without content addressing**
  (`jobs/<id>/<step>`): simpler paths and deletion, but a stale or retried
  writer can overwrite a file a committed row refers to unless names carry the
  generation, and integrity needs a separately stored digest anyway.
- **The GC gate in PostgreSQL** (shared advisory lock per commit, exclusive for
  GC): correct with several coordinators, but commits waiting on it hold pool
  connections and can starve `RenewLease`.
- **An identity table in PostgreSQL and an RPC so workers can check it:**
  detects a worker on the wrong directory, but adds a table and an RPC for a
  mistake that cannot corrupt results. Rejected for now.
- **A non-cryptographic checksum:** detects corruption but cannot safely name
  content, since a collision would merge different states.

## References

- [Phase A architecture](../../_bmad-output/planning-artifacts/phase-a/architecture.md)
- [ADR 0001](0001-cpp-toolchain-and-dependencies.md), [ADR 0004](0004-postgresql-job-store.md)
- [ADR 0008: generation-fenced checkpoints](0008-generation-fenced-checkpoints.md)
