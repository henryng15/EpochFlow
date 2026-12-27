# Storage

## Purpose

How EpochFlow stores job state in PostgreSQL: schema, the SQL behind each
state change, transaction and concurrency behavior, migrations, and failure
handling. It also covers the artifact store that holds checkpoint bytes.

## Context and terminology

- **`PgJobStore`:** the durable `JobStore` used by the coordinator with `--dsn`.
- **`InMemoryJobStore`:** the reference store for tests and the no-`--dsn` mode.
- **Fenced update:** an `UPDATE` whose `WHERE` clause includes
  `generation = $2 AND state = 'RUNNING'`, so the fencing check and the change
  are one atomic statement.

## Design

### Schema

Six migrations: `0001_jobs.sql` (jobs), `0002_operations.sql` (operations
and ledger), `0003_job_attempts.sql` (attempt trace),
`0004_operation_reconciliation.sql` (operator-resolved external operations),
`0005_checkpoints.sql` (checkpoint references and the progress mark),
`0006_stall_limit.sql` (stall limit and counter).

**`jobs`**

| Column | Type | Meaning |
| --- | --- | --- |
| `job_id` | `BIGINT` identity | Job id, also submission order |
| `state` | `TEXT` | `PENDING`, `RUNNING`, `COMPLETED`, `FAILED`, `UNKNOWN` |
| `generation` | `BIGINT` | Fencing token; incremented only by acquire |
| `worker_id`, `lease_until` | `TEXT`, `TIMESTAMPTZ` | Lease holder and deadline; set exactly while `RUNNING` |
| `attempts`, `max_attempts` | `INTEGER` | Assignments so far and the limit |
| `payload`, `result` | `BYTEA` | Input; output once `COMPLETED` (never changed afterwards) |
| `error` | `TEXT` | Most recent failure or recovery reason |
| `progress_step`, `progress_generation` | `BIGINT` | Largest step ever checkpointed and the generation that last raised it; both `NULL` until the first commit, never lowered |
| `stall_limit` | `INTEGER` | Consecutive attempts allowed to end without raising `progress_step`; `NULL` means `max_attempts` |
| `stalled_attempts` | `INTEGER` | Consecutive such attempts so far, counted by fail and reclaim |
| `created_at`, `updated_at` | `TIMESTAMPTZ` | Bookkeeping |

`CHECK` constraints reject rows no valid transition can produce: a lease
without `RUNNING` (or the reverse), a result without `COMPLETED`, attempts
above the limit, a stall limit below 1 or a stall counter outside `0..attempts`,
a non-`PENDING` job with generation 0, unknown states. Partial
indexes serve the two hot queries: `PENDING` by id (acquire) and `RUNNING` by
deadline (reclaim).

**`operations`**: one row per logical side effect, keyed by a caller-chosen
`operation_id` that stays the same across attempts and duplicate jobs.

| Column | Meaning |
| --- | --- |
| `operation_id` | Primary key, non-empty |
| `kind` | `LEDGER` (owned effect) or `EXTERNAL` (third-party call) |
| `request` | Canonical content; reuse with different content is a conflict |
| `status` | `APPLIED` (ledger), `STARTED` (external intent), `CONFIRMED` (external answer recorded), `FAILED` (an operator proved the external effect never happened; terminal) |
| `job_id`, `generation` | The assignment that created the row |
| `result` | Provider confirmation (`CONFIRMED`) or the operator's evidence (`FAILED`); present exactly in those two states |
| `reconciled_at` | When an operator decision resolved the row; required for `FAILED`, NULL when a worker confirmed it |

**`ledger_entries`**: the owned demonstration effect; `UNIQUE (operation_id)`
makes a second entry for one operation impossible. Records the job and
generation that applied it.

**`job_attempts`**: one row per assignment (`PRIMARY KEY (job_id,
generation)`), with `worker_id`, start and finish times, and `outcome`:
`COMPLETED`, `FAILED`, `REQUEUED`, `LEASE_EXPIRED`, `UNKNOWN`, or `NULL` while
the attempt holds the job. Not backfilled for jobs assigned before migration 3.

**`checkpoints`**: references to saved task state
([ADR 0008](decisions/0008-generation-fenced-checkpoints.md)), at most two per
job (`PRIMARY KEY (job_id, step)`, `FOREIGN KEY` to `job_attempts`).

| Column | Meaning |
| --- | --- |
| `job_id`, `step` | The job and the step the state was saved after (>= 1) |
| `generation` | The assignment that committed it |
| `digest`, `size_bytes` | SHA-256 (32 bytes) and size (> 0) of the blob |
| `created_at` | `clock_timestamp()` of the insert; the checker orders it against `operations.created_at` of external intents, which `BeginExternal` also stamps with `clock_timestamp()` under its job-row lock |

The store records references only; it does not read or check the blob. Rows
survive reclaim, retries, and terminal states. Because of the foreign key,
`CommitCheckpoint` throws for a job still `RUNNING` at a generation assigned
before migration 3 (it has no attempt row); such a database already fails the
checker's I2 check. Rows are written by the `CommitCheckpoint` RPC, which
`task=train` workers call.

**Pruning and the reference listing.** Two store methods serve artifact garbage
collection (`BlobGc`, [operations](operations.md#artifact-garbage-collection)).

- `PruneTerminalCheckpoints` deletes the rows of `COMPLETED` and `FAILED` jobs
  (`DELETE FROM checkpoints c USING jobs j WHERE ... j.state IN (...)`) and
  returns the row count. `UNKNOWN`, `PENDING`, and `RUNNING` jobs keep theirs.
  It needs no lock or gate: those two states are final (I7) and a commit requires
  `RUNNING`, so a job seen as terminal can gain no further row. A job that
  becomes terminal during the statement is left for the next call. The job's
  progress mark is not changed.
- `ReferencedDigests` returns `SELECT DISTINCT digest FROM checkpoints`, so a
  blob shared by several jobs stays listed while any of their rows remains. The
  statement includes every commit that finished before it started and may miss
  one running beside it. The caller must therefore take the GC gate
  (exclusive) before calling and hold it until it has finished unlinking. The
  store takes no gate, and it runs the query on a pooled connection, not on the
  coordinator's lock session. Commits wait for the collector meanwhile, so the
  PostgreSQL store sets `statement_timeout` to 5 s for this transaction and
  throws when it runs out.

A commit with an unknown `COMMIT` outcome can finish after the gate is released;
only the GC grace period protects its blob.

### State changes

Every `PgJobStore` method is one transaction at the default `READ COMMITTED`
isolation:

| Operation | SQL shape |
| --- | --- |
| Submit | `INSERT ... RETURNING job_id` |
| Acquire | CTE `SELECT job_id ... WHERE state='PENDING' ORDER BY job_id LIMIT 1 FOR UPDATE SKIP LOCKED`, then `UPDATE ... SET state='RUNNING', generation=generation+1, attempts=attempts+1, lease_until=now()+lease ... AND state='PENDING' RETURNING ...` |
| Renew | Fenced `UPDATE ... SET lease_until = now() + lease` |
| PruneTerminalCheckpoints | One `DELETE FROM checkpoints ... USING jobs` for `COMPLETED` and `FAILED` jobs |
| ReferencedDigests | `SELECT DISTINCT digest FROM checkpoints` in a read transaction |
| CommitCheckpoint | Fenced `SELECT ... FOR UPDATE` on the job, then, each in its own statement: identical row (accepted), `STARTED` external operation (conflict), newest row of this generation with `step <=` it (conflict), `DELETE` rows with `step >=` it, `INSERT`, delete all but the newest two, raise `progress_step` if higher |
| Complete | Fenced `UPDATE ... SET state='COMPLETED', result=$3`, clear lease |
| Fail | Fenced `SELECT ... FOR UPDATE`, then a second statement `UPDATE ... SET state`: `PENDING` if retryable and both limits allow another attempt, else `UNKNOWN` if the job has a `STARTED` external operation, else `FAILED`; the same `UPDATE` sets `stalled_attempts` |
| Reclaim | `SELECT job_id ... WHERE state='RUNNING' AND lease_until < now() FOR UPDATE SKIP LOCKED` (a row in use waits for the next pass), then a second statement updating those rows: `PENDING` if both limits allow it, else `UNKNOWN` (`STARTED` external operation) or `FAILED`, setting `stalled_attempts` |
| MarkUnknown | Fenced `UPDATE ... SET state='UNKNOWN', error=$3`, clear lease |
| Reconcile | `UPDATE ... WHERE job_id=$1 AND state='UNKNOWN' AND NOT EXISTS (a STARTED external operation of this job)` to `COMPLETED` (result) or `FAILED` (error) |
| ReconcileExternal | One transaction: `SELECT ... FOR UPDATE` on the job, then on the operation (the only path holding both, so no lock-order cycle); check ownership and states; `UPDATE operations` to `CONFIRMED`/`FAILED` with the evidence and `reconciled_at`; `UPDATE jobs` to `COMPLETED`/`FAILED`. Any error rolls both back |
| ApplyLedger | Fenced `SELECT ... FOR SHARE` on the job; `INSERT INTO operations ... ON CONFLICT DO NOTHING`; if inserted, `INSERT INTO ledger_entries`; otherwise read the existing operation and entry |
| BeginExternal | Fenced `SELECT ... FOR SHARE`; `INSERT ... 'STARTED' ON CONFLICT DO NOTHING`; otherwise read status, creator, and confirmation |
| ConfirmExternal | `UPDATE operations SET status='CONFIRMED', result=$3 WHERE ... status='STARTED'` (not fenced); a `FAILED` row is a conflict |

Every job change that starts or ends an assignment also writes `job_attempts`
in the same transaction: acquire inserts the row; complete, fail, mark-unknown,
and reclaim close it with the matching outcome (reclaim through a
data-modifying CTE).

**Terminal failure and external intents.** Fail and reclaim use two statements
because of `BeginExternal`, which inserts the `STARTED` row under `FOR SHARE` on
the job. Under `READ COMMITTED`, one `UPDATE` that waited for that lock would
re-read only the job row and test `operations` with its older snapshot. Locking
first and deciding in a new statement sees every committed intent, so a job is
never `FAILED` with one (invariant I5).

**Stall accounting (invariant I12, [ADR 0009](decisions/0009-progress-aware-bounded-retries.md)).**
An attempt that ends by fail or reclaim resets `stalled_attempts` to 0 if it
raised the progress mark (`progress_generation = generation`), and otherwise
adds one, including when the job has no checkpoint (`NULL`) or the attempt only
committed at or below the mark:

```sql
CASE WHEN progress_generation IS NOT DISTINCT FROM generation
     THEN 0 ELSE stalled_attempts + 1 END
```

The job is re-queued only if `attempts < max_attempts` and that new count is
below `coalesce(stall_limit, max_attempts)` (fail also needs a retryable
failure). `SET` expressions of one `UPDATE` see the old row, so the `state` and
`error` expressions repeat the `CASE`. It runs in the second statement
described above, under the job-row lock, so it cannot race a commit; a rejected
or duplicate report matches no row and counts nothing. `MarkUnknown`, complete,
and reconciliation leave the counter unchanged.

When the stall limit ends a job that still has attempts (reclaim, or a
retryable fail), `error` says so, with N the new count; the I5 suffix follows it
for a job that ends `UNKNOWN`:

- reclaim: `lease expired; stall limit reached, attempts without progress: N`
- fail: `<reason>; stall limit reached, attempts without progress: N`

If `max_attempts` is reached, also at the same time as the stall limit, the text
is unchanged (`lease expired; no attempts left`, or the bare reason), and a
non-retryable failure records its bare reason. Duplicate final failures are
recognized by exact text, so `Fail` rebuilds the note from the terminal row's
counters and accepts the stored error with or without it.

**Checkpoint refs on acquire.** The claim returns `progress_step`; only when it
is not `NULL` does the same transaction read the job's two newest checkpoint
rows (`ORDER BY step DESC`), so jobs without progress pay no extra statement.
The claim's row lock keeps commits out until the transaction ends.

**Checkpoint commit ordering.** `CommitCheckpoint` locks before it looks for the
same reason as fail: a commit that waited for a `BeginExternal` must see the
intent that transaction committed, which only a new statement's snapshot does
(invariant I13). Every rejected path writes nothing. A retry after an unknown
commit outcome finds the identical row and is accepted, as long as the
assignment is still current. The lock is `FOR UPDATE`, so reclaim skips a job
whose commit is in flight.

**Fenced effects.** `ApplyLedger` and `BeginExternal` first lock the job row
with `FOR SHARE` under the fencing predicate. `Fail`, reassignment, and
completion need a row-exclusive lock, so they wait until the effect's
transaction ends; reclaim skips the locked row (`SKIP LOCKED`) and re-checks it
on a later pass. Either way the check and the effect are atomic, and an effect
can never be recorded for an assignment that was superseded mid-transaction. Concurrent
inserts of the same `operation_id` serialize on the primary key; the loser's
`ON CONFLICT DO NOTHING` waits for the winner and then reads its row.

When a fenced update matches no row, a follow-up `SELECT` in the same
transaction classifies the request: no row is `kNotFound`; the job finished by
this generation with the same outcome is `kAccepted` (idempotent duplicate),
with a different outcome `kConflict`; anything else is `kStale`. A finished job
never changes, so this read cannot race with a change that alters the answer.
`Fail` applies the same rule to a job that this generation parked `UNKNOWN`,
comparing the reason plus the unconfirmed-operation suffix. `UNKNOWN` is not
final: if `ReconcileExternal` resolves the job between the two classification
reads, a true duplicate gets `kStale` instead of `kAccepted`. Workers treat both
the same (log and drop), so this only affects the reported status.

### Time

Lease deadlines are written and compared with the database's `now()`. The
coordinator's clock is never used, so several coordinators, or a coordinator
whose clock jumps, still agree on expiry. Timestamps leave the database as
integer microseconds since the Unix epoch.

### Connections

`PgConnectionPool` holds up to `--db-pool-size` connections (default 4),
opened lazily and leased exclusively per transaction (`pqxx::connection` is not
thread-safe). A connection that is no longer open when returned is dropped and
replaced on a later acquire, so the store recovers from a database restart or
terminated backend without a coordinator restart.

### Migrations

Migration files are embedded into the binary at configure time.
`MigrateDatabase` runs at coordinator startup: inside one transaction it takes
`pg_advisory_xact_lock(class, hashtext(current_schema()))`, creates
`schema_migrations` if needed, and applies every missing migration in version
order. `PgJobStore` refuses to start unless the schema is at the latest
version. The schema used is the connection's `search_path` (for example
`options='-csearch_path=myschema'` in the DSN).

**Upgrading to version 5.** Deploy the invariant I5 fix first, then restart
coordinators with the new binary, which migrates at startup; restart every
coordinator before submitting any task that checkpoints. A coordinator still
running the old binary keeps working, without checkpoint refs. Existing rows
need no backfill. `ADD CONSTRAINT progress_valid` scans `jobs` under `ACCESS
EXCLUSIVE`, which is acceptable at this project's scale; if `jobs` grows large
enough for that pause to matter, use `NOT VALID` then `VALIDATE`, with one
transaction per migration.

**Upgrading to version 6.** Restart coordinators with the new binary, which
migrates at startup. Existing rows keep their behaviour (`stall_limit` `NULL`,
counter 0) and need no backfill. Restart every coordinator before submitting
jobs with `--stall-limit`: a coordinator still running the old binary keeps
working but neither resets nor increments `stalled_attempts`, so the count can
be stale. `ADD CONSTRAINT
stall_valid` scans `jobs` under `ACCESS EXCLUSIVE`, like `progress_valid`.

**Rollback.** Migrations are forward-only, and an old binary refuses the newer
schema on restart. Roll back by restoring a backup taken before the upgrade, or
fix forward.

### Artifact store

`blob::FsBlobStore` keeps checkpoint bytes in a directory, named by their
SHA-256 ([ADR 0007](decisions/0007-content-addressed-artifact-store.md)). A
coordinator started with `--blob-dir` takes the artifact lock of its schema,
initializes and opens the directory for that store identity
([operations](operations.md#artifact-lock-and-store-identity)), and records a
checkpoint reference only if `Stat` finds the blob
([protocol](protocol.md#checkpoints)). Workers with `--blob-dir` write and read
the blobs of `task=train`. The coordinator collects garbage
([operations](operations.md#artifact-garbage-collection)).

```text
<root>/epochflow-blobstore         marker: the store identity, byte for byte
<root>/tmp/                        files being written
<root>/sha256/<2 hex>/<64 hex>     blobs, in 256 shard directories
```

- **Initialize** (coordinator): needs an existing directory;
  creates `tmp/` and the shards, syncs every shard, `sha256/`, and the root,
  then writes the marker: a synced temporary file is hard-linked to the marker
  name, which fails if one exists, and the root is synced again. Of concurrent
  initializers only one creates it; the others compare with it. An interrupted
  run is repeated in full. With a marker
  present it changes nothing and fails if the identity differs. Without a marker
  it refuses (`kUnmarkedContent`), changing nothing, if any shard holds a file:
  that is a store that lost its marker, and adopting it would let garbage
  collection delete its blobs. The operator must restore the marker or empty the
  directory. Other entries at the root, such as `lost+found`, are ignored.
- **Open** (coordinator and worker): creates nothing. Fails without a marker,
  if `tmp/` is not writable, if a shard is missing or on another device than
  `tmp/`, or if the caller gives an identity and the marker holds another.
  Workers give none.
- **Stat** (coordinator, before a commit): succeeds only if the blob's name is a
  regular file of the given size (symlinks are not followed). It reads no
  content, so it does not verify the digest; `Read` does.
- **Put** takes bytes only and returns their SHA-256 and size:
  1. refuse with no-space if free space (`statvfs` on `tmp/`) minus the size would be
     below the reserve;
  2. write a unique file in `tmp/`, hashing exactly the bytes written;
  3. `fsync` (data and file mode), then `rename` over the final name, which also replaces a
     damaged copy;
  4. `fsync` the shard directory. Only then does Put succeed.
- **Read** takes the digest and the size Put returned. It returns bytes only if
  there are exactly that many and their SHA-256 is the requested name; a file of
  another size is rejected before any memory is allocated. Otherwise it reports
  not-found, invalid, or an I/O error, with no bytes. The marker is read only up
  to 4 KiB, the longest identity. A symbolic link, FIFO, or other non-regular
  file at either place is invalid: it is not followed and cannot block.

- **ListBlobs, ListTemps** (collector): regular files with name, inode, and
  mtime; blobs only if the name is a digest in its own shard, temps only if the
  name starts with `put-`, as every temp file of the store does. A directory that
  cannot be read is reported and the others are still listed.
- **RemoveBlob, RemoveTemp** (collector): `lstat` by name, and unlink only if
  inode and mtime still match the listing; a changed or missing file is left
  (`kNotFound`). The two calls are not atomic. For blobs the gate keeps commits
  out, so a Put renaming over the name in between costs that commit an
  `ABORTED` and another Put. The directory is not synced: a lost unlink leaves
  an orphan for a later cycle.

A failed Put removes its temp file and never retries a sync; calling it again
writes a new file. A failed shard `fsync` can leave the final name with unknown
durability, so it must not be referenced. A process killed during Put can leave
a file in `tmp/` (removed by garbage collection after the grace), never a partial
blob under a final name. Power-loss durability follows from the call order and
is not tested.

## Invariants and failure semantics

- **I1-I3:** the transition, the generation bump, and the fencing check are all
  in one statement (fail and reclaim: one transaction holding the row lock); PostgreSQL row locks serialize competing statements on the
  same job, and `READ COMMITTED` re-evaluates the `WHERE` clause after waiting,
  so a stale request can never apply after a newer one.
- **Claim liveness:** `SKIP LOCKED` makes concurrent acquirers take different
  rows; without it they queue on the same row and the losers return empty
  while jobs remain (caught by `ConcurrentAcquiresFindAJobWhileAnyIsUnclaimed`).
- **I4:** one ledger entry per operation id, by `UNIQUE` plus the transaction
  above; external calls are guarded by the intent record (see
  [ADR 0005](decisions/0005-idempotent-operations-and-unknown-outcomes.md)).
- **I9, I13:** a checkpoint is committed only under the job-row lock of the
  current assignment, and never while the job has a `STARTED` external
  operation.
- **I6:** every acknowledged change is committed before the RPC returns.
- **Ambiguous outcomes:** a connection lost mid-transaction or during commit
  (`pqxx::broken_connection`, `pqxx::in_doubt_error`) propagates; the
  coordinator answers `UNAVAILABLE` and the worker may retry, which is safe for
  renew, complete, and fail.
- **Database unavailable:** every RPC fails with `UNAVAILABLE`; no state
  changes happen, workers lose their leases after failed renewals, and work
  resumes when the database returns. Safety is preserved; progress stops.

## Implementation map

| Path | Contents |
| --- | --- |
| `sql/migrations/` | Schema and constraints (jobs, operations, ledger, attempts, checkpoints) |
| `scripts/check-invariants.sql` | Read-only invariant checker |
| `src/store/migrations.*`, `src/store/embedded_migrations.cpp.in` | Migration runner and embedding |
| `src/store/pg_connection_pool.*` | Connection pool |
| `src/store/pg_job_store.*` | SQL for every operation |
| `tests/integration/pg_job_store_test.cpp` | Contract on PostgreSQL plus storage tests |
| `tests/e2e/restart_test.sh` | Coordinator restart with real processes |
| `src/blob/fs_blob_store.*`, `src/blob/sha256.*` | Artifact store and hashing |
| `tests/unit/fs_blob_store_test.cpp` | Artifact store, including crash and I/O error cases |
| `src/coordinator/blob_gc.*`, `src/coordinator/gc_gate.*` | Artifact garbage collection and the commit gate |
| `tests/grpc/blob_gc_test.cpp`, `tests/integration/blob_gc_pg_test.cpp` | Collection against commits and against a lost lock |

## Operating and testing

See [operations.md](operations.md) for `--dsn` and the invariant checker, and
[testing.md](testing.md) for how the contract suite moves database time.

## Trade-offs and limitations

- **No retention policy** for jobs, operations, ledger entries, or attempts.
- **Polling reclaim:** one locking read, and an update if anything expired, per
  reclaim interval per coordinator. Running
  several coordinators is safe but each runs its own reclaim.
- **Transitions are enforced in C++ SQL, not by a trigger.** `CHECK`
  constraints catch impossible rows but not every illegal transition (for
  example `FAILED` back to `PENDING`).
- Migrations are forward-only; there are no down migrations.
- The artifact reserve is checked per Put, not atomically, so it must also cover
  the sum of concurrent writes. Read hashes and buffers the whole blob.

## Related documents

- [Architecture](architecture.md)
- [Invariants](invariants.md)
- [Operations](operations.md)
- [ADR 0004: PostgreSQL job store](decisions/0004-postgresql-job-store.md)
- [ADR 0005: idempotent operations and UNKNOWN outcomes](decisions/0005-idempotent-operations-and-unknown-outcomes.md)
- [ADR 0006: operation-level reconciliation](decisions/0006-operation-level-reconciliation.md)
- [ADR 0007: content-addressed artifact store](decisions/0007-content-addressed-artifact-store.md)
- [ADR 0008: generation-fenced checkpoints](decisions/0008-generation-fenced-checkpoints.md)
