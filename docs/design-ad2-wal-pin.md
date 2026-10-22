# Bounding the WAL pin: freeze triggers and retention policy

Status: accepted 2026-07-09, implemented in the same change.

## Problem

`persisted_lsn` pins WAL in `KeepLogSeg` (xlog.c) with no cap, and only two events
advance it:

1. **Pool-full rotation.** `ingest_check_pool_rotate` freezes the active pool only
   when `pool->used` exceeds `pool_target_size` (default 128MB).
2. **Shutdown checkpoint.** `StrataFlushLayer()` in `CreateCheckPoint`, shutdown only.

Nothing is time-based, WAL-distance-based, or online-checkpoint-triggered. Under light
load a pool can take days to fill, so `pg_wal` grows without bound on a perfectly
healthy system.

There is also a **first-startup correctness hole**: before the first flush ever
happens, `persisted_lsn` is Invalid and `StrataGetRetentionLsn()` returns Invalid, so
*no WAL is pinned at all*. But restart in that state resets `ingested_lsn` to Invalid
and `StrataWalCatchUp` re-reads from segment 1. Any checkpoint that runs before the
first pool fills (guaranteed under light load, since `checkpoint_timeout` defaults to
5 minutes) recycles segments that a later catch-up needs. A crash after that point
leaves the layer store unable to rebuild its in-memory layer.

## Design

### 1. Two new freeze triggers (ingest worker)

Freezing is extended from one trigger to three, checked by the ingest worker:

- **Pool size** (existing): `pool->used > pool_target_size`, checked after each
  ingested record. Unchanged.
- **WAL distance** (new): freeze when `ingested_lsn - last_freeze_lsn >=
  strata_freeze_wal_distance_mb` (default 256MB, 0 disables). This bounds the pin
  directly in the unit that matters, WAL bytes, independent of pool fill, since pool
  bytes and WAL bytes are not proportional.
- **Timeout** (new): freeze when the active pool is non-empty and more than
  `strata_freeze_timeout` (default 300s, 0 disables) has passed since the last freeze.
  This bounds pin *staleness*: under any write activity, `persisted_lsn` advances at
  least once per timeout period.

Both new triggers fire only when the active pool is non-empty (`pool->used > 0`).
Freezing an empty pool would emit an empty layer file for no benefit; when the pool is
empty the system is idle or near-idle and generates almost no WAL, so the pin barely
grows. The triggers are evaluated in the ingest worker's main loop on every iteration
(including the 100ms poll path when no WAL is available), using the same
`StrataFreezeAndEnqueue` path as pool rotation. If no free pool slot is available the
trigger attempt is skipped and retried on a later iteration. Unlike the pool-full
path there is nothing to back-pressure, because the flush pipeline is already the
bottleneck and freezing more would not advance `persisted_lsn` any faster.

`last_freeze_lsn` / `last_freeze_ts` are ingest-worker-local state, initialized at
worker start to `ingested_lsn` (post catch-up) and the current time, and updated on
every successful freeze regardless of which trigger fired. They intentionally do not
survive restart: after a restart the worker re-ingests from `persisted_lsn` and the
first freeze re-establishes them.

These triggers stay out of the checkpointer. The shutdown-checkpoint synchronous flush
already covers clean shutdown, and putting strata file I/O into every online
checkpoint would add checkpoint latency for no bound the timeout does not already
provide.

### 2. First-startup baseline pin

`StrataGetRetentionLsn()` changes: when strata is enabled but `persisted_lsn` is
Invalid, it returns the start of WAL segment 1 instead of Invalid, pinning everything.
That is exactly what catch-up needs in this state, since it reads from segment 1, and
no persistence is required because the condition is self-describing: the pin relaxes
to `persisted_lsn` the moment the first flush lands (durably, since `persisted_lsn` is
reconstructed from the manifest's layer `lsn_end` values on restart). With the timeout
trigger in place the everything-pinned window closes within roughly one
`strata_freeze_timeout` of the first write.

### 3. Cap: warn-and-hold

New GUC `strata_max_pinned_wal_mb` (default -1 = no warning). This is deliberately
**not** a hard cap in the `max_slot_wal_keep_size` sense: invalidating a replication
slot merely stales a replica, but releasing our pin would make the layer store
unrebuildable after a crash. The pin is therefore never released. When the pinned WAL
(`current insert position - retention LSN`) exceeds the threshold, the ingest worker
emits a WARNING, rate-limited to once per crossing (re-armed when the pin drops back
under the threshold). A full `pg_wal` disk causes a PANIC on WAL write, which is
recoverable by adding space; a corrupted layer store is not recoverable at all.

Back-pressure on WAL insertion (throttling writers when the pin exceeds the cap) is
explicitly deferred: it is invasive, and the stalled-flush-worker scenarios it guards
against are addressed separately by the worker-survivability work.

### 4. Observability

`pg_strata_status` gains one column: `wal_pinned_mb` (int8), the number of megabytes
between the current WAL insert position and the retention LSN, i.e. how much WAL
strata is currently holding back from recycling. NULL when strata is disabled.

## GUC summary

| GUC | Default | Meaning |
|---|---|---|
| `strata_freeze_wal_distance_mb` | 256 | Freeze when this much WAL passed since the last freeze (0 = off) |
| `strata_freeze_timeout` | 300s | Freeze a non-empty pool this long after the last freeze (0 = off) |
| `strata_max_pinned_wal_mb` | -1 | WARN when pinned WAL exceeds this (-1 = never); pin is never released |

Both trigger GUCs are `PGC_SIGHUP`, matching `strata_l0_compaction_trigger`.

## Testing

Written before the implementation, verified failing on the previous code:

1. **First-startup hole (TAP)**: large pool so it never fills, write a little data,
   force WAL switches + checkpoints to recycle segments, kill9, restart via
   `start_after_crash`. Restart must succeed and catch-up must find its WAL. Fails
   before the fix (segments recycled), passes with the baseline pin + triggers.
2. **Timeout trigger (TAP)**: small `strata_freeze_timeout`, write less than a pool's
   worth of data, poll `pg_strata_status` until `persisted_lsn` advances past the
   write. Times out before the fix.
3. **WAL-distance trigger (TAP)**: `strata_freeze_wal_distance_mb=1`, timeout
   disabled, write a few MB of WAL, `persisted_lsn` must advance without the pool
   filling.
4. **wal_pinned_mb**: column exists, is non-negative, and shrinks after a triggered
   flush.
