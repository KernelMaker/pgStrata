# Design: Read-Path Routing & Reconstruction Acceleration

**Status:** accepted 2026-07-04. Phase A (routing + verification) and Phase B (image layers) are implemented; every test node runs with `strata_verify_reads = error`. Phases C and D are pending. Open questions are resolved in B.7.

**Phase A implementation notes (2026-07-04):**
- Routing: `strata_fd`/`strata_maxcombine`/`strata_nblocks`/`strata_exists`/`strata_readv` delegate to md in normal mode; io_method FATAL removed; TT paths unchanged. New TAP test 021 exercises worker AIO end-to-end (cold reads reopen relations in I/O workers).
- Verification: `strata_verify_reads` (off/warn/error) + `strata_verify_sample` GUCs; hook at the end of `WaitReadBuffers` (covers all io_methods); comparator reconstructs at the page's `pd_lsn` and masks via PostgreSQL's own rmgr mask functions (`heap_mask`/`btree_mask` + `mask_unused_space`), chosen by special-space size. Verification is scoped to heap and nbtree layouts: hash and GiST pages share nbtree's special-space size and are told apart by page id, and sequence pages are excluded because `nextval` logs the values it will hand out next while writing the current ones to the page, so the page never equals its own WAL record. Everything else counts as skipped until the redo engine supports the remaining resource managers. New TAP tests 022 and 029 + module tests 16/17 (clean round-trip, injected-corruption detection).
- Burn-in found and resolved three false-positive classes exactly as A.4 predicted: FPI hole compression (md keeps stale bytes in the pd_lower..pd_upper gap), `t_cid` replaced by `FirstCommandId` on replay, and unsupported-AM pages (8-byte special: GIN/SP-GiST/BRIN) reconstructing from FPIs alone but carrying unmaskable non-WAL hint bits. The GLOBAL-tablespace seeding path was validated in the process (seed images at segment-1 LSN are correct).
- Prerequisites landed with regression tests: snapshot install no longer resets a recycled slot's refcount (module test 15), and `collect_from_inmem_all` holds the layer lock in shared mode across collection (contract Assert in `StrataMemTableCollect`).
- Test infra: kill9→start races (pre-existing, confirmed on unmodified HEAD) hardened via `StrataTest::start_after_crash` retry helper.

**Date:** 2026-07-04
**Covers:** the normal-mode read path with PG18 asynchronous I/O, and the reconstruction-acceleration proposal (materialized images, sync vs. async).
**Reference:** the Neon pageserver (github.com/neondatabase/neon); constants cited below are from its checkout of 2026-07-04.

---

## Part A: Read-path routing

### A.1 Current state and why it can't ship

**(Corrected 2026-07-04 after code investigation; the original draft overstated the read path.)** Normal-mode page reads already go to md.c: PG18 routes all buffered reads through `AsyncReadBuffers → smgrstartreadv → strata_startreadv → mdstartreadv`, regardless of `io_method` (with `sync`, the staged IO simply executes immediately in-process). `strata_readv`'s reconstruction runs only under Time Travel (the `smgr_force_sync_reads` branch in bufmgr is the sole `smgrreadv` caller); its md-fallback arm is dead code in practice.

What actually can't ship:

- **`io_method` is forced to `sync`** because AIO worker processes reopen relations via `smgr_aio_reopen → smgrfd() → strata_fd`, which unconditionally ERRORs. This disables PG18 async I/O methods cluster-wide for no structural reason: md files are real and current.
- **`strata_maxcombine` returns 1**, disabling read combining for *every normal read today*, a plain performance bug once you know reads are md-served.
- **`strata_nblocks`/`strata_exists` consult layers in normal mode** (cache → layer reconstruction → md side effects), which is both the source of the relsize staleness bug (the async-ingested size lags the file after a cache eviction) and pointless work: md is authoritative for current sizes.
- **The redo engine is barely exercised in normal operation at all** (only via the nblocks/exists layer lookups being removed above). Today reconstruction correctness is validated only when someone time-travels or a test drives it explicitly. The "never fall back to md.c" rule protects reconstruction from hiding bugs, but in normal mode reconstruction isn't running in the first place. Verification (A.4) therefore *adds* coverage that does not currently exist, rather than merely preserving it.

### A.2 Key observation vs. Neon

Neon *has no md.c*: the pageserver is the only storage, so reconstruct-on-read is forced, and their whole layer/image/cache machinery exists to make that bearable. pgStrata deliberately keeps md.c fully written, synced, and checkpointed. That means we own something Neon has to synthesize: **a local, always-current, kernel-cached materialized image of every page**. Normal-mode reads should use it. Layers are the *history* engine: Time Travel, verification, and (later, with retention trimming) the substrate that lets md shrink.

### A.3 Proposed routing

| Path | Today | Proposed |
|---|---|---|
| Normal read, AIO (`strata_startreadv`) | `mdstartreadv()`, but `io_method` forced to `sync` by startup FATAL | unchanged delegation; **remove the FATAL** |
| `strata_fd` | unconditional ERROR (this is what breaks AIO workers) | delegate to `mdfd()` in normal mode; keep the ERROR in TT (unreachable, since TT reads bypass AIO) |
| `strata_readv` | TT reconstruction + dead md-fallback arm for normal mode | TT reconstruction only; normal-mode arm becomes `mdreadv()` for any residual caller |
| `strata_maxcombine` | 1 (disables read combining for all normal reads) | delegate to `mdmaxcombine` in normal mode; 1 in TT |
| TT read | sync reconstruction (`smgr_force_sync_reads`) | unchanged |
| `strata_nblocks` / `strata_exists`, normal mode | shmem cache → layer reconstruction → md side effects | shmem cache → **md** (authoritative for current state); layer relsize keys remain the TT path |
| Verification | none in normal mode (redo engine exercised only by TT/tests) | explicit, see A.4 |

Consequences: PG18 AIO fully restored for normal operation; the relsize staleness fix falls out naturally; reconstruction cost is paid only where reconstruction is the product (TT) or the check (verification). This is not a "fallback" in the forbidden sense: nothing silently switches to md when reconstruction *fails*. Reconstruction is simply not on the normal-mode serving path, and where it does run, a mismatch or failure is loud (ERROR), never masked.

### A.4 Explicit verification replaces implicit validation

Two mechanisms, one comparator:

**1. Inline verify mode: `strata_verify_reads = off | warn | error` (default `off`; `error` in CI/`make check`).**
Hook point: the end of `WaitReadBuffers` in bufmgr. Every buffered read passes through it in the issuing backend with valid buffer contents, regardless of `io_method` (sync/worker/io_uring), so one hook covers all read paths; smgr-level hooks would miss AIO completions. For each (sampled) buffer just read: reconstruct the same page at the page's own `pd_lsn` into a scratch buffer and compare. Reconstructing at `pd_lsn` (not at the current insert LSN) makes the comparison exact: that is the LSN of the page's last WAL-logged change, so layers must reproduce it. Skip when: TT is active (the read *is* a reconstruction), the relation is temp or unlogged (not WAL-logged), the fork is FSM (not WAL-logged) or VM (until visibility-map clear deltas land; see B.1), the page's rmgr is not yet supported by the redo engine (count it, don't fail), or `pd_lsn` falls outside strata's ingested window (`< oldest ingested` or `> ingested_lsn`). `strata_verify_sample` (0..1, default 1.0 when enabled) bounds overhead.

**2. Background verifier sweep (later phase).**
A worker that samples recently-ingested keys (it sees them anyway) plus a slow full-relation sweep, reconstructs at `pd_lsn`, compares against md. Zero read-path overhead, catches divergence within seconds even for pages that are never evicted from shared_buffers (which inline verify can't see). This is *stronger* coverage than today: currently a wrong-but-structurally-valid reconstruction is served silently; comparison catches it.

**The masked comparator.** md pages legitimately differ from WAL-reproducible state in hint-only bytes that don't advance `pd_lsn`. The comparator must ignore, per page type:
- the checksum field (`pd_checksum`), recomputed on write;
- `pd_flags` hint bits (`PD_HAS_FREE_LINES`, `PD_PAGE_FULL`) and `pd_prune_xid` (set via `MarkBufferDirtyHint`);
- heap tuple infomask hint bits (`HEAP_XMIN_COMMITTED/INVALID`, `HEAP_XMAX_COMMITTED/INVALID`, multixact hints), which requires walking line pointers;
- index `LP_DEAD` kill bits (nbtree kill_prior_tuple; not WAL-logged);
- everything on a page whose `pd_lsn` predates strata's oldest ingested LSN (pre-bootstrap pages): skip.

`wal_log_hints` reduces but does not eliminate hint drift (only the first hint change per checkpoint gets an FPI), so masking is required regardless; we should therefore *not* require `wal_log_hints` for verify mode. Rollout: run `warn` with a page-diff dump (offset, field, expected/actual) during burn-in; promote CI and eventually production sampling to `error`.

**Test-suite implication.** The existing TAP suites exercise reconstruction through normal reads. After rerouting, `make check` must run with `strata_verify_reads = error` (and TT tests unchanged) so every test read still validates the redo engine. Coverage is preserved, and mismatches now fail loudly instead of producing wrong results downstream.

### A.5 What stays sync-only

TT sessions keep `smgr_force_sync_reads`: reconstruction is multi-step and cannot be a single `preadv`. That is fine: TT is an interactive, session-scoped mode; the cluster-wide FATAL goes away. If AIO-for-TT is ever wanted, the clean route is completing the AIO handle synchronously inside `strata_startreadv` (AIO supports staged synchronous completion), not I/O-worker support.

---

## Part B: Reconstruction acceleration: materialized images

### B.1 Problem

With Part A, reconstruction cost concentrates on TT reads and verification, and it is unbounded: a hot page rewritten for days accumulates an arbitrarily long delta chain; a TT query at any LSN must fold every delta since the last FPI below that LSN (FPIs after checkpoints are the only natural chain breakers today). Compaction currently reorganizes deltas but never shortens chains. This also blocks retention trimming: retention can only delete deltas that something newer fully replaces, and that something is an image.

### B.2 What Neon does (reference points)

- **Image layers** are per-key-range files of page images at a single LSN, created **only by background compaction** (`create_image_layers`, `timeline.rs:5856`). The read path never creates images; a slow read only bumps metrics (`LAYERS_VISITED_WARN_THRESHOLD = 100` → rate-limited warning, no action).
- **Two-stage trigger:** a cheap gate (only re-check after `image_layer_creation_check_threshold (2) × checkpoint_distance (256MB)` = 512 MB of WAL, or a time threshold), then per key-partition, `count_deltas(range, img_lsn..lsn)` computes the *tallest stack of delta layers a read in that range could visit since the last image*; reimage when `≥ image_creation_threshold (3)`. Partitions are `compaction_target_size` (128 MB), generated hole-free so GC can prove coverage.
- **Placement LSN:** the L0/L1 boundary (everything below is already compacted), clamped ≥ gc_cutoff, *not* last_record_lsn.
- **Read termination:** layer search prefers image > delta at the same key; an image at LSN X floors the search; no layer below X is visited. A key completes on image or `will_init` record.
- **Materialized page cache: removed** (PR #8105, 2024-06): ~1% hit rate in production, invalidation bugs, complexity. Neon kept only an immutable-file block cache (no invalidation needed) + compute-side caching.
- **Throttling:** compaction loop each 20 s under global semaphores; image creation yields to L0 compaction when L0s pile past `image_creation_preempt_threshold (3) × compaction_threshold (10)` and resumes from a checkpointed `last_key`.
- **GC predicate:** a layer is deletable only when below both space (`gc_horizon` WAL-bytes) and time (`pitr_interval`) cutoffs **and** a newer image layer fully covers its key range (`image_layer_exists`). Images are what unlock deletion.

### B.3 Strata already has the hooks

- Reconstruction stops at the first `will_init` entry (`state.complete`); FPIs are stored `will_init=true, is_image=true`. An image at LSN ≤ request truncates the walk today.
- The file container is reusable as-is: `ValueRef` already encodes `is_image`/`will_init`; the summary block is versioned with 64 reserved bytes. An "image layer" is the same container holding one `BLCKSZ` image per key at one LSN (summary flag or new magic, format v2).
- `strata_reconstruct.c:252` and `strata_filemap.h:27` comments already reserve the design slot: a layer-kind flag on `StrataLayerDesc` plus stop-point semantics in the search.

### B.4 Proposed design

**B.4.1 Structural: image layers as a third layer kind.**
`StrataLayerDesc` gains `kind ∈ {L0_DELTA, L1_DELTA, IMAGE}` (replacing `is_l1`). An image layer covers `[key_start, key_end)` **at** `lsn_img` (`lsn_start == lsn_end == lsn_img`). Manifest v2 adds `IMG <filename>` lines (filename already encodes key range + LSN). Filemap keeps a per-key-sorted image array like L1s. Reconstruction changes in `StrataReconstructPage`:

1. Find the newest image layer covering `key` with `lsn_img ≤ request_lsn` → `floor_lsn` (0 if none).
2. Walk memtable → frozen → L0 → L1 as today, but skip layers with `lsn_end ≤ floor_lsn`, and inside `collect_from_delta` ignore entries with `lsn ≤ floor_lsn`.
3. If not complete after the walk, read the image at `floor_lsn` as the base (`is_image` semantics), apply the collected deltas.

This bounds every reconstruction to: deltas above the last covering image + one image read.

**B.4.2 Generation is asynchronous, in the compact worker.** Neon's experience is decisive here (see B.5 for the sync option's rejection). Policy transplanted with strata-sized units:

- **Cheap gate:** re-check only after `strata_image_check_distance` WAL since the last check (default `2 × strata_pool_size_mb`, i.e. two memtable generations ≈ Neon's 2 × checkpoint_distance), or on an idle-time clock.
- **Per-partition trigger:** partition the key space at `strata_target_file_size_mb` boundaries (compaction already computes L1 splits; reuse them). For each partition, count delta layers overlapping `(partition, last_img_lsn .. persisted_lsn)`; reimage when `≥ strata_image_creation_threshold` (default 3). With our filemap this count is trivial: L0s all overlap everything (count them all), L1s are disjoint per key (stack height comes from LSN-successive L1 generations; until the compaction redesign lands, this is just "number of L1 files covering the partition").
- **Placement LSN:** `persisted_lsn` at generation start (only persisted data; the memtable stays out so images are stable and regenerable). This is our analog of Neon's L0/L1 boundary.
- **Materialization:** per partition, iterate keys present in the covered layers (merge-iterate the file indexes, the machinery compaction's merge cursor already has), reconstruct each key at `lsn_img` via the normal `StrataReconstructPage`, write to `image_tmp_*`, fsync, rename, fsync dir, manifest update. Keys are naturally hole-free per partition because we enumerate from the layers themselves.
- **Throttling/preemption:** run in the compact worker after L0→L1 work; yield when `num_l0 ≥ strata_image_preempt_l0` (default `3 × strata_l0_compaction_trigger`), checkpoint `last_key` in worker state and resume next cycle. Rate-limit reconstruction batches (`vacuum_cost_delay`-style sleep) so image generation never competes with foreground I/O.
- **Crash safety:** images are **derived data**, regenerable from deltas at any time. A lost or torn image file (summary validation + CRC) is deleted and regenerated; it never gates `persisted_lsn` or WAL retention. This makes image generation the safest component in the system to be aggressive with.

**B.4.3 Read-cost feedback (the "longer than average" trigger).** Neon models cost at compaction time (`count_deltas`) and ignores live read latency. We should do the modeled trigger too (B.4.2; it is what guarantees the steady-state bound), but strata has one workload Neon doesn't: **TT sessions pin an arbitrary historical LSN** and hammer reconstructions at it, where no compaction-boundary image may exist. So add a lightweight feedback path:

- Readers already know `num_records` (chain length) per reconstruction; add elapsed time. Maintain an EWMA of both in shmem (`pg_strata_status` exposure).
- When a reconstruction has `num_records ≥ strata_image_feedback_chain` (default: same 3) **or** latency `> k ×` EWMA (default k=4), push `(partition, request_lsn)` into a small shmem ring (fixed 256 slots, overwrite-oldest, lock-free single-consumer). Cost on the read path: one atomic store, nothing else.
- The compact worker drains the ring and treats entries as **image candidates at the requested LSN**, deduped per (partition, lsn) with a per-cycle budget. For a TT session working at LSN X, the first few slow reads seed images at X; the rest of the session (and every future session traveling near X) reads image + short chains. Call these *anchor images*: they follow the same lifecycle as boundary images (derived, regenerable, GC-able once unused for `strata_image_anchor_ttl`).

**B.4.4 Synchronous materialization: evaluated and rejected for the store, salvaged per-backend.** The obvious sync design, where the reader writes the reconstructed image back into the memtable/layers, fails three ways in our architecture:

1. **Single-writer violation:** the memtable has exactly one writer (ingest worker); arbitrary backends inserting during reads means new locking on the hottest write path and invalidates the concurrency reasoning behind the memtable read-locking fix.
2. **(key,lsn) collision hazard:** an image injected at an existing delta's LSN collides in flush dedup (last-wins would *replace* the delta) and is rejected by the file-index's strict ordering; images would need artificial LSNs, which corrupts LSN semantics.
3. **It's the removed Neon cache in disguise:** write-back-on-slow-read is a materialized page cache with persistence; Neon measured ~1% hit rate and repeated invalidation bugs before deleting it.

What *is* worth having synchronously, later and optionally: a **per-backend TT page cache**, a small process-local LRU of `(key, travel_lsn) → page` for the current TT session (travel_lsn is fixed until reset, so no invalidation problem; memory bounded by a GUC). It papers over local-buffer eviction churn inside one session while anchor images (B.4.3) fix the cross-session, persistent case. Phase 3, only if profiling shows the ring+anchor path leaves a gap.

**B.4.5 GC tie-in (retention trimming preview).** Deletion predicate mirrors Neon: a delta layer becomes deletable when (a) `lsn_end` is below both the retention time cutoff and any space cutoff, **and** (b) an image layer at `lsn ≥ lsn_end` fully covers its key range. Boundary images from B.4.2 are exactly the covering set; the hole-free-per-partition property is what makes (b) checkable. This is why image layers are a prerequisite for retention trimming, and why B.4.2 should land before retention trimming starts.

### B.5 New GUCs (all SIGHUP unless noted)

| GUC | Default | Meaning |
|---|---|---|
| `strata_verify_reads` | `off` | `off/warn/error`: inline md-vs-reconstruction comparison |
| `strata_verify_sample` | `1.0` | fraction of eligible reads verified |
| `strata_image_creation_threshold` | `3` | delta-stack height per partition that triggers reimaging |
| `strata_image_check_distance` | `2 × pool size` | WAL bytes between image-trigger evaluations |
| `strata_image_preempt_l0` | `3 × l0_trigger` | L0 count at which image generation yields |
| `strata_image_feedback` | `on` | enable the slow-read feedback ring / anchor images |

### B.6 Phasing

- **Phase A (small, high value): read-path routing.** Remove the `io_method` FATAL, route normal `readv`/`nblocks`/`exists`/`maxcombine` to md, inline verify GUC + masked comparator, switch `make check` to `strata_verify_reads = error`. No layer-format changes. *Prerequisite ordering:* the snapshot refcount fix and the memtable read locking should land first or together, since verification keeps reconstruction hot on every test read.
- **Phase B: image layers.** Layer-kind flag, manifest v2, reconstruction floor semantics, compact-worker boundary-image generation with the two-stage trigger. Coordinate with the compaction redesign: if the L0→L1 merge is being rewritten anyway, emitting boundary images *during the merge pass* is nearly free (the merge already visits every key newest-first).
- **Phase C: feedback ring + anchor images.** EWMA metrics, shmem ring, compact-worker candidate handling, `pg_strata_status` columns.
- **Phase D (optional): per-backend TT page cache**, only if Phase C profiling shows residual intra-session churn.
- **Background verifier sweep** can land any time after Phase A; it shares the comparator.

### B.7 Open questions, resolved 2026-07-04

1. **Verify comparator scope → masked comparison.** Works on any cluster configuration and verifies every page; a strict `wal_log_hints` mode still needs masking (later hint changes in a checkpoint window aren't logged) while adding an operational requirement. One comparator, no config coupling.
2. **Anchor-image LSN granularity → quantized to layer boundaries.** A slow TT read enqueues an image candidate at the `lsn_end` of the layer containing its request LSN. The set of possible image LSNs becomes finite and structural, nearby TT sessions share images, anchor images need no special lifecycle (no TTL; same GC treatment as boundary images), and the residual chain is bounded by one layer's LSN span. Phases B and C share one generator; the feedback ring is just another candidate source.
3. **Image generation → separate pass first.** Folding into the compaction redesign couples the two riskiest storage-layer changes while bugfix work is landing in the same files. A separate generator consuming the layer map through existing interfaces is independently property-testable (images at LSN X must equal reconstruction at X); merge-time emission becomes a drop-in optimization once the new compaction lands.
4. **Relsize → keep eager key writes and the shmem cache.** TT needs the keys regardless; the cache simply drops off the normal-mode critical path (md is authoritative). Only the layer-reconstruction fallback in normal mode is removed.
5. **Bootstrap story → folded into Phase A as its first investigation task**: confirm nothing besides the initdb-data special case relies on reconstruct-first in normal mode before routing changes land.

**Sequencing note:** the snapshot refcount race and the unlocked memtable reads must be fixed before or together with enabling `strata_verify_reads = error` in the test suites; verification keeps reconstruction hot on every test read and would trip those races constantly.
