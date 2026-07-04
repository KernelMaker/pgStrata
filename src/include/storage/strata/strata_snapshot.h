/*-------------------------------------------------------------------------
 *
 * strata_snapshot.h
 *	  Snapshot: lock-free read snapshots of the layer map.
 *
 *	  An immutable snapshot of the file map (memtable + frozen memtables +
 *	  on-disk layers) protected by atomic reference counting.  Readers acquire a Snapshot
 *	  without blocking writers; writers install a new Snapshot
 *	  atomically after modifying the layer map.
 *
 *	  Eliminates the file_map LWLock entirely.  Per-layer LWLocks
 *	  (protecting the rbtree inside each in-memory layer) remain.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_snapshot.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_SNAPSHOT_H
#define STRATA_SNAPSHOT_H

#include "port/atomics.h"
#include "storage/strata/strata_filemap.h"

/* Number of pre-allocated snapshot slots in shared memory */
#define STRATA_MAX_SNAPSHOT_SLOTS		16

/*
 * StrataSnapshot: immutable snapshot of the layer map.
 *
 * Each slot is ~2.5 MB (256 L0 + 2048 L1 StrataLayerDesc + overhead).
 * 16 slots total = ~40 MB of shared memory.
 */
typedef struct StrataSnapshot
{
	uint64				version_number;		/* monotonically increasing */

	/* --- immutable snapshot of the file map --- */
	StrataMemTable   *memtable;
	StrataMemTable   *frozen_memtables[STRATA_MAX_FROZEN_MEMTABLES];
	int					num_frozen;

	/* L0: flush output (full key range), sorted by lsn_end descending */
	StrataLayerDesc		l0_layers[STRATA_MAX_L0_LAYERS];
	int					num_l0;

	/* L1: compaction output (narrow key range), sorted by key_start ascending */
	StrataLayerDesc		l1_layers[STRATA_MAX_L1_LAYERS];
	int					num_l1;

	/* Image layers, sorted by (key_start, lsn_start) ascending */
	StrataLayerDesc		image_layers[STRATA_MAX_IMAGE_LAYERS];
	int					num_images;

	/* --- reader reference counting (atomic, lock-free) --- */
	pg_atomic_uint32	refcount;
} StrataSnapshot;

/*
 * Acquire a reference to the current Snapshot (lock-free).
 *
 * Uses an optimistic protocol: atomically increment refcount, then
 * verify the slot is still current.  Practically never retries.
 *
 * Caller must call StrataReleaseSnapshot() when done.
 */
extern StrataSnapshot *StrataAcquireSnapshot(void);

/*
 * Release a Snapshot reference.
 *
 * If this was the last reader, tries to free any pools in
 * FLUSH_COMPLETE state that this snapshot referenced.
 */
extern void StrataReleaseSnapshot(StrataSnapshot *snap);

/*
 * Create the initial Snapshot from the current layer map state.
 *
 * Called once during StrataGlobalShmemInit, after the layer map and
 * open memtable are set up.  Must be called before any reads can happen.
 */
extern void StrataSnapshotInit(void);

/*
 * Snapshot the current authoritative layer map into a new snapshot slot
 * and publish it atomically.
 *
 * Caller must hold global_lock EXCLUSIVE.
 * Returns the new snapshot's version number.
 */
extern uint64 StrataSnapshotInstall(void);

/*
 * Try to free pools in FLUSH_COMPLETE state that no active snapshot references.
 *
 * Called after releasing a snapshot (if it was the last reader) and after
 * flush-complete installs a new snapshot.
 */
extern void StrataTryFreeCompletedPools(void);

#endif							/* STRATA_SNAPSHOT_H */
