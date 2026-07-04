/*-------------------------------------------------------------------------
 *
 * strata_snapshot.c
 *	  Snapshot: lock-free read snapshots of the layer map.
 *
 *	  Readers acquire a Snapshot via atomic refcount increment,
 *	  search it without holding any LWLock, then release it.
 *
 *	  Writers (freeze, flush-complete) modify the authoritative layer
 *	  map under global_lock, then snapshot it into a new snapshot slot and
 *	  publish atomically.  The old snapshot drains naturally as readers
 *	  release their references.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_snapshot.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "port/atomics.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/strata/strata_global.h"
#include "storage/strata/strata_snapshot.h"

#ifdef USE_ASSERT_CHECKING
/*
 * Debug flag: when true, the next StrataSnapshotInstall simulates a
 * concurrent reader's optimistic refcount increment on the slot it is
 * about to publish, at the point between slot selection and publication.
 * This is the window in which a reader that read a stale
 * current_snapshot_idx can touch the slot's refcount; the increment is
 * always paired with a decrement by that reader (either it keeps the
 * reference or undoes it after the re-check).  The inject clears the
 * flag so it fires exactly once.  Per-process BSS flag, same scoping
 * rules as strata_debug_fail_version_alloc.
 */
bool		strata_debug_snapshot_stale_reader = false;
#endif

/*
 * StrataAcquireSnapshot
 *		Lock-free acquisition of the current Snapshot.
 *
 * Protocol:
 *   1. Read current_snapshot_idx atomically
 *   2. Increment refcount on that slot
 *   3. Re-read current_snapshot_idx; if unchanged, success
 *   4. If changed (writer raced), undo and retry
 *
 * ABA safety: slot cannot be freed while we hold a reference (step 2
 * incremented refcount before a writer could see refcount=0).
 */
StrataSnapshot *
StrataAcquireSnapshot(void)
{
	for (;;)
	{
		uint32				idx;
		uint32				idx2;
		StrataSnapshot *snap;

		idx = pg_atomic_read_u32(&StrataGlobal->current_snapshot_idx);
		snap = &StrataGlobal->snapshot_slots[idx];

		/* Optimistic increment */
		pg_atomic_fetch_add_u32(&snap->refcount, 1);

		/* Verify still current */
		idx2 = pg_atomic_read_u32(&StrataGlobal->current_snapshot_idx);
		if (idx == idx2)
			return snap;

		/* Raced with a writer -- undo and retry */
		pg_atomic_fetch_sub_u32(&snap->refcount, 1);
	}
}

/*
 * StrataReleaseSnapshot
 *		Release a Snapshot reference.
 *
 * If this was the last reader on a non-current snapshot, attempt to free
 * any pools in FLUSH_COMPLETE state.
 */
void
StrataReleaseSnapshot(StrataSnapshot *snap)
{
	uint32	old;

	old = pg_atomic_fetch_sub_u32(&snap->refcount, 1);
	Assert(old > 0);

	if (old == 1)
	{
		/*
		 * We were the last reader.  Try to free completed pools.
		 * This is best-effort; if we don't free them now, the next
		 * snapshot install or release will.
		 */
		StrataTryFreeCompletedPools();
	}
}

/*
 * strata_copy_snapshot
 *		Copy the authoritative layer map into a Snapshot slot.
 *
 * Must be called with global_lock held or during single-threaded startup.
 */
static void
strata_copy_snapshot(StrataSnapshot *snap)
{
	StrataFileMap *map = &StrataGlobal->file_map;
	int				i;

	snap->memtable = map->memtable;

	snap->num_frozen = map->num_frozen;
	for (i = 0; i < map->num_frozen; i++)
		snap->frozen_memtables[i] = map->frozen_memtables[i];

	snap->num_l0 = map->num_l0;
	if (map->num_l0 > 0)
		memcpy(snap->l0_layers, map->l0_layers,
			   sizeof(StrataLayerDesc) * map->num_l0);

	snap->num_l1 = map->num_l1;
	if (map->num_l1 > 0)
		memcpy(snap->l1_layers, map->l1_layers,
			   sizeof(StrataLayerDesc) * map->num_l1);

	snap->num_images = map->num_images;
	if (map->num_images > 0)
		memcpy(snap->image_layers, map->image_layers,
			   sizeof(StrataLayerDesc) * map->num_images);
}

/*
 * strata_alloc_snapshot_slot
 *		Find a free snapshot slot (refcount=0 and not current).
 *
 * Must be called with global_lock held.
 * Returns NULL if all slots are busy (caller must back-pressure).
 */
static StrataSnapshot *
strata_alloc_snapshot_slot(int *slot_idx_out)
{
	uint32	current_idx;
	int		i;

	current_idx = pg_atomic_read_u32(&StrataGlobal->current_snapshot_idx);

	for (i = 0; i < STRATA_MAX_SNAPSHOT_SLOTS; i++)
	{
		StrataSnapshot *snap = &StrataGlobal->snapshot_slots[i];

		if ((uint32) i == current_idx)
			continue;			/* current snapshot, skip */

		if (pg_atomic_read_u32(&snap->refcount) == 0)
		{
			*slot_idx_out = i;
			return snap;
		}
	}

	*slot_idx_out = -1;
	return NULL;				/* all slots busy */
}

/*
 * StrataSnapshotInit
 *		Create the initial Snapshot (slot 0) from the current layer map.
 *
 * Called once during StrataGlobalShmemInit, after the layer map, open
 * layer, and persisted layers are set up.  Single-threaded context.
 */
void
StrataSnapshotInit(void)
{
	StrataSnapshot *snap;
	int					i;

	/* Initialize all slots */
	for (i = 0; i < STRATA_MAX_SNAPSHOT_SLOTS; i++)
	{
		memset(&StrataGlobal->snapshot_slots[i], 0, sizeof(StrataSnapshot));
		pg_atomic_init_u32(&StrataGlobal->snapshot_slots[i].refcount, 0);
	}

	/* Snapshot current map into slot 0 */
	snap = &StrataGlobal->snapshot_slots[0];
	snap->version_number = 0;
	strata_copy_snapshot(snap);

	/* Publish slot 0 as current */
	pg_atomic_init_u32(&StrataGlobal->current_snapshot_idx, 0);
	StrataGlobal->next_snapshot_version = 1;
}

/*
 * StrataSnapshotInstall
 *		Snapshot the authoritative layer map into a new snapshot slot and
 *		publish it atomically.
 *
 * Caller must hold global_lock EXCLUSIVE.
 *
 * If no free slot is available on the first attempt, releases
 * global_lock briefly to let concurrent readers drain, retries up
 * to STRATA_SNAPSHOT_INSTALL_RETRIES times.  Returns 0 only if all
 * retries are exhausted.
 */
#define STRATA_SNAPSHOT_INSTALL_RETRIES	3

uint64
StrataSnapshotInstall(void)
{
	StrataSnapshot *new_snap;
	int					new_idx;
	uint64				version;
	int					attempt;

	for (attempt = 0; attempt <= STRATA_SNAPSHOT_INSTALL_RETRIES; attempt++)
	{
		new_snap = strata_alloc_snapshot_slot(&new_idx);
		if (new_snap != NULL)
			break;

		if (attempt < STRATA_SNAPSHOT_INSTALL_RETRIES)
		{
			/*
			 * All slots busy -- release global_lock briefly so concurrent
			 * readers can complete StrataReleaseSnapshot and drain
			 * their refcounts.  Short spin avoids sleeping on a latch.
			 */
			LWLockRelease(&StrataGlobal->global_lock);
			pg_usleep(1000);	/* 1ms */
			LWLockAcquire(&StrataGlobal->global_lock, LW_EXCLUSIVE);
		}
	}

	if (new_snap == NULL)
	{
		elog(WARNING, "strata snapshot: all %d snapshot slots busy after %d retries, "
			 "cannot install new version",
			 STRATA_MAX_SNAPSHOT_SLOTS, STRATA_SNAPSHOT_INSTALL_RETRIES);
		return 0;
	}

	/* Snapshot current layer map */
	version = StrataGlobal->next_snapshot_version++;
	new_snap->version_number = version;
	strata_copy_snapshot(new_snap);

#ifdef USE_ASSERT_CHECKING
	if (strata_debug_snapshot_stale_reader)
	{
		pg_atomic_fetch_add_u32(&new_snap->refcount, 1);
		strata_debug_snapshot_stale_reader = false;
	}
#endif

	/*
	 * Do NOT reset the slot's refcount here.  strata_alloc_snapshot_slot
	 * already required refcount == 0 at selection time, and a reader that
	 * read a stale current_snapshot_idx may increment this slot's refcount
	 * at any moment between selection and publication.  Such a reader
	 * always pairs its increment with exactly one decrement (it either
	 * keeps the reference after its re-check, or undoes it); overwriting
	 * the count in between would erase the increment and let the paired
	 * decrement underflow the counter, permanently wedging the slot.
	 */

	/* Publish: memory barrier ensures snapshot is visible before index */
	pg_write_barrier();
	pg_atomic_write_u32(&StrataGlobal->current_snapshot_idx, (uint32) new_idx);

	return version;
}

/*
 * StrataTryFreeCompletedPools
 *		Scan pools in FLUSH_COMPLETE state and free those that no
 *		active Snapshot references.
 *
 * A pool in FLUSH_COMPLETE state has been flushed to disk but its
 * memory must stay valid until all snapshots that reference its layer are
 * released.  A snapshot references a pool's memtable if it appears
 * as the snapshot's memtable OR in its frozen_memtables[] array.
 *
 * Must acquire global_lock to prevent concurrent double-free:
 * multiple backends may call this simultaneously from
 * StrataReleaseSnapshot.  Uses LWLockConditionalAcquire so
 * callers never block; if the lock is busy, cleanup is deferred
 * to the next caller.
 */
void
StrataTryFreeCompletedPools(void)
{
	int		p;

	if (!LWLockConditionalAcquire(&StrataGlobal->global_lock, LW_EXCLUSIVE))
		return;			/* someone else is working, defer */

	for (p = 0; p < StrataGlobal->num_pools; p++)
	{
		StrataPoolSlot *slot = &StrataGlobal->slots[p];
		bool			referenced = false;
		int				s;

		if (slot->state != STRATA_POOL_FLUSH_COMPLETE)
			continue;

		/*
		 * Check if ANY live snapshot (current, or refcount > 0) still
		 * references this pool's layer, either as its memtable
		 * (from before the freeze) or in its frozen_memtables[] (from
		 * after the freeze but before flush-complete).
		 */
		for (s = 0; s < STRATA_MAX_SNAPSHOT_SLOTS; s++)
		{
			StrataSnapshot *snap = &StrataGlobal->snapshot_slots[s];
			uint32	current_idx = pg_atomic_read_u32(&StrataGlobal->current_snapshot_idx);
			int		f;

			/* Skip dead snapshots (not current, refcount=0) */
			if ((uint32) s != current_idx &&
				pg_atomic_read_u32(&snap->refcount) == 0)
				continue;

			/* Check memtable */
			if (snap->memtable == slot->memtable)
			{
				referenced = true;
				break;
			}

			/* Check frozen_memtables[] */
			for (f = 0; f < snap->num_frozen; f++)
			{
				if (snap->frozen_memtables[f] == slot->memtable)
				{
					referenced = true;
					break;
				}
			}

			if (referenced)
				break;
		}

		if (!referenced)
		{
			StrataMemTableDestroy(slot->memtable);
			StrataMemPoolReset(&slot->pool);
			slot->memtable = NULL;
			slot->state = STRATA_POOL_FREE;

			/* Wake ingest worker if it's stalled waiting for a free pool */
			if (StrataGlobal->ingest_worker_latch != NULL)
				SetLatch(StrataGlobal->ingest_worker_latch);
		}
	}

	LWLockRelease(&StrataGlobal->global_lock);
}
