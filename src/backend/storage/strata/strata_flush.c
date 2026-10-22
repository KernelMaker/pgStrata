/*-------------------------------------------------------------------------
 *
 * strata_flush.c
 *	  Layer flush: freeze in-memory layer and write to delta layer file.
 *
 *	  Three entry points:
 *	    StrataFlushLayerAtLsn()  - synchronous combined path (startup, tests)
 *	    StrataFreezeAndEnqueue() - steps 1-3 + enqueue for background flush
 *	    StrataFlushFrozenLayer() - steps 4-7 (used by flush worker)
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_flush.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/xlog.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/strata/strata_global.h"
#include "storage/strata/strata_memtable.h"
#include "storage/strata/strata_filemap.h"
#include "storage/strata/strata_delta_layer.h"
#include "storage/strata/strata_flush.h"
#include "storage/strata/strata_key.h"
#include "storage/strata/strata_storage.h"
#include "storage/strata/strata_snapshot.h"


/*
 * Visitor callback for StrataMemTableIterate: writes each entry
 * to the delta layer writer.
 *
 * [Zhao] BUG (DONE): Keeps the FIRST (oldest) entry, drops later ones.
 * For relsize, the last entry is the correct one (largest nblocks).
 * Example: WAL record touches blocks 0 and 5 of the same relation,
 * producing relsize=1 then relsize=6 at the same (key, lsn).
 * Dedup keeps relsize=1, drops relsize=6.  Fix: buffer the
 * previous entry and only write it when (key, lsn) changes, so
 * the last value wins.
 * [Zhao] Fixed: buffer each entry as "pending", write only when the next
 * entry has a different (key, lsn).  flush_write_pending() called after
 * iteration to emit the final entry.  Last value at each (key, lsn) wins.
 */
typedef struct FlushVisitorState
{
	StrataMemTable		*source_layer;
	StrataDeltaLayerWriter	*writer;
	int						 num_written;
	int						 num_deduped;
	StrataKey				 key_min;
	StrataKey				 key_max;
	bool					 has_keys;
	/* Buffered pending entry: written when (key, lsn) changes */
	StrataKey				 pending_key;
	XLogRecPtr				 pending_lsn;
	char					*pending_buf;
	uint32					 pending_len;
	bool					 pending_will_init;
	bool					 pending_is_image;
	bool					 has_pending;
} FlushVisitorState;

/*
 * flush_write_pending - write the buffered pending entry to the delta layer.
 * Must be called after iteration completes to flush the final entry.
 */
static void
flush_write_pending(FlushVisitorState *state)
{
	if (!state->has_pending)
		return;

	StrataDeltaLayerWriterPut(state->writer, &state->pending_key,
							  state->pending_lsn, state->pending_buf,
							  state->pending_len, state->pending_will_init,
							  state->pending_is_image);

	if (state->pending_buf)
	{
		pfree(state->pending_buf);
		state->pending_buf = NULL;
	}

	/* Track key range */
	if (!state->has_keys)
	{
		state->key_min = state->pending_key;
		state->key_max = state->pending_key;
		state->has_keys = true;
	}
	else
	{
		if (StrataKeyCmp(&state->pending_key, &state->key_min) < 0)
			state->key_min = state->pending_key;
		if (StrataKeyCmp(&state->pending_key, &state->key_max) > 0)
			state->key_max = state->pending_key;
	}

	state->num_written++;
	state->has_pending = false;
}

static bool
flush_visitor(const StrataKey *key,
			  XLogRecPtr lsn,
			  StrataMemTableEntry entry,
			  void *arg)
{
	FlushVisitorState *state = (FlushVisitorState *) arg;
	uint32		data_len = StrataMemTableEntryGetLen(entry);
	bool		will_init = StrataMemTableEntryGetWillInit(entry);
	bool		is_image = StrataMemTableEntryGetIsImage(entry);
	char	   *buf = NULL;

	/*
	 * Deduplicate: if this entry has the same (key, lsn) as the pending
	 * entry, discard the pending one and replace with this (newer) entry.
	 * The last value at each (key, lsn) wins.
	 */
	if (state->has_pending &&
		StrataKeyEq(key, &state->pending_key) &&
		lsn == state->pending_lsn)
	{
		/* Discard the pending entry */
		if (state->pending_buf)
		{
			pfree(state->pending_buf);
			state->pending_buf = NULL;
		}
		state->num_deduped++;
	}
	else
	{
		/* New (key, lsn): flush the previous pending entry first */
		flush_write_pending(state);
	}

	/* Read the blob data from the source layer */
	if (data_len > 0)
	{
		buf = palloc(data_len);
		if (StrataMemTableReadData(state->source_layer,
									  StrataMemTableEntryGetPos(entry),
									  data_len, buf) != 0)
		{
			pfree(buf);
			elog(WARNING, "strata flush: failed to read blob data");
			return false;
		}
	}

	/* Buffer as pending */
	state->pending_key = *key;
	state->pending_lsn = lsn;
	state->pending_buf = buf;
	state->pending_len = data_len;
	state->pending_will_init = will_init;
	state->pending_is_image = is_image;
	state->has_pending = true;

	return true;			/* continue iteration */
}

/* ----------------------------------------------------------------
 *	Flush queue helpers
 * ----------------------------------------------------------------
 */

/*
 * Enqueue a pool slot index for background flush.
 * Caller must hold global_lock.
 */
static void
flush_queue_enqueue(int pool_idx)
{
	Assert(StrataGlobal->flush_queue_count < StrataGlobal->num_pools);

	StrataGlobal->flush_queue[StrataGlobal->flush_queue_tail] = pool_idx;
	StrataGlobal->flush_queue_tail =
		(StrataGlobal->flush_queue_tail + 1) % STRATA_NUM_POOLS_MAX;
	StrataGlobal->flush_queue_count++;
}

/*
 * Dequeue a pool slot index for flushing.
 * Caller must hold global_lock.
 * Returns -1 if queue is empty.
 */
int
strata_flush_queue_dequeue(void)
{
	int		idx;

	if (StrataGlobal->flush_queue_count == 0)
		return -1;

	idx = StrataGlobal->flush_queue[StrataGlobal->flush_queue_head];
	StrataGlobal->flush_queue_head =
		(StrataGlobal->flush_queue_head + 1) % STRATA_NUM_POOLS_MAX;
	StrataGlobal->flush_queue_count--;
	return idx;
}

/* ----------------------------------------------------------------
 *	Steps 1-3: Freeze and enqueue
 * ----------------------------------------------------------------
 */

/*
 * StrataFreezeAndEnqueue
 *		Freeze the current open memtable, add to frozen_memtables[], create
 *		a new open memtable, and enqueue the frozen slot for background flush.
 *
 * Returns the pool slot index that was frozen, STRATA_FREEZE_NO_WAL when
 * the freeze would cover no WAL, or STRATA_FREEZE_NO_POOL when no free
 * pool slot exists (and for the other, unexpected, failures).
 */
int
StrataFreezeAndEnqueue(XLogRecPtr freeze_lsn)
{
	StrataMemTable   *old_layer;
	StrataPoolSlot	   *old_slot;
	StrataPoolSlot	   *new_slot;
	StrataMemTable   *new_layer;
	int					old_idx;
	int					new_idx;

	if (!strata_enabled || StrataGlobal == NULL)
		return -1;

	old_layer = StrataGlobal->file_map.memtable;
	if (old_layer == NULL)
		return -1;

	/* Resolve freeze LSN */
	if (freeze_lsn == InvalidXLogRecPtr)
	{
		freeze_lsn = StrataGlobal->ingested_lsn;
		if (freeze_lsn == InvalidXLogRecPtr)
			freeze_lsn = 1;
	}

	/*
	 * Refuse a freeze that would cover no WAL: the memtable opened at
	 * this LSN (or later), so the resulting layer would have an empty
	 * LSN range.  Entries can land in the pool without ingested_lsn
	 * advancing (e.g. the SLRU sync-ingest fallback), and a mid-record
	 * rotation of the database-copy path opens the memtable past the
	 * record's end, so a non-empty pool does not imply progress.  Only
	 * ingesting more WAL clears this; it is reported distinctly so the
	 * ingest worker does not wait for it.
	 */
	if (freeze_lsn <= old_layer->start_lsn)
		return STRATA_FREEZE_NO_WAL;

	/*
	 * Step 1: Find a FREE pool slot BEFORE freezing.  If no free pool
	 * is available, return -1 without modifying any state.  The caller
	 * waits on pool_free_cv and retries.
	 */
	old_idx = StrataGlobal->active_pool_idx;
	new_idx = -1;
	{
		int		j;

		for (j = 1; j < StrataGlobal->num_pools; j++)
		{
			int		candidate = (old_idx + j) % StrataGlobal->num_pools;

			if (StrataGlobal->slots[candidate].state == STRATA_POOL_FREE)
			{
				new_idx = candidate;
				break;
			}
		}
	}

	if (new_idx < 0)
		return -1;

	/* Step 2: Freeze the open memtable (safe; we have a replacement) */
	LWLockAcquire(&old_layer->lock, LW_EXCLUSIVE);
	if (old_layer->frozen)
	{
		LWLockRelease(&old_layer->lock);
		elog(WARNING, "strata freeze: layer already frozen");
		return -1;
	}
	StrataMemTableFreeze(old_layer, freeze_lsn);
	LWLockRelease(&old_layer->lock);

	/* Mark pool slot as frozen */
	old_slot = &StrataGlobal->slots[old_idx];
	old_slot->state = STRATA_POOL_FROZEN;
	old_slot->freeze_lsn = freeze_lsn;

	new_slot = &StrataGlobal->slots[new_idx];
	StrataMemPoolReset(&new_slot->pool);
	new_slot->state = STRATA_POOL_ACTIVE;

	new_layer = StrataMemTableCreate(&new_slot->pool,
										NULL,	/* shmem mode */
										RootStrataTimelineId,
										freeze_lsn,
										new_idx);
	new_slot->memtable = new_layer;

	/*
	 * Step 3: Update authoritative layer map, enqueue, and install
	 * new Snapshot, all under global_lock.
	 */
	LWLockAcquire(&StrataGlobal->global_lock, LW_EXCLUSIVE);
	StrataFileMapAddFrozen(&StrataGlobal->file_map, old_layer);
	StrataGlobal->file_map.memtable = new_layer;
	StrataGlobal->active_pool_idx = new_idx;
	flush_queue_enqueue(old_idx);
	StrataSnapshotInstall();
	LWLockRelease(&StrataGlobal->global_lock);

	/* Wake the flush worker */
	if (StrataGlobal->flush_worker_latch != NULL)
		SetLatch(StrataGlobal->flush_worker_latch);

	return old_idx;
}

/* ----------------------------------------------------------------
 *	Steps 4-7: Flush a frozen layer to disk
 * ----------------------------------------------------------------
 */

/*
 * StrataFlushFrozenLayer
 *		Write a frozen pool slot's in-memory layer to a delta layer file,
 *		register it, advance persisted_lsn, and release the pool.
 *
 * Returns the number of entries flushed, or -1 on error.
 */
int
StrataFlushFrozenLayer(StrataPoolSlot *slot)
{
	StrataMemTable   *old_layer;
	char				layer_filename[MAXPGPATH];
	char				layer_filepath[MAXPGPATH];
	StrataDeltaLayerWriter *writer;
	FlushVisitorState	state;
	StrataLayerDesc		desc;
	XLogRecPtr			freeze_lsn;

	old_layer = slot->memtable;
	freeze_lsn = slot->freeze_lsn;

	Assert(old_layer != NULL);
	Assert(old_layer->frozen);
	Assert(slot->state == STRATA_POOL_FROZEN ||
		   slot->state == STRATA_POOL_FLUSHING);

	slot->state = STRATA_POOL_FLUSHING;

	/* Step 4: Write the frozen layer to a delta layer file */
	{
		uint32	file_id = pg_atomic_fetch_add_u32(&StrataGlobal->next_layer_file_id, 1);

		StrataStorageDeltaLayerFilename(&StrataKeyMin, &StrataKeyMax,
										 old_layer->start_lsn,
										 old_layer->end_lsn,
										 file_id,
										 layer_filename, sizeof(layer_filename));
	}

	StrataStorageLayerPath(&StrataGlobal->storage,
							RootStrataTimelineId,
							layer_filename,
							layer_filepath, sizeof(layer_filepath));

	StrataStorageCreateTimeline(&StrataGlobal->storage,
								 RootStrataTimelineId);

	writer = StrataDeltaLayerWriterCreate(layer_filepath,
										   RootStrataTimelineId,
										   &StrataKeyMin,
										   &StrataKeyMax,
										   old_layer->start_lsn,
										   old_layer->end_lsn);
	if (writer == NULL)
	{
		elog(WARNING, "strata flush: failed to create delta layer writer");
		slot->state = STRATA_POOL_FROZEN;
		return -1;
	}

	memset(&state, 0, sizeof(state));
	state.source_layer = old_layer;
	state.writer = writer;

	StrataMemTableIterate(old_layer, flush_visitor, &state);
	flush_write_pending(&state);

	if (StrataDeltaLayerWriterFinish(writer) != 0)
	{
		elog(WARNING, "strata flush: failed to finish delta layer");
		slot->state = STRATA_POOL_FROZEN;
		return -1;
	}

	/*
	 * Step 5: Register the new delta layer in the layer map, remove the
	 * frozen layer, and install a new Snapshot, all under global_lock.
	 */
	memset(&desc, 0, sizeof(desc));
	desc.key_start = StrataKeyMin;
	desc.key_end = StrataKeyMax;
	desc.lsn_start = old_layer->start_lsn;
	desc.lsn_end = old_layer->end_lsn;
	desc.kind = STRATA_LAYER_L0;	/* flush output */
	desc.timeline_id = RootStrataTimelineId;
	strlcpy(desc.filepath, layer_filepath, MAXPGPATH);

	{
		bool	signal_compact;

		LWLockAcquire(&StrataGlobal->global_lock, LW_EXCLUSIVE);
		StrataFileMapInsert(&StrataGlobal->file_map, &desc);
		StrataFileMapRemoveFrozen(&StrataGlobal->file_map, old_layer);
		StrataSnapshotInstall();
		StrataWriteLayerManifest();
		signal_compact = (strata_l0_compaction_trigger > 0 &&
						  StrataGlobal->file_map.num_l0 >= strata_l0_compaction_trigger);
		LWLockRelease(&StrataGlobal->global_lock);

		/* Signal compact worker if L0 threshold reached */
		if (signal_compact && StrataGlobal->compact_worker_latch != NULL)
			SetLatch(StrataGlobal->compact_worker_latch);
	}

	/*
	 * Step 6: Advance persisted LSN.
	 *
	 * freeze_lsn is always set to ingested_lsn at freeze time (a clean
	 * record boundary), so persisted_lsn <= ingested_lsn holds naturally.
	 */
	StrataAdvancePersistedLsn(freeze_lsn);

	/*
	 * Persist ingested_lsn alongside the delta layer.
	 * ts-lsn entries are now part of the layer store (flushed with
	 * the delta layer above), so no separate persistence needed.
	 */
	StrataPersistIngestedLsn();

	/*
	 * Step 7: Mark pool as FLUSH_COMPLETE.
	 *
	 * The pool memory must stay valid until all Snapshots that
	 * reference this layer in their frozen_memtables[] are released.
	 * StrataTryFreeCompletedPools (called on snapshot release and here)
	 * will reclaim the pool once it's safe.
	 */
	slot->state = STRATA_POOL_FLUSH_COMPLETE;
	StrataTryFreeCompletedPools();

	elog(LOG, "strata flush: wrote %d entries to delta layer %s",
		 state.num_written, layer_filename);

	return state.num_written;
}

/* ----------------------------------------------------------------
 *	Synchronous combined path
 * ----------------------------------------------------------------
 */

/*
 * StrataFlushLayer
 *		Convenience wrapper: flush using ingested_lsn as freeze LSN.
 */
int
StrataFlushLayer(void)
{
	return StrataFlushLayerAtLsn(InvalidXLogRecPtr);
}

/*
 * StrataFlushLayerAtLsn
 *		Synchronous flush: freeze + write + register in one call.
 *
 * Used during startup WAL catch-up and by the test SQL function.
 * Equivalent to StrataFreezeAndEnqueue() + StrataFlushFrozenLayer()
 * but without the queue (direct call).
 *
 * [Zhao] TODO: No global concurrency guard.  If a test backend calls
 * strata_flush_layer() while the ingest worker calls StrataFreezeAndEnqueue,
 * both race on the same pool state.  Currently safe: the per-memtable
 * LWLock on the freeze step serializes them; the loser sees frozen=true
 * and returns -1 before touching any slot.  Consider adding an atomic
 * flag to make the mutual exclusion explicit and suppress the benign
 * "layer already frozen" WARNING.
 */
int
StrataFlushLayerAtLsn(XLogRecPtr freeze_lsn)
{
	StrataMemTable   *old_layer;
	StrataPoolSlot	   *old_slot;
	StrataPoolSlot	   *new_slot;
	StrataMemTable   *new_layer;
	int					old_idx;
	int					new_idx;
	int					result;

	if (!strata_enabled || StrataGlobal == NULL)
		return -1;

	old_layer = StrataGlobal->file_map.memtable;
	if (old_layer == NULL)
		return -1;

	/* Resolve freeze LSN */
	if (freeze_lsn == InvalidXLogRecPtr)
	{
		freeze_lsn = StrataGlobal->ingested_lsn;
		if (freeze_lsn == InvalidXLogRecPtr)
			freeze_lsn = 1;
	}

	/*
	 * Nothing ingested since the memtable opened: there is no WAL range
	 * to flush.  Freezing here would produce a layer with an empty LSN
	 * range (and trip the start_lsn < end_lsn invariant), so report
	 * success with zero entries instead.
	 */
	if (freeze_lsn <= old_layer->start_lsn)
		return 0;

	/*
	 * Step 1: Find a FREE pool slot BEFORE freezing.
	 */
	old_idx = StrataGlobal->active_pool_idx;
	new_idx = -1;
	{
		int		j;

		for (j = 1; j < StrataGlobal->num_pools; j++)
		{
			int		candidate = (old_idx + j) % StrataGlobal->num_pools;

			if (StrataGlobal->slots[candidate].state == STRATA_POOL_FREE)
			{
				new_idx = candidate;
				break;
			}
		}
	}

	if (new_idx < 0)
	{
		elog(WARNING, "strata flush: no free pool slot available");
		return -1;
	}

	/* Step 2: Freeze the open memtable (safe; we have a replacement) */
	LWLockAcquire(&old_layer->lock, LW_EXCLUSIVE);
	if (old_layer->frozen)
	{
		LWLockRelease(&old_layer->lock);
		elog(WARNING, "strata flush: layer already frozen");
		return -1;
	}
	StrataMemTableFreeze(old_layer, freeze_lsn);
	LWLockRelease(&old_layer->lock);

	old_slot = &StrataGlobal->slots[old_idx];
	old_slot->state = STRATA_POOL_FROZEN;
	old_slot->freeze_lsn = freeze_lsn;

	new_slot = &StrataGlobal->slots[new_idx];
	StrataMemPoolReset(&new_slot->pool);
	new_slot->state = STRATA_POOL_ACTIVE;

	new_layer = StrataMemTableCreate(&new_slot->pool,
										NULL,	/* shmem mode */
										RootStrataTimelineId,
										freeze_lsn,
										new_idx);
	new_slot->memtable = new_layer;

	/*
	 * Step 3: Update authoritative layer map, swap open memtable,
	 * and install new Snapshot, all under global_lock.
	 */
	LWLockAcquire(&StrataGlobal->global_lock, LW_EXCLUSIVE);
	StrataFileMapAddFrozen(&StrataGlobal->file_map, old_layer);
	StrataGlobal->file_map.memtable = new_layer;
	StrataGlobal->active_pool_idx = new_idx;
	StrataSnapshotInstall();
	LWLockRelease(&StrataGlobal->global_lock);

	/*
	 * Steps 4-7: Synchronous: write delta file, register, advance LSN,
	 * reset pool.  Blocks the caller during disk I/O.
	 */
	result = StrataFlushFrozenLayer(old_slot);

	return result;
}
