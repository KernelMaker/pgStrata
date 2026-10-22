/*-------------------------------------------------------------------------
 *
 * strata_reconstruct.c
 *	  Page reconstruction for the Strata storage engine.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_reconstruct.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "storage/lwlock.h"
#include "storage/strata/strata_global.h"
#include "storage/strata/strata_key.h"
#include "storage/strata/strata_reconstruct.h"
#include "storage/strata/strata_snapshot.h"
#include "storage/strata/strata_delta_layer.h"

#define INITIAL_RECORDS_CAPACITY	8

/* Per-backend flag: set when StrataReconstructPage returns false due to redo failure */
bool		StrataReconstructRedoFailed = false;

/* Per-backend diagnostic: image floor LSN used by the last reconstruction */
XLogRecPtr	StrataReconstructLastFloorLsn = InvalidXLogRecPtr;

void
StrataReconstructStateInit(StrataReconstructState *state)
{
	memset(state, 0, sizeof(StrataReconstructState));
	state->max_records = INITIAL_RECORDS_CAPACITY;
	state->records = palloc0(sizeof(StrataReconstructRecord) * state->max_records);
	state->complete = false;
}

void
StrataReconstructStateFree(StrataReconstructState *state)
{
	int		i;

	for (i = 0; i < state->num_records; i++)
	{
		if (state->records[i].data)
			pfree(state->records[i].data);
	}
	pfree(state->records);
}

/*
 * Add a record to the reconstruction state.
 */
static void
reconstruct_add_record(StrataReconstructState *state,
					   XLogRecPtr lsn,
					   const char *data, uint32 len,
					   bool will_init, bool is_image)
{
	StrataReconstructRecord *rec;

	/* Grow if needed */
	if (state->num_records >= state->max_records)
	{
		state->max_records *= 2;
		state->records = repalloc(state->records,
								  sizeof(StrataReconstructRecord) * state->max_records);
	}

	rec = &state->records[state->num_records];
	rec->lsn = lsn;
	rec->len = len;
	rec->will_init = will_init;
	rec->is_image = is_image;

	if (len > 0)
	{
		rec->data = palloc(len);
		memcpy(rec->data, data, len);
	}
	else
	{
		rec->data = NULL;
	}

	state->num_records++;

	if (will_init)
		state->complete = true;
}

/*
 * Collect ALL matching entries from an in-memory layer, newest first.
 *
 * Iterates the versions array from newest to oldest, adding each record
 * to the reconstruction state, until a will_init entry is found (which
 * marks the state as complete).
 *
 * Entries at lsn <= floor_lsn are skipped: an image layer at floor_lsn
 * supplies the page state below that point.
 */
static void
collect_from_inmem_all(StrataReconstructState *state,
					   StrataMemTable *layer,
					   const StrataKey *key,
					   XLogRecPtr lsn,
					   XLogRecPtr floor_lsn)
{
	StrataLsnEntry *versions;
	int				nversions;
	int				i;
	bool			locked = false;

	/*
	 * Hold the layer lock across the rbtree search AND the iteration of
	 * the returned versions array: a concurrent StrataMemTablePut may
	 * rotate rbtree nodes and swap node->versions to a new allocation
	 * when the array grows, so the pointer is only stable under the lock.
	 * The blob bytes themselves are append-only and never move, but each
	 * entry's (lsn, index_entry) must be read from a stable array.
	 *
	 * Some ingest-side callers reconstruct while already holding this
	 * lock in exclusive mode; taking it again would self-deadlock, so
	 * acquire only when not already held.  File mode is single-process
	 * (standalone tests) and needs no locking.
	 */
	if (layer->shmem_mode && !LWLockHeldByMe(&layer->lock))
	{
		LWLockAcquire(&layer->lock, LW_SHARED);
		locked = true;
	}

	nversions = StrataMemTableCollect(layer, key, lsn, &versions);
	if (nversions == 0)
	{
		if (locked)
			LWLockRelease(&layer->lock);
		return;
	}

	/* Process from newest to oldest */
	for (i = nversions - 1; i >= 0 && !state->complete; i--)
	{
		StrataMemTableEntry entry = versions[i].index_entry;
		XLogRecPtr	entry_lsn = versions[i].lsn;
		uint64		pos = StrataMemTableEntryGetPos(entry);
		uint32		len = StrataMemTableEntryGetLen(entry);
		bool		will_init = StrataMemTableEntryGetWillInit(entry);
		bool		is_image = StrataMemTableEntryGetIsImage(entry);
		char	   *buf;

		if (entry_lsn <= floor_lsn)
			break;				/* image floor covers everything below */

		if (len > 0)
		{
			buf = palloc(len);
			if (StrataMemTableReadData(layer, pos, len, buf) != 0)
			{
				pfree(buf);
				elog(WARNING, "strata reconstruct: failed to read from in-memory layer");
				continue;
			}
			reconstruct_add_record(state, entry_lsn, buf, len,
								   will_init, is_image);
			pfree(buf);
		}
		else
		{
			reconstruct_add_record(state, entry_lsn, NULL, 0,
								   will_init, is_image);
		}
	}

	if (locked)
		LWLockRelease(&layer->lock);
}

/*
 * Collect data from an on-disk delta layer.
 *
 * Uses StrataDeltaLayerCollect to find all entries for the given key
 * with LSN <= requested LSN, rather than just doing exact-match search.
 *
 * Entries at lsn <= floor_lsn are skipped: an image layer at floor_lsn
 * supplies the page state below that point.
 */
static void
collect_from_delta(StrataReconstructState *state,
				   StrataLayerDesc *ld,
				   const StrataKey *key,
				   XLogRecPtr lsn,
				   XLogRecPtr floor_lsn)
{
	StrataDeltaLayerReader reader;
	StrataDeltaCollectResult collected;
	int			i;

	if (StrataDeltaLayerReaderOpen(&reader, ld->filepath) != 0)
		return;

	memset(&collected, 0, sizeof(collected));
	StrataDeltaLayerCollect(&reader, key, lsn, &collected);

	/*
	 * Process collected entries from newest to oldest (reverse order)
	 * since entries are in LSN ascending order from the visitor.
	 */
	for (i = collected.num_entries - 1; i >= 0; i--)
	{
		uint64		offset = StrataValueRefGetOffset(collected.entries[i].valueref);
		bool		will_init = StrataValueRefGetWillInit(collected.entries[i].valueref);
		bool		is_image = StrataValueRefGetIsImage(collected.entries[i].valueref);
		int			data_len;
		char	   *buf;

		if (collected.entries[i].lsn <= floor_lsn)
			break;				/* image floor covers everything below */

		/* Two-pass read: first get length, then allocate and read */
		data_len = StrataDeltaLayerReadBlob(&reader, offset, NULL, 0);
		if (data_len < 0)
			continue;

		if (data_len > 0)
		{
			buf = palloc(data_len);
			StrataDeltaLayerReadBlob(&reader, offset, buf, (uint32) data_len);
			reconstruct_add_record(state, collected.entries[i].lsn,
								   buf, (uint32) data_len,
								   will_init, is_image);
			pfree(buf);
		}
		else
		{
			reconstruct_add_record(state, collected.entries[i].lsn,
								   NULL, 0, will_init, is_image);
		}

		if (state->complete)
			break;
	}

	if (collected.entries)
		pfree(collected.entries);

	StrataDeltaLayerReaderClose(&reader);
}

bool
StrataReconstructPage(const StrataKey *key,
					  XLogRecPtr lsn,
					  char *page_buffer,
					  StrataRedoFn redo_fn,
					  void *redo_arg)
{
	StrataReconstructState state;
	StrataSnapshot *snap;
	XLogRecPtr	floor_lsn = InvalidXLogRecPtr;
	XLogRecPtr	used_floor_lsn = InvalidXLogRecPtr;
	char	   *floor_image = NULL;
	int			start_idx;
	int			i;

	StrataReconstructRedoFailed = false;
	StrataReconstructLastFloorLsn = InvalidXLogRecPtr;

	StrataReconstructStateInit(&state);
	memset(page_buffer, 0, BLCKSZ);

	/*
	 * Phase 1: Search newest to oldest, collect entries.
	 *
	 * Acquire a snapshot (lock-free atomic refcount).
	 * Search the snapshot's layers without holding any LWLock on
	 * the layer map.  Per-layer LWLocks are still used for in-memory
	 * layer rbtree access.
	 */
	snap = StrataAcquireSnapshot();

	/*
	 * Image floor: if the newest image layer covering this key at or
	 * below the request LSN actually contains the key, its page image
	 * replaces everything at lsn <= lsn_img, so the delta walk can skip
	 * all older layers and entries.
	 *
	 * The floor is established per key, not per key range: a covering
	 * image may lack the key (it did not exist at lsn_img, or its chain
	 * could not be reconstructed at generation time), in which case the
	 * key's older deltas are still required and no floor applies.  Only
	 * relation and SLRU block keys are materialized in image layers.
	 * If the image bytes cannot be read, reconstruct from the full delta
	 * chain instead, which is correct but slower, and let the WARNING
	 * from the reader surface the damaged file.
	 */
	if (snap->num_images > 0 &&
		(StrataKeyIsRelBlockKey(key) || StrataKeyIsSlruBlockKey(key)))
	{
		StrataLayerDesc *best = NULL;

		for (i = 0; i < snap->num_images; i++)
		{
			StrataLayerDesc *img = &snap->image_layers[i];

			if (img->lsn_start > lsn)
				continue;
			if (StrataKeyCmp(key, &img->key_start) < 0 ||
				StrataKeyCmp(key, &img->key_end) >= 0)
				continue;
			if (best == NULL || img->lsn_start > best->lsn_start)
				best = img;
		}

		if (best != NULL)
		{
			StrataDeltaLayerReader reader;
			uint64		valueref;

			if (StrataDeltaLayerReaderOpen(&reader, best->filepath) == 0)
			{
				/*
				 * Every image entry is stored at exactly the layer's
				 * lsn_img, so search at that LSN: the underlying B-tree
				 * lookup is an exact (key, lsn) match.
				 */
				if (StrataDeltaLayerSearch(&reader, key, best->lsn_start,
										   &valueref))
				{
					uint64	offset = StrataValueRefGetOffset(valueref);
					int		data_len;

					data_len = StrataDeltaLayerReadBlob(&reader, offset,
														NULL, 0);
					if (data_len == BLCKSZ)
					{
						floor_image = palloc(BLCKSZ);
						if (StrataDeltaLayerReadBlob(&reader, offset,
													 floor_image,
													 BLCKSZ) == BLCKSZ)
							floor_lsn = best->lsn_start;
						else
						{
							pfree(floor_image);
							floor_image = NULL;
						}
					}
					else if (data_len >= 0)
						elog(WARNING, "strata reconstruct: image entry has unexpected length %d in \"%s\"",
							 data_len, best->filepath);
				}
				StrataDeltaLayerReaderClose(&reader);
			}
		}
	}

	/* Check in-memory layers: collect ALL matching entries */
	if (snap->memtable != NULL)
	{
		collect_from_inmem_all(&state, snap->memtable, key, lsn, floor_lsn);
		if (state.complete)
		{
			StrataReleaseSnapshot(snap);
			goto reconstruct;
		}
	}

	for (i = snap->num_frozen - 1; i >= 0 && !state.complete; i--)
	{
		collect_from_inmem_all(&state, snap->frozen_memtables[i], key, lsn,
							   floor_lsn);
	}

	/*
	 * Check L0 on-disk layers (must search all; full key range overlap).
	 * Layers entirely at or below the image floor are skipped.
	 */
	for (i = 0; i < snap->num_l0 && !state.complete; i++)
	{
		StrataLayerDesc *ld = &snap->l0_layers[i];

		if (ld->lsn_start > lsn)
			continue;
		if (ld->lsn_end <= floor_lsn)
			continue;
		if (StrataKeyCmp(key, &ld->key_start) < 0 ||
			StrataKeyCmp(key, &ld->key_end) >= 0)
			continue;

		collect_from_delta(&state, ld, key, lsn, floor_lsn);
	}

	/* Check L1 on-disk layers (at most one partition covers this key) */
	for (i = 0; i < snap->num_l1 && !state.complete; i++)
	{
		StrataLayerDesc *ld = &snap->l1_layers[i];

		if (StrataKeyCmp(key, &ld->key_start) < 0 ||
			StrataKeyCmp(key, &ld->key_end) >= 0)
			continue;

		if (ld->lsn_start > lsn)
			break;		/* L1 sorted by key, this is the only match */

		if (ld->lsn_end > floor_lsn)
			collect_from_delta(&state, ld, key, lsn, floor_lsn);
		break;			/* L1 partitions don't overlap */
	}

	StrataReleaseSnapshot(snap);

reconstruct:
	/*
	 * The image floor is the oldest record: it is a full page image
	 * (will_init) at floor_lsn, so it completes the state and becomes
	 * the base for the deltas collected above it.  If the walk already
	 * completed on a newer will_init entry, the image is unused.
	 */
	if (!state.complete && floor_image != NULL)
	{
		reconstruct_add_record(&state, floor_lsn, floor_image, BLCKSZ,
							   true, true);
		used_floor_lsn = floor_lsn;
	}
	if (floor_image != NULL)
	{
		pfree(floor_image);
		floor_image = NULL;
	}

	/*
	 * Phase 2: Reconstruct the page from collected entries.
	 */
	if (!state.complete)
	{
		/*
		 * Special case: SLRU block keys may have deltas but no base image
		 * if the SLRU_ZEROPAGE record was logged before our WAL window
		 * (e.g., during initdb).  SLRU pages always start zeroed, so
		 * treat the zeroed page_buffer as the base and apply deltas.
		 */
		if (state.num_records > 0 && StrataKeyIsSlruBlockKey(key))
		{
			/* page_buffer is already zeroed (memset above); mark as complete */
			state.complete = true;
		}
		else
		{
			/* Key doesn't exist at this LSN */
			StrataReconstructStateFree(&state);
			return false;
		}
	}

	/*
	 * Special case: metadata keys store raw data, not WAL records.
	 * Copy the newest entry directly without the redo engine.
	 *
	 * Applies to all keys that are NOT relation pages or SLRU pages:
	 * relsize, SLRU seg size, checkpoint, relmap, dbdir, reldir,
	 * twophase file/dir, replorigin, control file.
	 */
	if (!StrataKeyIsRelBlockKey(key) && !StrataKeyIsSlruBlockKey(key))
	{
		const char *src = NULL;
		uint32		src_len = 0;

		if (state.num_records > 0)
		{
			/* Records are stored newest-first; entry 0 is the latest */
			src = state.records[0].data;
			src_len = state.records[0].len;
		}

		if (src != NULL && src_len > 0)
			memcpy(page_buffer, src, Min(src_len, BLCKSZ));

		StrataReconstructStateFree(&state);
		return (src != NULL);
	}

	/*
	 * Find the base for page reconstruction.  The oldest record must be
	 * will_init.  Records are stored newest-first; reverse to process
	 * oldest-first.
	 */
	start_idx = state.num_records - 1;

	if (start_idx < 0 || !state.records[start_idx].will_init)
	{
		/*
		 * SLRU block keys: base is a zeroed page (already set above).
		 * Apply all deltas starting from the oldest.
		 */
		if (StrataKeyIsSlruBlockKey(key))
		{
			start_idx = state.num_records - 1;
			goto apply_deltas;
		}

		elog(WARNING, "strata reconstruct: no base image and oldest record is not will_init");
		StrataReconstructRedoFailed = true;
		StrataReconstructStateFree(&state);
		return false;
	}

	if (state.records[start_idx].is_image)
	{
		/* Full page image: copy directly as base */
		if (state.records[start_idx].len < BLCKSZ)
		{
			elog(WARNING, "strata reconstruct: image record too short (%u < %d)",
				 state.records[start_idx].len, BLCKSZ);
			StrataReconstructRedoFailed = true;
			StrataReconstructStateFree(&state);
			return false;
		}
		memcpy(page_buffer, state.records[start_idx].data, BLCKSZ);
	}
	else if (redo_fn != NULL)
	{
		/*
		 * INIT_PAGE delta: apply via redo engine which calls
		 * PageInit() then applies the record contents.
		 */
		if (redo_fn(page_buffer, state.records[start_idx].data,
					state.records[start_idx].len,
					state.records[start_idx].lsn, redo_arg) != 0)
		{
			elog(WARNING, "strata reconstruct: redo of will_init base failed");
			StrataReconstructRedoFailed = true;
			StrataReconstructStateFree(&state);
			return false;
		}
	}
	start_idx--;

	/*
	 * Apply remaining records from oldest to newest.
	 * Records were collected newest-first, so iterate in reverse.
	 */
apply_deltas:
	if (redo_fn != NULL)
	{
		for (i = start_idx; i >= 0; i--)
		{
			StrataReconstructRecord *rec = &state.records[i];

			if (rec->is_image)
			{
				/*
				 * Full page image (BLCKSZ bytes stored by WAL ingest
				 * hook or re-ingest FPI path); copy directly.
				 */
				if (rec->len < BLCKSZ)
				{
					elog(WARNING, "strata reconstruct: image record too short (%u < %d) at LSN %X/%X",
						 rec->len, BLCKSZ, LSN_FORMAT_ARGS(rec->lsn));
					StrataReconstructRedoFailed = true;
					StrataReconstructStateFree(&state);
					return false;
				}
				memcpy(page_buffer, rec->data, BLCKSZ);
			}
			else
			{
				/*
				 * WAL record delta: apply via redo callback.
				 *
				 * Covers both normal deltas (will_init=false) and
				 * INIT_PAGE deltas (will_init=true, len < BLCKSZ)
				 * where the redo engine calls PageInit() before
				 * applying the record contents.
				 */
				if (redo_fn(page_buffer, rec->data, rec->len,
							rec->lsn, redo_arg) != 0)
				{
					elog(WARNING, "strata reconstruct: redo failed at LSN %X/%X",
						 LSN_FORMAT_ARGS(rec->lsn));
					StrataReconstructRedoFailed = true;
					StrataReconstructStateFree(&state);
					return false;
				}
			}

		}
	}

	StrataReconstructStateFree(&state);

	/*
	 * Record the floor after the apply loop: the redo callback can
	 * recurse into StrataReconstructPage, which resets the diagnostic.
	 */
	StrataReconstructLastFloorLsn = used_floor_lsn;
	return true;
}
