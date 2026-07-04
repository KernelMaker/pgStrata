/*-------------------------------------------------------------------------
 *
 * strata_compact.c
 *	  Compaction and retention for the Strata storage engine.
 *
 *	  Phase 5: merge cursor, L0->L1 compaction, retention trimming.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_compact.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <sys/stat.h>
#include <unistd.h>

#include "miscadmin.h"
#include "port/atomics.h"
#include "storage/lwlock.h"
#include "storage/strata/strata_compact.h"
#include "storage/strata/strata_delta_layer.h"
#include "storage/strata/strata_global.h"
#include "storage/strata/strata_key.h"
#include "storage/strata/strata_storage.h"
#include "storage/strata/strata_snapshot.h"

/* ----------------------------------------------------------------
 *	Merge Cursor: min-heap of source indices
 * ----------------------------------------------------------------
 */

/*
 * Compare two sources by their current entry's (key, lsn).
 * Returns < 0 if a < b, 0 if equal, > 0 if a > b.
 */
static int
merge_cursor_cmp(StrataMergeCursor *cursor, int a, int b)
{
	StrataMergeCursorSource *sa = &cursor->sources[a];
	StrataMergeCursorSource *sb = &cursor->sources[b];
	StrataDeltaFullEntry	*ea = &sa->entries.entries[sa->pos];
	StrataDeltaFullEntry	*eb = &sb->entries.entries[sb->pos];
	int		cmp;

	cmp = StrataKeyCmp(&ea->key, &eb->key);
	if (cmp != 0)
		return cmp;

	/* Same key: order by LSN ascending */
	if (ea->lsn < eb->lsn)
		return -1;
	if (ea->lsn > eb->lsn)
		return 1;

	return 0;
}

static void
heap_sift_down(StrataMergeCursor *cursor, int idx)
{
	while (true)
	{
		int		smallest = idx;
		int		left = 2 * idx + 1;
		int		right = 2 * idx + 2;

		if (left < cursor->heap_size &&
			merge_cursor_cmp(cursor, cursor->heap[left], cursor->heap[smallest]) < 0)
			smallest = left;

		if (right < cursor->heap_size &&
			merge_cursor_cmp(cursor, cursor->heap[right], cursor->heap[smallest]) < 0)
			smallest = right;

		if (smallest == idx)
			break;

		/* Swap */
		{
			int		tmp = cursor->heap[idx];

			cursor->heap[idx] = cursor->heap[smallest];
			cursor->heap[smallest] = tmp;
		}

		idx = smallest;
	}
}

static void
heap_build(StrataMergeCursor *cursor)
{
	int		i;

	for (i = cursor->heap_size / 2 - 1; i >= 0; i--)
		heap_sift_down(cursor, i);
}

/*
 * StrataMergeCursorCreate
 *		Open all source files, collect all entries, build the min-heap.
 */
StrataMergeCursor *
StrataMergeCursorCreate(const StrataLayerDesc *layers, int num_layers)
{
	StrataMergeCursor *cursor;
	int		i;

	cursor = palloc0(sizeof(StrataMergeCursor));
	cursor->sources = palloc0(sizeof(StrataMergeCursorSource) * num_layers);
	cursor->heap = palloc(sizeof(int) * num_layers);
	cursor->num_sources = num_layers;
	cursor->heap_size = 0;

	for (i = 0; i < num_layers; i++)
	{
		StrataMergeCursorSource *src = &cursor->sources[i];

		if (StrataDeltaLayerReaderOpen(&src->reader, layers[i].filepath) != 0)
		{
			elog(WARNING, "strata compact: cannot open layer file %s, aborting compaction",
				 layers[i].filepath);
			cursor->num_sources = i;
			StrataMergeCursorDestroy(cursor);
			return NULL;
		}

		StrataDeltaLayerCollectAll(&src->reader, &src->entries);
		src->pos = 0;

		/* Add to heap if this source has entries */
		if (src->entries.num_entries > 0)
		{
			cursor->heap[cursor->heap_size] = i;
			cursor->heap_size++;
		}
	}

	/* Build the min-heap */
	if (cursor->heap_size > 1)
		heap_build(cursor);

	return cursor;
}

bool
StrataMergeCursorPeek(StrataMergeCursor *cursor,
					  StrataKey *key,
					  XLogRecPtr *lsn,
					  uint64 *valueref,
					  int *source_idx)
{
	int						top_src;
	StrataMergeCursorSource *src;
	StrataDeltaFullEntry	*entry;

	if (cursor->heap_size == 0)
		return false;

	top_src = cursor->heap[0];
	src = &cursor->sources[top_src];
	entry = &src->entries.entries[src->pos];

	*key = entry->key;
	*lsn = entry->lsn;
	*valueref = entry->valueref;
	*source_idx = top_src;

	return true;
}

void
StrataMergeCursorAdvance(StrataMergeCursor *cursor)
{
	int						top_src;
	StrataMergeCursorSource *src;

	if (cursor->heap_size == 0)
		return;

	top_src = cursor->heap[0];
	src = &cursor->sources[top_src];
	src->pos++;

	if (src->pos >= src->entries.num_entries)
	{
		/* This source is exhausted; remove from heap */
		cursor->heap_size--;
		if (cursor->heap_size > 0)
		{
			cursor->heap[0] = cursor->heap[cursor->heap_size];
			heap_sift_down(cursor, 0);
		}
	}
	else
	{
		/* Source has more entries; re-heapify */
		heap_sift_down(cursor, 0);
	}
}

void
StrataMergeCursorDestroy(StrataMergeCursor *cursor)
{
	int		i;

	for (i = 0; i < cursor->num_sources; i++)
	{
		StrataMergeCursorSource *src = &cursor->sources[i];

		if (src->entries.entries)
			pfree(src->entries.entries);

		StrataDeltaLayerReaderClose(&src->reader);
	}

	pfree(cursor->sources);
	pfree(cursor->heap);
	pfree(cursor);
}


/* ----------------------------------------------------------------
 *	Deferred file deletion
 * ----------------------------------------------------------------
 */

/*
 * Record a file for deferred deletion.
 * Caller must hold global_lock.
 */
static void
strata_add_pending_deletion(const char *filepath, uint64 obsolete_snap_version)
{
	int		idx;

	if (StrataGlobal->num_pending_deletions >= STRATA_MAX_PENDING_DELETIONS)
	{
		elog(WARNING, "strata compact: pending deletion queue full (%d), "
			 "deferring cleanup of %s (orphan on disk)",
			 STRATA_MAX_PENDING_DELETIONS, filepath);
		return;
	}

	idx = StrataGlobal->num_pending_deletions;
	strlcpy(StrataGlobal->pending_deletions[idx].filepath, filepath, MAXPGPATH);
	StrataGlobal->pending_deletions[idx].obsolete_snap_version = obsolete_snap_version;
	StrataGlobal->num_pending_deletions++;
}

/*
 * StrataTryDeletePendingFiles
 *		Delete old layer files whose Snapshots have all drained.
 *
 * A file is safe to delete when no live snapshot could reference it.
 * A live snapshot is one that is current OR has refcount > 0.
 * We check: for each pending file, if all live snapshots have version >
 * the file's obsolete_snap_version, the file is safe.
 */
void
StrataTryDeletePendingFiles(void)
{
	uint64		min_live_version;
	int			s, i, dst;
	bool		got_lock;

	if (StrataGlobal == NULL || StrataGlobal->num_pending_deletions == 0)
		return;

	got_lock = LWLockConditionalAcquire(&StrataGlobal->global_lock, LW_EXCLUSIVE);
	if (!got_lock)
		return;

	/* Find the minimum version among all live snapshot slots */
	min_live_version = PG_UINT64_MAX;
	for (s = 0; s < STRATA_MAX_SNAPSHOT_SLOTS; s++)
	{
		StrataSnapshot *snap = &StrataGlobal->snapshot_slots[s];
		uint32	current_idx = pg_atomic_read_u32(&StrataGlobal->current_snapshot_idx);

		if ((uint32) s == current_idx ||
			pg_atomic_read_u32(&snap->refcount) > 0)
		{
			if (snap->version_number < min_live_version)
				min_live_version = snap->version_number;
		}
	}

	/* Delete files that are obsolete before all live snapshots */
	dst = 0;
	for (i = 0; i < StrataGlobal->num_pending_deletions; i++)
	{
		if (StrataGlobal->pending_deletions[i].obsolete_snap_version < min_live_version)
		{
			/* Safe to delete */
			unlink(StrataGlobal->pending_deletions[i].filepath);
		}
		else
		{
			/* Keep in list */
			if (dst != i)
				StrataGlobal->pending_deletions[dst] = StrataGlobal->pending_deletions[i];
			dst++;
		}
	}
	StrataGlobal->num_pending_deletions = dst;

	LWLockRelease(&StrataGlobal->global_lock);
}


/* ----------------------------------------------------------------
 *	Compaction: L0 + L1 -> new L1 files
 * ----------------------------------------------------------------
 */

/*
 * Output file state during compaction; tracks one L1 file being written.
 */
typedef struct CompactionOutputFile
{
	StrataDeltaLayerWriter *writer;
	char		filepath[MAXPGPATH];	/* temp filepath during write */
	char		final_filepath[MAXPGPATH];
	StrataKey	key_start;
	StrataKey	key_end;
	XLogRecPtr	lsn_start;
	XLogRecPtr	lsn_end;
	uint64		bytes_written;			/* approx output size */
	bool		has_entries;
} CompactionOutputFile;

#define MAX_COMPACTION_OUTPUTS	(STRATA_MAX_L1_LAYERS)

/*
 * Start a new output L1 file.
 */
static CompactionOutputFile *
compaction_start_output(CompactionOutputFile *outputs, int *num_outputs,
						const StrataKey *first_key, XLogRecPtr first_lsn)
{
	CompactionOutputFile *out;
	int		idx = *num_outputs;

	if (idx >= MAX_COMPACTION_OUTPUTS)
	{
		elog(ERROR, "strata compact: too many output files (%d)", idx);
		return NULL;
	}

	out = &outputs[idx];
	memset(out, 0, sizeof(CompactionOutputFile));

	/* Use a temp filepath; will be renamed after finishing */
	snprintf(out->filepath, MAXPGPATH, "%s/timelines/%lu/compact_tmp_%d",
			 StrataGlobal->storage.base_path,
			 (unsigned long) RootStrataTimelineId,
			 idx);

	out->key_start = *first_key;
	out->key_end = *first_key;
	out->lsn_start = first_lsn;
	out->lsn_end = first_lsn;

	/* Create writer with placeholder ranges; updated before Finish */
	out->writer = StrataDeltaLayerWriterCreate(out->filepath,
											   RootStrataTimelineId,
											   first_key, first_key,
											   first_lsn, first_lsn);
	out->has_entries = false;
	(*num_outputs)++;

	return out;
}

/*
 * Finish the current output file: set correct ranges, finalize, rename.
 */
static int
compaction_finish_output(CompactionOutputFile *out)
{
	char		filename[MAXPGPATH];
	StrataKey	key_end_exclusive;
	struct stat	st;

	if (!out->has_entries || out->writer == NULL)
		return -1;

	/*
	 * key_end in the layer descriptor is exclusive.
	 * Increment the last key by 1 to make it exclusive.
	 */
	key_end_exclusive = out->key_end;
	StrataKeyIncrement(&key_end_exclusive);

	/* Update writer ranges for correct summary */
	StrataDeltaLayerWriterSetRanges(out->writer,
									&out->key_start, &key_end_exclusive,
									out->lsn_start, out->lsn_end);

	/*
	 * StrataDeltaLayerWriterFinish pfrees the writer on both success and
	 * error.  Clear the pointer before checking the return value so that
	 * cleanup_error does not call StrataDeltaLayerWriterAbort on a
	 * dangling pointer.
	 */
	{
		int		rc = StrataDeltaLayerWriterFinish(out->writer);

		out->writer = NULL;
		if (rc != 0)
			return -1;
	}

	/* Generate the final filename from the actual ranges */
	{
		uint32	file_id = pg_atomic_fetch_add_u32(&StrataGlobal->next_layer_file_id, 1);

		StrataStorageDeltaLayerFilename(&out->key_start, &key_end_exclusive,
										out->lsn_start, out->lsn_end,
										file_id,
										filename, sizeof(filename));
	}

	StrataStorageLayerPath(&StrataGlobal->storage,
						   RootStrataTimelineId,
						   filename,
						   out->final_filepath, sizeof(out->final_filepath));

	/* Rename temp -> final */
	if (rename(out->filepath, out->final_filepath) != 0)
	{
		elog(WARNING, "strata compact: rename %s -> %s failed: %m",
			 out->filepath, out->final_filepath);
		return -1;
	}

	/* Get file size */
	if (stat(out->final_filepath, &st) == 0)
		out->bytes_written = st.st_size;

	return 0;
}

/*
 * StrataCompactL0ToL1
 *		Single-pass merge of all L0 + L1 files into new L1 files.
 */
int
StrataCompactL0ToL1(void)
{
	StrataLayerDesc *input_layers;
	int				num_inputs;
	int				old_num_l0, old_num_l1;
	StrataLayerDesc *old_descs;		/* for deferred deletion */
	int				num_old_descs;
	StrataMergeCursor *cursor = NULL;
	CompactionOutputFile *outputs = NULL;
	int				num_outputs = 0;
	CompactionOutputFile *cur_out = NULL;
	uint64			target_size;
	StrataKey		prev_key;
	bool			has_prev_key = false;
	int				total_entries = 0;
	uint64			new_snap_version;
	int				i;

	if (!strata_enabled || StrataGlobal == NULL)
		return -1;

	target_size = (uint64) strata_target_file_size_mb * 1024 * 1024;

	/*
	 * Step 1: Snapshot current L0 + L1 descriptors under global_lock.
	 */
	LWLockAcquire(&StrataGlobal->global_lock, LW_EXCLUSIVE);

	if (StrataGlobal->compaction_in_progress)
	{
		LWLockRelease(&StrataGlobal->global_lock);
		elog(LOG, "strata compact: compaction already in progress, skipping");
		return 0;
	}

	old_num_l0 = StrataGlobal->file_map.num_l0;
	old_num_l1 = StrataGlobal->file_map.num_l1;
	num_inputs = old_num_l0 + old_num_l1;

	if (num_inputs == 0)
	{
		LWLockRelease(&StrataGlobal->global_lock);
		return 0;
	}

	StrataGlobal->compaction_in_progress = true;

	/* Copy descriptors; we'll work on these after releasing the lock */
	input_layers = palloc(sizeof(StrataLayerDesc) * num_inputs);
	memcpy(input_layers, StrataGlobal->file_map.l0_layers,
		   sizeof(StrataLayerDesc) * old_num_l0);
	memcpy(&input_layers[old_num_l0], StrataGlobal->file_map.l1_layers,
		   sizeof(StrataLayerDesc) * old_num_l1);

	/* Save old descriptors for deferred deletion later */
	old_descs = palloc(sizeof(StrataLayerDesc) * num_inputs);
	memcpy(old_descs, input_layers, sizeof(StrataLayerDesc) * num_inputs);
	num_old_descs = num_inputs;

	LWLockRelease(&StrataGlobal->global_lock);

	elog(LOG, "strata compact: starting compaction of %d L0 + %d L1 files",
		 old_num_l0, old_num_l1);

	/*
	 * Step 2: Create merge cursor over all input files.
	 */
	cursor = StrataMergeCursorCreate(input_layers, num_inputs);
	if (cursor == NULL)
	{
		elog(WARNING, "strata compact: failed to create merge cursor");
		goto cleanup_error;
	}

	/*
	 * Step 3: Stream merged entries to output L1 files.
	 */
	outputs = palloc0(sizeof(CompactionOutputFile) * MAX_COMPACTION_OUTPUTS);

	{
		StrataKey		key;
		XLogRecPtr		lsn;
		uint64			valueref;
		int				source_idx;

		while (StrataMergeCursorPeek(cursor, &key, &lsn, &valueref, &source_idx))
		{
			CHECK_FOR_INTERRUPTS();

			/*
			 * Check if we need to start a new output file:
			 * - No current output, OR
			 * - Current output exceeds target size AND we're at a new key
			 */
			if (cur_out == NULL)
			{
				cur_out = compaction_start_output(outputs, &num_outputs, &key, lsn);
			}
			else if (cur_out->bytes_written >= target_size &&
					 has_prev_key && !StrataKeyEq(&key, &prev_key))
			{
				/* Finish current output at this key boundary */
				if (compaction_finish_output(cur_out) != 0)
				{
					elog(WARNING, "strata compact: failed to finish output file");
					goto cleanup_error;
				}

				/* Start new output */
				cur_out = compaction_start_output(outputs, &num_outputs, &key, lsn);
			}

			/* Read blob data from the source file */
			{
				StrataMergeCursorSource *src = &cursor->sources[source_idx];
				uint64		offset = StrataValueRefGetOffset(valueref);
				bool		will_init = StrataValueRefGetWillInit(valueref);
				bool		is_image = StrataValueRefGetIsImage(valueref);
				int			data_len;
				char	   *buf = NULL;

				data_len = StrataDeltaLayerReadBlob(&src->reader, offset, NULL, 0);
				if (data_len > 0)
				{
					buf = palloc(data_len);
					StrataDeltaLayerReadBlob(&src->reader, offset, buf, (uint32) data_len);
				}
				else if (data_len < 0)
				{
					elog(WARNING, "strata compact: failed to read blob from source");
					StrataMergeCursorAdvance(cursor);
					continue;
				}

				StrataDeltaLayerWriterPut(cur_out->writer, &key, lsn,
										  buf, (uint32) Max(data_len, 0),
										  will_init, is_image);

				/* Track output ranges */
				cur_out->key_end = key;
				if (lsn < cur_out->lsn_start || cur_out->lsn_start == InvalidXLogRecPtr)
					cur_out->lsn_start = lsn;
				if (lsn >= cur_out->lsn_end)
					cur_out->lsn_end = lsn + 1;	/* exclusive */
				cur_out->bytes_written += (uint64) Max(data_len, 0) + 30;	/* approx */
				cur_out->has_entries = true;

				if (buf)
					pfree(buf);
			}

			prev_key = key;
			has_prev_key = true;
			total_entries++;

			StrataMergeCursorAdvance(cursor);
		}
	}

	/* Finish the last output file */
	if (cur_out != NULL && cur_out->has_entries)
	{
		if (compaction_finish_output(cur_out) != 0)
		{
			elog(WARNING, "strata compact: failed to finish last output file");
			goto cleanup_error;
		}
	}

	StrataMergeCursorDestroy(cursor);
	cursor = NULL;

	/*
	 * Step 4: Update layer map under global_lock.
	 */
	LWLockAcquire(&StrataGlobal->global_lock, LW_EXCLUSIVE);

	/* Remove ALL old L0 and L1 files that we compacted */
	for (i = 0; i < num_old_descs; i++)
		StrataFileMapRemove(&StrataGlobal->file_map, old_descs[i].filepath);

	/* Insert new L1 files */
	for (i = 0; i < num_outputs; i++)
	{
		CompactionOutputFile *out = &outputs[i];
		StrataLayerDesc		desc;
		StrataKey			key_end_exclusive;

		if (!out->has_entries)
			continue;

		key_end_exclusive = out->key_end;
		StrataKeyIncrement(&key_end_exclusive);

		memset(&desc, 0, sizeof(desc));
		desc.key_start = out->key_start;
		desc.key_end = key_end_exclusive;
		desc.lsn_start = out->lsn_start;
		desc.lsn_end = out->lsn_end;
		desc.kind = STRATA_LAYER_L1;
		desc.timeline_id = RootStrataTimelineId;
		desc.file_size = out->bytes_written;
		strlcpy(desc.filepath, out->final_filepath, MAXPGPATH);

		StrataFileMapInsert(&StrataGlobal->file_map, &desc);
	}

	new_snap_version = StrataSnapshotInstall();
	StrataWriteLayerManifest();

	/*
	 * Queue old files for deferred deletion.  If snapshot install failed
	 * (returned 0), use PG_UINT64_MAX so files are never deleted until a
	 * future successful install; version 0 would compare < min_live_version
	 * and cause premature deletion while readers still hold old snapshots.
	 */
	if (new_snap_version == 0)
		new_snap_version = PG_UINT64_MAX;
	for (i = 0; i < num_old_descs; i++)
		strata_add_pending_deletion(old_descs[i].filepath, new_snap_version);

	StrataGlobal->compaction_in_progress = false;
	LWLockRelease(&StrataGlobal->global_lock);

	/*
	 * Step 5: Try to delete old files immediately.
	 */
	StrataTryDeletePendingFiles();

	elog(LOG, "strata compact: compacted %d inputs (%d L0 + %d L1) -> %d L1 files, %d entries",
		 num_inputs, old_num_l0, old_num_l1, num_outputs, total_entries);

	pfree(input_layers);
	pfree(old_descs);
	pfree(outputs);

	return num_outputs;

cleanup_error:
	if (cursor)
		StrataMergeCursorDestroy(cursor);

	/* Abort open writers and remove temp files from this compaction */
	if (outputs)
	{
		for (i = 0; i < num_outputs; i++)
		{
			if (outputs[i].writer != NULL)
				StrataDeltaLayerWriterAbort(outputs[i].writer);
			if (outputs[i].filepath[0] != '\0')
				unlink(outputs[i].filepath);
		}
	}

	LWLockAcquire(&StrataGlobal->global_lock, LW_EXCLUSIVE);
	StrataGlobal->compaction_in_progress = false;
	LWLockRelease(&StrataGlobal->global_lock);

	pfree(input_layers);
	pfree(old_descs);
	if (outputs)
		pfree(outputs);

	return -1;
}
