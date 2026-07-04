/*-------------------------------------------------------------------------
 *
 * strata_image.c
 *	  Image layer generation for the Strata storage engine.
 *
 *	  An image layer materializes one full page image per key at a single
 *	  LSN (lsn_img), so reconstruction only walks the deltas above the
 *	  newest covering image.  Generation runs in the compact worker as a
 *	  separate pass between compaction cycles:
 *
 *	  1. A cheap gate skips trigger evaluation until persisted_lsn has
 *	     advanced strata_image_check_distance_mb past the last check.
 *	  2. The key space is partitioned at the current L1 boundaries (one
 *	     full-range partition when no L1 layers exist).  A partition is
 *	     reimaged when the delta layers stacked above its newest covering
 *	     image reach strata_image_creation_threshold.
 *	  3. Triggered partitions are materialized at persisted_lsn: a merge
 *	     cursor over the covered delta layers enumerates the keys, each
 *	     key is reconstructed through the normal redo path, and the
 *	     images are written to layer files that split at
 *	     strata_target_file_size_mb.
 *
 *	  Only relation and SLRU block keys are materialized.  Metadata keys
 *	  are newest-entry-wins values whose walk already stops at the first
 *	  will_init entry, and TSLSN keys are read via floor scans over delta
 *	  layers that never consult images; imaging either would only bloat
 *	  the files.
 *
 *	  Images are derived data: regenerable from delta layers at any time,
 *	  never gating persisted_lsn or WAL retention.  A key whose chain
 *	  cannot be reconstructed at lsn_img is skipped — reconstruction
 *	  establishes the image floor per key, so a missing key simply keeps
 *	  its full delta chain.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_image.c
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
#include "storage/strata/strata_image.h"
#include "storage/strata/strata_key.h"
#include "storage/strata/strata_reconstruct.h"
#include "storage/strata/strata_redo.h"
#include "storage/strata/strata_slru_ingest.h"
#include "storage/strata/strata_snapshot.h"
#include "storage/strata/strata_storage.h"

/* Interval, in processed keys, between preemption checks */
#define IMAGE_PREEMPT_CHECK_INTERVAL	32

/* Headroom kept free in the image layer array per generation pass */
#define IMAGE_LAYER_SLOT_HEADROOM		8

/*
 * Output file state during generation; tracks one image file being written.
 */
typedef struct ImageOutputFile
{
	StrataDeltaLayerWriter *writer;
	char		filepath[MAXPGPATH];	/* temp filepath during write */
	char		final_filepath[MAXPGPATH];
	StrataKey	key_start;
	StrataKey	key_end;				/* inclusive while writing */
	uint64		bytes_written;
	bool		has_entries;
} ImageOutputFile;

#define MAX_IMAGE_OUTPUTS	(STRATA_MAX_IMAGE_LAYERS)

/*
 * strata_image_effective_preempt_l0
 *		The L0 count at which image generation yields to compaction.
 */
static int
strata_image_effective_preempt_l0(void)
{
	if (strata_image_preempt_l0 > 0)
		return strata_image_preempt_l0;
	if (strata_l0_compaction_trigger > 0)
		return 3 * strata_l0_compaction_trigger;
	return 3 * 4;				/* compaction disabled: use its default */
}

/*
 * strata_image_coverage_lsn
 *		The LSN at which the partition [ps, pe) is fully covered by
 *		image layers: the minimum, over every point of the partition,
 *		of the newest image containing that point.
 *
 * Returns InvalidXLogRecPtr when any point of the partition is not
 * covered by an image at all.  The point-wise maximum only changes at
 * image key boundaries, so evaluating at the partition start and at
 * every image boundary inside the partition is exact.
 */
static XLogRecPtr
strata_image_coverage_lsn(StrataSnapshot *snap,
						  const StrataKey *ps, const StrataKey *pe)
{
	XLogRecPtr	result = PG_UINT64_MAX;
	int			i, b;

	/* Evaluate at ps and at every image boundary inside [ps, pe) */
	for (b = -1; b < 2 * snap->num_images; b++)
	{
		StrataKey	point;
		XLogRecPtr	point_best = InvalidXLogRecPtr;

		if (b < 0)
			point = *ps;
		else if (b % 2 == 0)
			point = snap->image_layers[b / 2].key_start;
		else
			point = snap->image_layers[b / 2].key_end;

		if (b >= 0 &&
			(StrataKeyCmp(&point, ps) <= 0 ||
			 StrataKeyCmp(&point, pe) >= 0))
			continue;

		for (i = 0; i < snap->num_images; i++)
		{
			StrataLayerDesc *img = &snap->image_layers[i];

			if (StrataKeyCmp(&img->key_start, &point) <= 0 &&
				StrataKeyCmp(&img->key_end, &point) > 0 &&
				img->lsn_start > point_best)
				point_best = img->lsn_start;
		}

		if (XLogRecPtrIsInvalid(point_best))
			return InvalidXLogRecPtr;	/* gap: partition not covered */
		if (point_best < result)
			result = point_best;
	}

	return result;
}

/*
 * strata_image_stack_height
 *		Number of delta layers a read in [ps, pe) could visit above the
 *		partition's image coverage LSN.
 *
 * L0 layers span the full key range, so every L0 above img_lsn counts;
 * L1 layers count when their key range overlaps the partition.
 */
static int
strata_image_stack_height(StrataSnapshot *snap,
						  const StrataKey *ps, const StrataKey *pe,
						  XLogRecPtr img_lsn)
{
	int			count = 0;
	int			i;

	for (i = 0; i < snap->num_l0; i++)
	{
		if (snap->l0_layers[i].lsn_end > img_lsn)
			count++;
	}

	for (i = 0; i < snap->num_l1; i++)
	{
		StrataLayerDesc *ld = &snap->l1_layers[i];

		if (StrataKeyCmp(&ld->key_end, ps) <= 0 ||
			StrataKeyCmp(&ld->key_start, pe) >= 0)
			continue;
		if (ld->lsn_end > img_lsn)
			count++;
	}

	return count;
}

/*
 * strata_image_collect_ranges
 *		Evaluate the per-partition trigger; return the triggered key
 *		ranges, coalescing adjacent ones.
 *
 * Partitions are the current L1 key ranges (sorted, disjoint); with no
 * L1 layers, one full-range partition.  Keys living in key-space gaps
 * between L1 partitions are picked up after the next compaction folds
 * them into L1 layers.
 *
 * Returns a palloc'd array of ranges in *ranges_out and their count.
 */
static int
strata_image_collect_ranges(StrataSnapshot *snap, StrataKeyRange **ranges_out)
{
	StrataKeyRange *ranges;
	int			nranges = 0;
	int			npartitions;
	int			i;

	npartitions = (snap->num_l1 > 0) ? snap->num_l1 : 1;
	ranges = palloc(sizeof(StrataKeyRange) * npartitions);

	for (i = 0; i < npartitions; i++)
	{
		StrataKeyRange part;
		XLogRecPtr	img_lsn;
		int			stack;

		if (snap->num_l1 > 0)
		{
			part.start = snap->l1_layers[i].key_start;
			part.end = snap->l1_layers[i].key_end;
		}
		else
		{
			part.start = StrataKeyMin;
			part.end = StrataKeyMax;
		}

		img_lsn = strata_image_coverage_lsn(snap, &part.start, &part.end);
		stack = strata_image_stack_height(snap, &part.start, &part.end,
										  img_lsn);

		if (stack < strata_image_creation_threshold)
			continue;

		/* Coalesce with the previous range when adjacent or overlapping */
		if (nranges > 0 &&
			StrataKeyCmp(&ranges[nranges - 1].end, &part.start) >= 0)
		{
			if (StrataKeyCmp(&part.end, &ranges[nranges - 1].end) > 0)
				ranges[nranges - 1].end = part.end;
		}
		else
			ranges[nranges++] = part;
	}

	*ranges_out = ranges;
	return nranges;
}

/*
 * strata_image_reconstruct_key
 *		Reconstruct one page key at lsn_img into page_buf, choosing the
 *		redo callback by key section.
 */
static bool
strata_image_reconstruct_key(const StrataKey *key, XLogRecPtr lsn_img,
							 char *page_buf)
{
	if (StrataKeyIsRelBlockKey(key))
	{
		StrataRedoContext ctx;

		ctx.spcOid = StrataKeyGetSpcNode(key);
		ctx.dbOid = StrataKeyGetDbNode(key);
		ctx.relNumber = StrataKeyGetRelNode(key);
		ctx.forknum = StrataKeyGetForkNum(key);
		ctx.blkno = StrataKeyGetBlockNum(key);
		ctx.request_lsn = lsn_img;

		return StrataReconstructPage(key, lsn_img, page_buf,
									 StrataRedoApply, &ctx);
	}

	Assert(StrataKeyIsSlruBlockKey(key));
	return StrataReconstructPage(key, lsn_img, page_buf,
								 StrataSlruRedoApply, NULL);
}

/*
 * image_start_output
 *		Start a new image output file.
 */
static ImageOutputFile *
image_start_output(ImageOutputFile *outputs, int *num_outputs,
				   const StrataKey *first_key, XLogRecPtr lsn_img)
{
	ImageOutputFile *out;
	int			idx = *num_outputs;

	if (idx >= MAX_IMAGE_OUTPUTS)
	{
		elog(WARNING, "strata image: too many output files (%d)", idx);
		return NULL;
	}

	out = &outputs[idx];
	memset(out, 0, sizeof(ImageOutputFile));

	snprintf(out->filepath, MAXPGPATH, "%s/timelines/%lu/image_tmp_%d",
			 StrataGlobal->storage.base_path,
			 (unsigned long) RootStrataTimelineId,
			 idx);

	out->key_start = *first_key;
	out->key_end = *first_key;

	out->writer = StrataDeltaLayerWriterCreate(out->filepath,
											   RootStrataTimelineId,
											   first_key, first_key,
											   lsn_img, lsn_img);
	StrataDeltaLayerWriterSetImageKind(out->writer);
	out->has_entries = false;
	(*num_outputs)++;

	return out;
}

/*
 * image_finish_output
 *		Finish an image output file: set ranges, finalize, rename.
 */
static int
image_finish_output(ImageOutputFile *out, XLogRecPtr lsn_img)
{
	char		filename[MAXPGPATH];
	StrataKey	key_end_exclusive;
	struct stat	st;

	if (!out->has_entries || out->writer == NULL)
		return -1;

	key_end_exclusive = out->key_end;
	StrataKeyIncrement(&key_end_exclusive);

	StrataDeltaLayerWriterSetRanges(out->writer,
									&out->key_start, &key_end_exclusive,
									lsn_img, lsn_img);

	/*
	 * StrataDeltaLayerWriterFinish pfrees the writer on both success and
	 * error; clear the pointer first so error cleanup does not touch a
	 * dangling writer.
	 */
	{
		int		rc = StrataDeltaLayerWriterFinish(out->writer);

		out->writer = NULL;
		if (rc != 0)
			return -1;
	}

	{
		uint32	file_id = pg_atomic_fetch_add_u32(&StrataGlobal->next_layer_file_id, 1);

		StrataStorageDeltaLayerFilename(&out->key_start, &key_end_exclusive,
										lsn_img, lsn_img,
										file_id,
										filename, sizeof(filename));
	}

	StrataStorageLayerPath(&StrataGlobal->storage,
						   RootStrataTimelineId,
						   filename,
						   out->final_filepath, sizeof(out->final_filepath));

	if (rename(out->filepath, out->final_filepath) != 0)
	{
		elog(WARNING, "strata image: rename %s -> %s failed: %m",
			 out->filepath, out->final_filepath);
		return -1;
	}

	if (stat(out->final_filepath, &st) == 0)
		out->bytes_written = st.st_size;

	return 0;
}

/*
 * strata_image_generate
 *		Materialize image layers for the given key ranges at lsn_img.
 *
 * Returns the number of image files created, or -1 on error.
 * Sets *preempted when generation yielded to compaction; the shmem
 * resume key has then been positioned at the next key to process.
 */
static int
strata_image_generate(StrataSnapshot *snap,
					  const StrataKeyRange *ranges, int nranges,
					  XLogRecPtr lsn_img,
					  bool *preempted)
{
	StrataLayerDesc *sources;
	int			num_sources = 0;
	StrataMergeCursor *cursor = NULL;
	ImageOutputFile *outputs = NULL;
	int			num_outputs = 0;
	ImageOutputFile *cur_out = NULL;
	char	   *page_buf;
	uint64		target_size;
	StrataKey	prev_key;
	bool		has_prev_key = false;
	StrataKey	resume_key;
	bool		resume_valid;
	StrataKey	next_resume_key;
	bool		have_next_resume = false;
	int			ridx = 0;
	int			keys_written = 0;
	int			keys_skipped = 0;
	int			keys_since_check = 0;
	int			preempt_l0 = strata_image_effective_preempt_l0();
	int			i;

	*preempted = false;
	target_size = (uint64) strata_target_file_size_mb * 1024 * 1024;

	resume_valid = StrataGlobal->image_resume_valid;
	resume_key = StrataGlobal->image_resume_key;

	/*
	 * Collect source layers: every L0 (full key range) plus the L1 layers
	 * intersecting a triggered range.  All on-disk layers hold only data
	 * at or below persisted_lsn == lsn_img, so this enumerates every key
	 * that can exist at lsn_img.
	 */
	sources = palloc(sizeof(StrataLayerDesc) *
					 (snap->num_l0 + snap->num_l1));

	for (i = 0; i < snap->num_l0; i++)
		sources[num_sources++] = snap->l0_layers[i];

	for (i = 0; i < snap->num_l1; i++)
	{
		StrataLayerDesc *ld = &snap->l1_layers[i];
		int			r;

		for (r = 0; r < nranges; r++)
		{
			if (StrataKeyCmp(&ld->key_end, &ranges[r].start) > 0 &&
				StrataKeyCmp(&ld->key_start, &ranges[r].end) < 0)
			{
				sources[num_sources++] = *ld;
				break;
			}
		}
	}

	if (num_sources == 0)
	{
		pfree(sources);
		return 0;
	}

	cursor = StrataMergeCursorCreate(sources, num_sources);
	if (cursor == NULL)
	{
		elog(WARNING, "strata image: failed to create merge cursor");
		pfree(sources);
		return -1;
	}

	outputs = palloc0(sizeof(ImageOutputFile) * MAX_IMAGE_OUTPUTS);
	page_buf = palloc(BLCKSZ);

	{
		StrataKey		key;
		XLogRecPtr		lsn;
		uint64			valueref;
		int				source_idx;

		while (StrataMergeCursorPeek(cursor, &key, &lsn, &valueref, &source_idx))
		{
			StrataMergeCursorAdvance(cursor);

			/* One image per key: skip further entries of the same key */
			if (has_prev_key && StrataKeyEq(&key, &prev_key))
				continue;
			prev_key = key;
			has_prev_key = true;

			/* Resume after preemption: skip keys already materialized */
			if (resume_valid && StrataKeyCmp(&key, &resume_key) < 0)
				continue;

			/* Advance to the range containing this key, if any */
			while (ridx < nranges &&
				   StrataKeyCmp(&key, &ranges[ridx].end) >= 0)
				ridx++;
			if (ridx >= nranges)
				break;			/* past all triggered ranges */
			if (StrataKeyCmp(&key, &ranges[ridx].start) < 0)
				continue;

			/* Only relation and SLRU page keys are materialized */
			if (!StrataKeyIsRelBlockKey(&key) &&
				!StrataKeyIsSlruBlockKey(&key))
				continue;

			CHECK_FOR_INTERRUPTS();

			/*
			 * Preemption: yield to compaction when L0 layers pile up.
			 * The unlocked num_l0 read is advisory — the check fires on
			 * the next pass if a stale value is seen.
			 */
			if (++keys_since_check >= IMAGE_PREEMPT_CHECK_INTERVAL)
			{
				keys_since_check = 0;
				if (StrataGlobal->file_map.num_l0 >= preempt_l0)
				{
					next_resume_key = key;
					have_next_resume = true;
					*preempted = true;
					break;
				}
			}

			if (!strata_image_reconstruct_key(&key, lsn_img, page_buf))
			{
				keys_skipped++;
				if (keys_skipped <= 5)
				{
					char	keyhex[37];

					StrataKeyToHex(&key, keyhex, sizeof(keyhex));
					elog(LOG, "strata image: skipping key %s (not reconstructable at %X/%X)",
						 keyhex, LSN_FORMAT_ARGS(lsn_img));
				}
				continue;
			}

			/* Start a new output file at the target size boundary */
			if (cur_out == NULL ||
				cur_out->bytes_written >= target_size)
			{
				if (cur_out != NULL)
				{
					if (image_finish_output(cur_out, lsn_img) != 0)
					{
						elog(WARNING, "strata image: failed to finish output file");
						goto cleanup_error;
					}
				}

				cur_out = image_start_output(outputs, &num_outputs,
											 &key, lsn_img);
				if (cur_out == NULL)
					goto cleanup_error;
			}

			StrataDeltaLayerWriterPut(cur_out->writer, &key, lsn_img,
									  page_buf, BLCKSZ,
									  true, true);

			cur_out->key_end = key;
			cur_out->bytes_written += BLCKSZ + 30;	/* approx */
			cur_out->has_entries = true;
			keys_written++;
		}
	}

	/* Finish the last output file */
	if (cur_out != NULL)
	{
		if (cur_out->has_entries)
		{
			if (image_finish_output(cur_out, lsn_img) != 0)
			{
				elog(WARNING, "strata image: failed to finish last output file");
				goto cleanup_error;
			}
		}
		else
		{
			StrataDeltaLayerWriterAbort(cur_out->writer);
			cur_out->writer = NULL;
			unlink(cur_out->filepath);
		}
	}

	StrataMergeCursorDestroy(cursor);
	cursor = NULL;

	/*
	 * Register the new image layers and update the resume state under
	 * global_lock, then persist the manifest.
	 */
	LWLockAcquire(&StrataGlobal->global_lock, LW_EXCLUSIVE);

	for (i = 0; i < num_outputs; i++)
	{
		ImageOutputFile *out = &outputs[i];
		StrataLayerDesc		desc;
		StrataKey			key_end_exclusive;

		if (!out->has_entries || out->final_filepath[0] == '\0')
			continue;

		key_end_exclusive = out->key_end;
		StrataKeyIncrement(&key_end_exclusive);

		memset(&desc, 0, sizeof(desc));
		desc.key_start = out->key_start;
		desc.key_end = key_end_exclusive;
		desc.lsn_start = lsn_img;
		desc.lsn_end = lsn_img;
		desc.kind = STRATA_LAYER_IMAGE;
		desc.timeline_id = RootStrataTimelineId;
		desc.file_size = out->bytes_written;
		strlcpy(desc.filepath, out->final_filepath, MAXPGPATH);

		StrataFileMapInsert(&StrataGlobal->file_map, &desc);
	}

	if (*preempted && have_next_resume)
	{
		StrataGlobal->image_resume_key = next_resume_key;
		StrataGlobal->image_resume_valid = true;
	}
	else
		StrataGlobal->image_resume_valid = false;

	StrataSnapshotInstall();
	StrataWriteLayerManifest();

	LWLockRelease(&StrataGlobal->global_lock);

	elog(LOG, "strata image: materialized %d keys into %d image files at %X/%X%s",
		 keys_written, num_outputs, LSN_FORMAT_ARGS(lsn_img),
		 *preempted ? ", preempted by L0 pressure" : "");
	if (keys_skipped > 0)
		elog(LOG, "strata image: %d keys skipped (chain not reconstructable at %X/%X); they keep their full delta chains",
			 keys_skipped, LSN_FORMAT_ARGS(lsn_img));

	pfree(page_buf);
	pfree(sources);
	pfree(outputs);

	return num_outputs;

cleanup_error:
	if (cursor)
		StrataMergeCursorDestroy(cursor);

	if (outputs)
	{
		for (i = 0; i < num_outputs; i++)
		{
			if (outputs[i].writer != NULL)
				StrataDeltaLayerWriterAbort(outputs[i].writer);
			if (outputs[i].filepath[0] != '\0')
				unlink(outputs[i].filepath);
		}
		pfree(outputs);
	}

	pfree(page_buf);
	pfree(sources);

	return -1;
}

/*
 * StrataImageCheckAndGenerate
 *		Gate, trigger, and generation entry point for the compact worker.
 */
int
StrataImageCheckAndGenerate(bool force)
{
	StrataSnapshot *snap;
	StrataKeyRange *ranges = NULL;
	int			nranges;
	XLogRecPtr	lsn_img;
	uint64		check_distance;
	bool		preempted = false;
	int			created;

	if (!strata_enabled || StrataGlobal == NULL)
		return 0;

	if (strata_image_creation_threshold <= 0)
		return 0;				/* image generation disabled */

	lsn_img = StrataGlobal->persisted_lsn;
	if (XLogRecPtrIsInvalid(lsn_img))
		return 0;				/* nothing persisted yet */

	/*
	 * Cheap gate: skip trigger evaluation until enough WAL has been
	 * persisted since the last check.  A pending resume bypasses the
	 * gate so preempted work finishes first.
	 */
	if (!force && !StrataGlobal->image_resume_valid)
	{
		check_distance = (strata_image_check_distance_mb > 0)
			? (uint64) strata_image_check_distance_mb * 1024 * 1024
			: 2 * (uint64) strata_pool_size_mb * 1024 * 1024;

		if (XLogRecPtrIsInvalid(StrataGlobal->last_image_check_lsn))
		{
			/* First call: start the clock, evaluate at the next crossing */
			LWLockAcquire(&StrataGlobal->global_lock, LW_EXCLUSIVE);
			StrataGlobal->last_image_check_lsn = lsn_img;
			LWLockRelease(&StrataGlobal->global_lock);
			return 0;
		}

		if (lsn_img < StrataGlobal->last_image_check_lsn + check_distance)
			return 0;
	}

	LWLockAcquire(&StrataGlobal->global_lock, LW_EXCLUSIVE);
	StrataGlobal->last_image_check_lsn = lsn_img;
	LWLockRelease(&StrataGlobal->global_lock);

	/*
	 * Hold one snapshot across trigger evaluation and generation so the
	 * merge cursor's source files cannot be unlinked underneath it by
	 * deferred deletion.
	 */
	snap = StrataAcquireSnapshot();

	if (snap->num_images >= STRATA_MAX_IMAGE_LAYERS - IMAGE_LAYER_SLOT_HEADROOM)
	{
		StrataReleaseSnapshot(snap);
		elog(LOG, "strata image: image layer array nearly full (%d), skipping generation",
			 snap->num_images);
		return 0;
	}

	nranges = strata_image_collect_ranges(snap, &ranges);
	if (nranges == 0)
	{
		StrataReleaseSnapshot(snap);
		pfree(ranges);

		/* Trigger no longer fires: any pending resume is stale */
		if (StrataGlobal->image_resume_valid)
		{
			LWLockAcquire(&StrataGlobal->global_lock, LW_EXCLUSIVE);
			StrataGlobal->image_resume_valid = false;
			LWLockRelease(&StrataGlobal->global_lock);
		}
		return 0;
	}

	created = strata_image_generate(snap, ranges, nranges, lsn_img,
									&preempted);

	StrataReleaseSnapshot(snap);
	pfree(ranges);

	return created;
}
