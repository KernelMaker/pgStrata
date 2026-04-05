/*-------------------------------------------------------------------------
 *
 * strata_compact.h
 *	  Compaction and retention for the Strata storage engine.
 *
 *	  Phase 5: L0/L1 compaction, merge cursor, retention trimming.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_compact.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_COMPACT_H
#define STRATA_COMPACT_H

#include "storage/strata/strata_types.h"
#include "storage/strata/strata_key.h"
#include "storage/strata/strata_delta_layer.h"
#include "storage/strata/strata_filemap.h"

/* ----------------------------------------------------------------
 *	Merge Cursor: k-way merge over multiple delta layer files
 *
 *	Each source is a pre-scanned array of (key, lsn, valueref) entries
 *	from one delta layer file.  The cursor uses a min-heap to yield
 *	entries in globally (key, lsn) ascending order.
 * ----------------------------------------------------------------
 */

typedef struct StrataMergeCursorSource
{
	StrataDeltaLayerReader	reader;		/* open delta layer file */
	StrataDeltaFullResult	entries;	/* all entries from this source */
	int						pos;		/* current position in entries[] */
} StrataMergeCursorSource;

typedef struct StrataMergeCursor
{
	StrataMergeCursorSource *sources;
	int						num_sources;

	/* Min-heap of source indices, ordered by (key, lsn) of current entry */
	int					   *heap;
	int						heap_size;
} StrataMergeCursor;

/*
 * Create a merge cursor over the given layer descriptors.
 *
 * Opens each file, collects all entries, and initializes the heap.
 * Returns NULL on error.
 */
extern StrataMergeCursor *StrataMergeCursorCreate(const StrataLayerDesc *layers,
												  int num_layers);

/*
 * Get the current (smallest) entry from the cursor.
 *
 * Returns false if the cursor is exhausted (no more entries).
 * On true, *key, *lsn, *valueref, and *source_idx are filled in.
 * source_idx identifies which source file the entry came from
 * (needed by the caller to read the blob data).
 */
extern bool StrataMergeCursorPeek(StrataMergeCursor *cursor,
								  StrataKey *key,
								  XLogRecPtr *lsn,
								  uint64 *valueref,
								  int *source_idx);

/*
 * Advance past the current entry (pop the smallest from the heap).
 */
extern void StrataMergeCursorAdvance(StrataMergeCursor *cursor);

/*
 * Destroy the merge cursor and close all source files.
 */
extern void StrataMergeCursorDestroy(StrataMergeCursor *cursor);

/* ----------------------------------------------------------------
 *	Compaction: L0 + L1 -> new L1 files
 * ----------------------------------------------------------------
 */

/*
 * Compact all L0 and L1 files into new L1 files.
 *
 * Single-pass merge using the merge cursor, with output files split
 * at strata_target_file_size_mb boundaries at clean key boundaries.
 *
 * Returns the number of new L1 files created, or -1 on error.
 */
extern int StrataCompactL0ToL1(void);

/*
 * Try to delete old layer files whose Snapshots have drained.
 *
 * Safe to call from any context; uses LWLockConditionalAcquire.
 */
extern void StrataTryDeletePendingFiles(void);

#endif							/* STRATA_COMPACT_H */
