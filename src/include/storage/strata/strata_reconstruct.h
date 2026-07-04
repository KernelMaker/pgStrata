/*-------------------------------------------------------------------------
 *
 * strata_reconstruct.h
 *	  Page reconstruction for the Strata storage engine.
 *
 *	  Two-phase algorithm:
 *	    Phase 1 (search): newest -> oldest, collect entries until base found
 *	    Phase 2 (reconstruct): oldest -> newest, apply deltas on base image
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_reconstruct.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_RECONSTRUCT_H
#define STRATA_RECONSTRUCT_H

#include "storage/strata/strata_types.h"
#include "storage/strata/strata_key.h"
#include "storage/strata/strata_filemap.h"

/*
 * Collected record for reconstruction.
 */
typedef struct StrataReconstructRecord
{
	XLogRecPtr	lsn;
	char	   *data;			/* allocated buffer */
	uint32		len;
	bool		will_init;		/* true = page init or full page image */
	bool		is_image;		/* true = full page image (not WAL record) */
} StrataReconstructRecord;

/*
 * Reconstruction state -- accumulated during the search phase.
 */
typedef struct StrataReconstructState
{
	/* Collected records (newest first during search) */
	StrataReconstructRecord *records;
	int			num_records;
	int			max_records;

	/* Is reconstruction data complete? */
	bool		complete;
} StrataReconstructState;

/*
 * WAL redo callback. Applies a WAL record to a page buffer.
 *
 * In Phase 1 (standalone tests), this can be a mock.
 * In Phase 2 (PG integration), this calls PG's WAL redo routines.
 *
 * page: the page buffer to modify (BLCKSZ bytes)
 * record_data: the WAL record bytes
 * record_len: length of the WAL record
 * lsn: the LSN of this record
 *
 * Returns 0 on success, -1 on error.
 */
typedef int (*StrataRedoFn)(char *page,
							const char *record_data, uint32 record_len,
							XLogRecPtr lsn,
							void *arg);

/*
 * Reconstruct a page at the given LSN.
 *
 * This is the top-level entry point for page retrieval. It:
 *   1. Acquires a snapshot (lock-free)
 *   2. Searches the snapshot for data (newest to oldest)
 *   3. Releases the snapshot
 *   4. Reconstructs the page from base image + deltas
 *   5. Returns the result in page_buffer (BLCKSZ bytes)
 *
 * redo_fn: callback for applying WAL records (NULL = image-only mode)
 * redo_arg: opaque argument passed to redo_fn
 *
 * Returns true if the page was reconstructed, false if the key
 * doesn't exist at this LSN or if redo failed.
 *
 * On return false, check StrataReconstructRedoFailed to distinguish
 * "not found" (false, flag=false) from "redo failure" (false, flag=true).
 */
extern PGDLLIMPORT bool StrataReconstructRedoFailed;

/*
 * Per-backend diagnostic: the image floor LSN the last
 * StrataReconstructPage call used, or InvalidXLogRecPtr when the walk
 * ran without a floor (no covering image contained the key, or the walk
 * completed on entries above the floor without needing the image base).
 */
extern PGDLLIMPORT XLogRecPtr StrataReconstructLastFloorLsn;

extern bool StrataReconstructPage(const StrataKey *key,
								  XLogRecPtr lsn,
								  char *page_buffer,
								  StrataRedoFn redo_fn,
								  void *redo_arg);

/*
 * Initialize reconstruction state.
 */
extern void StrataReconstructStateInit(StrataReconstructState *state);

/*
 * Free reconstruction state resources.
 */
extern void StrataReconstructStateFree(StrataReconstructState *state);

#endif							/* STRATA_RECONSTRUCT_H */
