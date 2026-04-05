/*-------------------------------------------------------------------------
 *
 * strata_redo.h
 *	  WAL redo engine for page reconstruction in the Strata storage engine.
 *
 *	  Decodes stored WAL record bytes (fully assembled XLogRecord format)
 *	  and applies changes directly to page buffers.  No buffer manager,
 *	  no InRecovery, no shared state.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_redo.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_REDO_H
#define STRATA_REDO_H

#include "access/xlogdefs.h"
#include "storage/block.h"
#include "storage/relfilelocator.h"
#include "common/relpath.h"

/*
 * Context passed to StrataRedoApply via the redo_arg pointer.
 *
 * Identifies the target block so we can find the right block reference
 * in multi-block WAL records.  Recursive reconstruction (UPDATE with
 * prefix/suffix) calls StrataReconstructPage directly, which acquires
 * its own Snapshot.
 */
typedef struct StrataRedoContext
{
	Oid				spcOid;
	Oid				dbOid;
	Oid				relNumber;
	ForkNumber		forknum;
	BlockNumber		blkno;

	/* Target LSN for recursive reconstruction (UPDATE prefix/suffix) */
	XLogRecPtr		request_lsn;
} StrataRedoContext;

/*
 * Initialize the redo engine.  Allocates the XLogReaderState used for
 * WAL record decoding.  Called once per backend from strata_init().
 */
extern void StrataRedoInit(void);

/*
 * Shutdown the redo engine.  Frees the XLogReaderState.
 */
extern void StrataRedoShutdown(void);

/*
 * The redo callback for StrataReconstructPage.
 *
 * Signature matches StrataRedoFn:
 *   page:        page buffer to modify (BLCKSZ bytes, in/out)
 *   record_data: raw WAL record bytes (XLogRecord format)
 *   record_len:  length of record_data
 *   lsn:         LSN of this record
 *   arg:         StrataRedoContext *
 *
 * Returns 0 on success, -1 on error.
 */
extern int StrataRedoApply(char *page,
						   const char *record_data, uint32 record_len,
						   XLogRecPtr lsn, void *arg);

#endif							/* STRATA_REDO_H */
