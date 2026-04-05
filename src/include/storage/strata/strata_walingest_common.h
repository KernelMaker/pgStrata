/*-------------------------------------------------------------------------
 *
 * strata_walingest_common.h
 *	  Shared WAL ingest helpers for the Strata storage engine.
 *
 *	  Functions and types used by both the synchronous catch-up path
 *	  (strata_walingest.c) and the background ingest worker
 *	  (strata_ingest_worker.c).  Extracted per CR-08 to eliminate
 *	  ~300 lines of duplicated code.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_walingest_common.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_WALINGEST_COMMON_H
#define STRATA_WALINGEST_COMMON_H

#include "postgres.h"
#include "access/xlogreader.h"
#include "access/xlogdefs.h"
#include "storage/relfilelocator.h"
#include "storage/strata/strata_memtable.h"

/*
 * Shared XLogReader private struct for WAL ingest.
 *
 * Both the synchronous and async ingest paths use an XLogReader with
 * the same private state: current timeline, open segment fd, and the
 * segment number of that fd.
 */
typedef struct StrataIngestReaderPrivate
{
	TimeLineID	timeline;
	int			seg_fd;
	XLogSegNo	seg_no;
} StrataIngestReaderPrivate;

/*
 * XLogReader segment_close callback, shared between sync and async paths.
 */
extern void StrataIngestSegmentClose(XLogReaderState *reader);

/*
 * Get a pointer to the raw (on-disk format) XLogRecord bytes.
 *
 * PG18's XLogReadRecord returns &decoded->header inside the
 * DecodedXLogRecord, NOT the contiguous raw record.  The actual raw
 * bytes are in readRecordBuf (assembled across pages) or readBuf
 * (single page).
 */
extern const char *StrataIngestGetRawRecord(XLogReaderState *reader);

/*
 * Ensure nblocks >= blknum + 1 for the given relation in the in-memory
 * layer.
 *
 * Two-level fallback (always outside critical section):
 *   1. Check in-memory layer (fast path: our own recent writes)
 *   2. Full layer search via StrataReconstructPage (definitive)
 *
 * Caller must hold layer->lock LW_EXCLUSIVE.  May release and
 * re-acquire it during the full layer search path.
 */
extern void StrataIngestUpdateRelSize(StrataMemTable *layer,
									  RelFileLocator rlocator,
									  ForkNumber forknum,
									  BlockNumber blknum,
									  XLogRecPtr lsn);

/*
 * Handle XLOG_SMGR_CREATE: write StrataRelSizeKey(nblocks=0)
 * and RelDir delta for the new relation fork.
 */
extern void StrataIngestSmgrCreate(XLogRecPtr lsn, const char *data,
								   uint32 len);

/*
 * Handle XLOG_SMGR_TRUNCATE: update StrataRelSizeKey for each
 * truncated fork.
 */
extern void StrataIngestSmgrTruncate(XLogRecPtr lsn, const char *data,
									 uint32 len);

/*
 * Dispatch a WAL record to the appropriate rmgr-level handler.
 *
 * Handles: RM_SMGR_ID, RM_CLOG_ID, RM_XACT_ID, RM_MULTIXACT_ID,
 * RM_XLOG_ID, RM_RELMAP_ID, RM_DBASE_ID, RM_REPLORIGIN_ID.
 *
 * Unhandled rmgrs (GIN, GiST, Hash, etc.) are silently skipped;
 * their page data is captured by the per-block pass (FPI or raw delta).
 */
extern void StrataIngestDispatchRecord(XLogReaderState *reader,
									   XLogRecPtr lsn);

#endif							/* STRATA_WALINGEST_COMMON_H */
