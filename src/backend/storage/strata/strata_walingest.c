/*-------------------------------------------------------------------------
 *
 * strata_walingest.c
 *	  Async WAL ingest for the Strata storage engine.
 *
 *	  Reads WAL records from pg_wal/ files using XLogReader and stores
 *	  block data + metadata into the in-memory layer.  Replaces the
 *	  previous synchronous XLogInsert hooks.
 *
 *	  Called at startup to rebuild the in-memory layer from WAL written
 *	  after the last persisted layer flush.  On first startup after
 *	  initdb, reads from WAL segment 1 to capture all bootstrap data.
 *
 *	  Shared ingest helpers (relsize update, SMGR create/truncate,
 *	  record-level dispatch, etc.) live in strata_walingest_common.c.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_walingest.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <unistd.h>

#include "access/xlog.h"
#include "access/xlog_internal.h"
#include "access/xlogreader.h"
#include "access/xlogdefs.h"
#include "access/rmgr.h"
#include "miscadmin.h"
#include "storage/bufpage.h"
#include "storage/condition_variable.h"
#include "storage/latch.h"
#include "utils/wait_event.h"
#include "storage/strata/strata_flush.h"
#include "storage/strata/strata_global.h"
#include "storage/strata/strata_key.h"
#include "storage/strata/strata_memtable.h"
#include "storage/strata/strata_meta_ingest.h"
#include "storage/strata/strata_walingest.h"
#include "storage/strata/strata_walingest_common.h"

/* Custom wait event for StrataWaitForIngest */
static uint32 strata_wait_ingest_event = 0;

/*
 * strata_reingest_check_flush
 *		After each fully-ingested WAL record, check if the pool exceeds
 *		the configured target size.  If so, flush synchronously at
 *		ingested_lsn (a clean record boundary).
 */
static void
strata_reingest_check_flush(void)
{
	StrataMemPool *pool = StrataGetActivePool();

	if (pool != NULL && pool->used > StrataGlobal->pool_target_size)
	{
		elog(LOG, "strata: WAL catch-up pool rotation at %X/%X, flushing",
			 LSN_FORMAT_ARGS(StrataGlobal->ingested_lsn));
		StrataFlushLayerAtLsn(StrataGlobal->ingested_lsn);
	}
}

/* ----------------------------------------------------------------
 *	WAL catch-up: XLogReader read_page callback (sync-specific)
 *
 *	Unlike the async worker's callback, this one reads all available
 *	WAL without checking GetFlushRecPtr; it runs during startup
 *	(single-threaded) or from a SQL function call where WAL is
 *	already on disk.
 * ----------------------------------------------------------------
 */
static int
strata_reingest_read_page(XLogReaderState *reader,
						  XLogRecPtr targetPagePtr,
						  int reqLen,
						  XLogRecPtr targetRecPtr,
						  char *readBuf)
{
	StrataIngestReaderPrivate *priv =
		(StrataIngestReaderPrivate *) reader->private_data;
	XLogSegNo	targetSegNo;
	uint32		targetPageOff;
	char		path[MAXPGPATH];
	int			nread;

	XLByteToSeg(targetPagePtr, targetSegNo, wal_segment_size);
	targetPageOff = XLogSegmentOffset(targetPagePtr, wal_segment_size);

	/* Open a new segment if needed */
	if (priv->seg_fd >= 0 && priv->seg_no != targetSegNo)
	{
		close(priv->seg_fd);
		priv->seg_fd = -1;
	}

	if (priv->seg_fd < 0)
	{
		XLogFilePath(path, priv->timeline, targetSegNo, wal_segment_size);

		priv->seg_fd = open(path, O_RDONLY | PG_BINARY, 0);
		if (priv->seg_fd < 0)
			return -1;			/* WAL file missing; stop gracefully */

		priv->seg_no = targetSegNo;
	}

	/* Read one WAL page */
	nread = pg_pread(priv->seg_fd, readBuf, XLOG_BLCKSZ, targetPageOff);
	if (nread != XLOG_BLCKSZ)
		return -1;

	reader->seg.ws_tli = priv->timeline;
	return XLOG_BLCKSZ;
}


/*
 * StrataWalCatchUp
 *		Read WAL from disk and ingest into the in-memory layer.
 *
 * On first startup after initdb (ingested_lsn == Invalid): reads from
 * WAL segment 1: the first WAL record ever written.  This captures
 * all bootstrap catalog data, checkpoint, relmaps, etc.
 *
 * On normal restart: reads from ingested_lsn to rebuild data written
 * after the last persisted layer flush.
 *
 * Called during postmaster startup (single-threaded) and on-demand
 * via the strata_wal_catch_up() SQL function.
 */
void
StrataWalCatchUp(void)
{
	XLogReaderState			   *reader;
	StrataIngestReaderPrivate	priv;
	XLogRecord				   *record;
	char					   *errormsg;
	XLogRecPtr					start_lsn;
	int							nrecords = 0;
	int							nblocks = 0;

	start_lsn = StrataGlobal->ingested_lsn;

	if (XLogRecPtrIsInvalid(start_lsn))
	{
		/*
		 * First startup after initdb: no persisted layers exist.
		 * Start from WAL segment 1 (the first WAL record ever written).
		 * Segment 0 is reserved and never used by PostgreSQL.
		 */
		start_lsn = wal_segment_size;
		elog(LOG, "strata: first startup -- reading WAL from segment 1 (%X/%X)",
			 LSN_FORMAT_ARGS(start_lsn));

		/*
		 * Seed bootstrap data from disk BEFORE WAL catch-up.
		 *
		 * Bootstrap writes relmaps, SLRU pages, and catalog relation
		 * pages without WAL (XLogInsert is not functional during
		 * bootstrap mode).  Seed them now into the empty layer at
		 * seed_lsn = wal_segment_size.  WAL FPIs at higher LSNs will
		 * override redundant seed entries during reconstruction.
		 *
		 * This ordering avoids the start_lsn mismatch that occurred
		 * when seeding ran after WAL catch-up: WAL flushes created
		 * layers with high start_lsn, then seed tried to flush at
		 * seed_lsn which was below start_lsn.
		 */
		StrataIngestSeedFromDisk();
	}
	else
	{
		elog(LOG, "strata: WAL catch-up starting from %X/%X",
			 LSN_FORMAT_ARGS(start_lsn));
	}

	/* Set up private state for I/O callbacks */
	priv.timeline = 1;			/* [Zhao] V1: single timeline only (Phase 6) */
	priv.seg_fd = -1;
	priv.seg_no = 0;

	reader = XLogReaderAllocate(wal_segment_size, DataDir,
								XL_ROUTINE(.page_read = strata_reingest_read_page,
										   .segment_close = StrataIngestSegmentClose),
								&priv);
	if (reader == NULL)
	{
		elog(WARNING, "strata: WAL catch-up failed to allocate reader");
		return;
	}

	XLogBeginRead(reader, start_lsn);

	while ((record = XLogReadRecord(reader, &errormsg)) != NULL)
	{
		XLogRecPtr		lsn = reader->EndRecPtr;
		StrataMemTable *layer;
		int				block_id;

		nrecords++;

		/* --- Per-block references (FPI + delta) --- */
		/*
		 * [Zhao] XLogRecMaxBlockId is at most XLR_MAX_BLOCK_ID (32),
		 * typically 1-3 for most WAL records.  Not a concern.
		 */
		for (block_id = 0; block_id <= XLogRecMaxBlockId(reader); block_id++)
		{
			RelFileLocator	rlocator;
			ForkNumber		forknum;
			BlockNumber		blknum;
			StrataKey		key;
			int				rc;

			if (!XLogRecHasBlockRef(reader, block_id))
				continue;

			XLogRecGetBlockTag(reader, block_id, &rlocator, &forknum, &blknum);

			key = StrataRelFileLocatorBlockKey(rlocator, forknum, blknum);

			layer = StrataGetOpenLayer();
			if (layer == NULL)
				goto done;

			LWLockAcquire(&layer->lock, LW_EXCLUSIVE);

			if (XLogRecHasBlockImage(reader, block_id))
			{
				/*
				 * [Zhao] 8KB stack buffer is fine here; not recursive,
				 * PG uses stack page buffers widely.  Could optimize to write
				 * directly into the shmem pool to avoid the intermediate copy,
				 * but StrataMemTablePut does its own memcpy anyway.
				 */
				/* FPI: restore full page image and store */
				char	page_buf[BLCKSZ];

				if (RestoreBlockImage(reader, block_id, page_buf))
				{
					PageSetLSN((Page) page_buf, lsn);

					rc = StrataMemTablePut(layer, &key, lsn,
											 page_buf, BLCKSZ, true, true);
					if (rc != 0)
						elog(ERROR, "strata: WAL catch-up pool exhausted mid-record "
							 "(increase strata_pool_size_mb)");
					nblocks++;
				}
			}
			else
			{
				/*
				 * Delta: store the raw XLogRecord bytes.
				 *
				 * Use StrataIngestGetRawRecord() to get the contiguous
				 * on-disk format.  The 'record' pointer from
				 * XLogReadRecord points to &decoded->header inside the
				 * DecodedXLogRecord, NOT to the raw record payload.
				 */
				const char *raw = StrataIngestGetRawRecord(reader);
				bool	will_init =
					(reader->record->blocks[block_id].flags &
					 BKPBLOCK_WILL_INIT) != 0;

				rc = StrataMemTablePut(layer, &key, lsn,
										 raw, record->xl_tot_len, will_init, false);
				if (rc != 0)
					elog(ERROR, "strata: WAL catch-up pool exhausted mid-record "
						 "(increase strata_pool_size_mb)");
				nblocks++;
			}

			StrataIngestUpdateRelSize(layer, rlocator, forknum,
									  blknum, lsn);

			LWLockRelease(&layer->lock);
		}

		/* --- Record-level dispatch for all resource managers --- */
		StrataIngestDispatchRecord(reader, lsn);

		/*
		 * Update ingested_lsn AFTER the complete record is processed,
		 * then check pool usage and flush if needed.  This ensures
		 * rotation only happens at clean record boundaries.
		 */
		StrataGlobal->ingested_lsn = lsn;
		strata_reingest_check_flush();
	}

done:

	/* Track reader position for next catch-up and persist to disk */
	if (reader->EndRecPtr != InvalidXLogRecPtr)
	{
		StrataGlobal->ingested_lsn = reader->EndRecPtr;
		/*
		 * [Zhao] (DONE) Called once per catch-up (not per WAL record); writes
		 * ~20 bytes.  Negligible cost.  Async ingest worker now handles
		 * continuous ingestion; this sync path is only for initial startup.
		 */
		StrataPersistIngestedLsn();
	}

	/* Cleanup */
	StrataIngestSegmentClose(reader);
	XLogReaderFree(reader);

	elog(LOG, "strata: WAL catch-up complete: %d records, %d blocks ingested",
		 nrecords, nblocks);
}

/*
 * StrataWaitForIngest
 *		Wait for the background ingest worker to reach target_lsn.
 *
 * Wakes the ingest worker and sleeps on ingest_cv until ingested_lsn
 * >= target_lsn.  Uses a short per-iteration timeout (1s) so the loop
 * can respond to interrupts (shutdown, query cancel).
 *
 * Returns true if ingested_lsn >= target_lsn, false on timeout.
 *
 * Falls back to synchronous StrataWalCatchUp() if the ingest worker
 * is not running yet (startup, or strata disabled).
 */
bool
StrataWaitForIngest(XLogRecPtr target_lsn, long timeout_ms)
{
	long	elapsed_ms = 0;

	if (!strata_enabled || StrataGlobal == NULL)
		return true;

	/*
	 * If the ingest worker is not running yet (e.g., during startup
	 * before initial_catchup_done, or worker crashed), fall back to
	 * synchronous catch-up.
	 */
	if (!StrataGlobal->initial_catchup_done ||
		StrataGlobal->ingest_worker_latch == NULL)
	{
		StrataWalCatchUp();
		return true;
	}

	/* Already satisfied? */
	if (StrataGlobal->ingested_lsn >= target_lsn)
		return true;

	/* Wake the ingest worker */
	SetLatch(StrataGlobal->ingest_worker_latch);

	/*
	 * Wait on the condition variable until ingested_lsn >= target_lsn.
	 *
	 * The ingest worker broadcasts ingest_cv after processing records.
	 * WAL flush to disk happens naturally (PG flushes at commit + WAL
	 * writer); the ingest worker can only advance ingested_lsn after
	 * reading flushed WAL from disk.
	 */
	if (strata_wait_ingest_event == 0)
		strata_wait_ingest_event = WaitEventExtensionNew("StrataWaitForIngest");

	ConditionVariablePrepareToSleep(&StrataGlobal->ingest_cv);
	while (StrataGlobal->ingested_lsn < target_lsn)
	{
		CHECK_FOR_INTERRUPTS();

		ConditionVariableTimedSleep(&StrataGlobal->ingest_cv,
									1000,	/* 1s per iteration */
									strata_wait_ingest_event);
		elapsed_ms += 1000;

		if (timeout_ms > 0 && elapsed_ms >= timeout_ms)
		{
			ConditionVariableCancelSleep();
			return false;	/* timeout */
		}
	}
	ConditionVariableCancelSleep();
	return true;
}
