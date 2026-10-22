/*-------------------------------------------------------------------------
 *
 * strata_ingest_worker.c
 *	  Background WAL ingest worker for the Strata storage engine.
 *
 *	  Continuously reads WAL as it is generated, writing entries into
 *	  the in-memory layer.  When the active pool is full, freezes and
 *	  enqueues for the background flush worker.
 *
 *	  The synchronous StrataWalCatchUp() in strata_walingest.c handles
 *	  the initial startup catch-up.  This worker takes over after that.
 *
 *	  Shared ingest helpers (relsize update, SMGR create/truncate,
 *	  record-level dispatch, etc.) live in strata_walingest_common.c.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_ingest_worker.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <unistd.h>

#include "access/xlog.h"
#include "access/xlog_internal.h"
#include "access/xlogreader.h"
#include "access/rmgr.h"
#include "miscadmin.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/bufpage.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "storage/strata/strata_flush.h"
#include "storage/strata/strata_global.h"
#include "storage/strata/strata_ingest_worker.h"
#include "storage/strata/strata_memtable.h"
#include "storage/strata/strata_key.h"
#include "storage/strata/strata_walingest_common.h"
#include "storage/condition_variable.h"
#include "tcop/tcopprot.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"

static uint32 strata_ingest_wait_event = 0;

/* ----------------------------------------------------------------
 *	XLogReader read_page callback (async-specific)
 *
 *	Unlike the sync path, this checks GetFlushRecPtr() to only read
 *	WAL that has been durably flushed to disk.  Returns partial page
 *	lengths for the active WAL page so XLogReader re-invokes when
 *	more WAL becomes available.
 * ----------------------------------------------------------------
 */
static int
ingest_read_page(XLogReaderState *reader,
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
	int			readLen;
	XLogRecPtr	flushedUpto;

	XLByteToSeg(targetPagePtr, targetSegNo, wal_segment_size);
	targetPageOff = XLogSegmentOffset(targetPagePtr, wal_segment_size);

	/*
	 * Determine how much of this page has been flushed to stable storage.
	 *
	 * Use GetFlushRecPtr(): the position up to which WAL has been both
	 * written and fsynced.  XLogFlush always writes complete 8KB pages
	 * via pg_pwrite, so pread() can safely read the full page.
	 *
	 * For the page containing the flush point, return partial readLen so
	 * XLogReader re-invokes this callback when more WAL is flushed.
	 * Same pattern as PG's streaming recovery (xlogrecovery.c:3408-3417).
	 *
	 * Principle: pgStrata only ingests durable WAL.  Unflushed records
	 * (in WAL buffers only) are not ingested until PG flushes them;
	 * typically at commit time or via the WAL writer.
	 */
	flushedUpto = GetFlushRecPtr(NULL);

	if (flushedUpto < targetPagePtr + reqLen)
		return -1;		/* page not flushed to disk yet */

	if ((targetPagePtr / XLOG_BLCKSZ) != (flushedUpto / XLOG_BLCKSZ))
		readLen = XLOG_BLCKSZ;				/* fully flushed, immutable page */
	else
		readLen = flushedUpto - targetPagePtr;	/* active page, partial */

	if (readLen < reqLen)
		return -1;		/* can't satisfy the request yet */

	/* Open segment file if needed */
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
			return -1;		/* WAL file not available yet */
		priv->seg_no = targetSegNo;
	}

	nread = pg_pread(priv->seg_fd, readBuf, XLOG_BLCKSZ, targetPageOff);
	if (nread < readLen)
		return -1;

	reader->seg.ws_tli = priv->timeline;
	return readLen;
}

/* ----------------------------------------------------------------
 *	Freeze triggers
 *
 *	Three events freeze the active pool, always at ingested_lsn (a
 *	clean record boundary):
 *
 *	  1. Pool size: used bytes exceed the configured target
 *	     (ingest_check_pool_rotate, after each ingested record).
 *	  2. WAL distance: strata_freeze_wal_distance_mb of WAL passed
 *	     since the last freeze.  Bounds the WAL pinned by
 *	     persisted_lsn independently of pool fill.
 *	  3. Timeout: the pool has been open for strata_freeze_timeout
 *	     since the last freeze.  Bounds pin staleness under light
 *	     load.
 *
 *	Triggers 2 and 3 fire only when the pool is non-empty: freezing
 *	an empty pool would emit an empty layer file, and an idle system
 *	generates almost no WAL to pin.
 * ----------------------------------------------------------------
 */

/* Worker-local trigger state, (re)established on every freeze */
static XLogRecPtr	last_freeze_lsn = InvalidXLogRecPtr;
static TimestampTz	last_freeze_ts = 0;

/* Rate limiter for the pinned-WAL warning: once per threshold crossing */
static bool			pin_warning_issued = false;

static void
freeze_triggers_reset(void)
{
	last_freeze_lsn = StrataGlobal->ingested_lsn;
	last_freeze_ts = GetCurrentTimestamp();
}

/*
 * Called after each fully-ingested WAL record.  If the pool's used
 * bytes exceed the configured target size, freeze and rotate to a
 * new pool.
 */
static void
ingest_check_pool_rotate(void)
{
	StrataMemPool *pool = StrataGetActivePool();

	if (pool == NULL || pool->used <= StrataGlobal->pool_target_size)
		return;

	/* Freeze at ingested_lsn: the last fully-completed record */
	for (;;)
	{
		int		rc = StrataFreezeAndEnqueue(StrataGlobal->ingested_lsn);

		if (rc >= 0)
			break;

		/*
		 * The open memtable starts at or beyond ingested_lsn, which
		 * happens after a mid-record rotation chose its freeze LSN past
		 * the record's end.  Nothing this loop could wait for changes
		 * that; the pool stays over target until the next record moves
		 * ingested_lsn past the memtable start, and the rotation is
		 * retried after it.  The overshoot is bounded by what a single
		 * record adds to the pool.
		 */
		if (rc == STRATA_FREEZE_NO_WAL)
			return;

		/*
		 * No free pool (back-pressure).  Wait for the flush worker
		 * to free a pool.
		 */
		(void) WaitLatch(MyLatch,
						 WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
						 1000L,
						 PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
		CHECK_FOR_INTERRUPTS();
	}

	freeze_triggers_reset();
}

/*
 * Called once per main-loop iteration (at least every 100ms when
 * idle).  Fires the WAL-distance and timeout triggers, and emits the
 * pinned-WAL warning when strata_max_pinned_wal_mb is exceeded.
 *
 * Unlike pool rotation there is no back-pressure here: if no free
 * pool slot is available the flush pipeline is already the
 * bottleneck, so the attempt is simply retried on a later iteration.
 */
static void
ingest_check_freeze_triggers(void)
{
	StrataMemPool  *pool = StrataGetActivePool();
	XLogRecPtr		ingested = StrataGlobal->ingested_lsn;
	bool			fire = false;

	/*
	 * Both triggers require actual progress (ingested > last_freeze_lsn):
	 * entries can sit in the pool at LSNs the ingest cursor has not
	 * completed yet, and freezing without progress would produce a layer
	 * with an empty LSN range.  StrataFreezeAndEnqueue enforces the same
	 * invariant against the open memtable's start_lsn, which also covers
	 * freezes done by other processes behind our back.
	 */
	if (pool != NULL && pool->used > 0 &&
		!XLogRecPtrIsInvalid(last_freeze_lsn) &&
		ingested > last_freeze_lsn)
	{
		if (strata_freeze_wal_distance_mb > 0 &&
			ingested >= last_freeze_lsn +
			((uint64) strata_freeze_wal_distance_mb << 20))
			fire = true;

		if (!fire && strata_freeze_timeout > 0 &&
			TimestampDifferenceExceeds(last_freeze_ts,
									   GetCurrentTimestamp(),
									   strata_freeze_timeout * 1000))
			fire = true;
	}

	if (fire && StrataFreezeAndEnqueue(ingested) >= 0)
		freeze_triggers_reset();

	/*
	 * Warn-and-hold: the pin is never released (recycling WAL before
	 * persisted_lsn would make the layer store unrebuildable after a
	 * crash), so past the threshold all we do is warn, once per
	 * crossing.
	 */
	if (strata_max_pinned_wal_mb >= 0)
	{
		XLogRecPtr	flushed = GetFlushRecPtr(NULL);
		XLogRecPtr	retention = StrataGetRetentionLsn();
		uint64		pinned = 0;

		if (!XLogRecPtrIsInvalid(retention) && flushed > retention)
			pinned = flushed - retention;

		if (pinned > ((uint64) strata_max_pinned_wal_mb << 20))
		{
			if (!pin_warning_issued)
			{
				elog(WARNING, "strata: pinned WAL %lu MB exceeds strata_max_pinned_wal_mb (%d MB); "
					 "WAL recycling is blocked until flushes advance persisted_lsn (%X/%X)",
					 (unsigned long) (pinned >> 20),
					 strata_max_pinned_wal_mb,
					 LSN_FORMAT_ARGS(StrataGlobal->persisted_lsn));
				pin_warning_issued = true;
			}
		}
		else
			pin_warning_issued = false;
	}
}

/* ----------------------------------------------------------------
 *	Process one WAL record
 * ----------------------------------------------------------------
 */

static void
ingest_one_record(XLogReaderState *reader, XLogRecord *record)
{
	XLogRecPtr			lsn = reader->EndRecPtr;
	StrataMemTable   *layer;
	int					block_id;

	/*
	 * NOTE: ingested_lsn is updated at the END of this function, after all
	 * per-block and record-level dispatch is complete.  This prevents a race
	 * where StrataWaitForIngest sees ingested_lsn >= target_lsn (via its
	 * 1-second timeout polling) before the record has been fully processed
	 * (e.g., ts-lsn index not yet populated for XACT_COMMIT).
	 */

	/* --- Per-block references (FPI + delta) --- */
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
			return;

		LWLockAcquire(&layer->lock, LW_EXCLUSIVE);

		if (XLogRecHasBlockImage(reader, block_id))
		{
			char	page_buf[BLCKSZ];

			if (RestoreBlockImage(reader, block_id, page_buf))
			{
				PageSetLSN((Page) page_buf, lsn);
				rc = StrataMemTablePut(layer, &key, lsn,
									   page_buf, BLCKSZ, true, true);
				if (rc != 0)
					elog(ERROR, "strata ingest: pool exhausted mid-record "
						 "(increase strata_pool_size_mb)");
			}
		}
		else
		{
			const char *raw = StrataIngestGetRawRecord(reader);
			bool	will_init =
				(reader->record->blocks[block_id].flags &
				 BKPBLOCK_WILL_INIT) != 0;

			rc = StrataMemTablePut(layer, &key, lsn,
								   raw, record->xl_tot_len,
								   will_init, false);
			if (rc != 0)
				elog(ERROR, "strata ingest: pool exhausted mid-record "
					 "(increase strata_pool_size_mb)");
		}

		StrataIngestUpdateRelSize(layer, rlocator, forknum, blknum, lsn);
		LWLockRelease(&layer->lock);
	}

	/* --- Record-level dispatch --- */
	StrataIngestDispatchRecord(reader, lsn);

	/*
	 * Update ingested_lsn AFTER all processing is complete.  This ensures
	 * that any backend polling ingested_lsn (via StrataWaitForIngest timeout)
	 * won't see the advance until the record's side effects (ts-lsn index,
	 * CLOG entries, replorigin state, etc.) are visible.
	 */
	StrataGlobal->ingested_lsn = lsn;

	/*
	 * Check pool usage after the complete record.  If the pool exceeds
	 * the configured target size, freeze at ingested_lsn (a clean record
	 * boundary) and rotate to a new pool.
	 */
	ingest_check_pool_rotate();
}

/* ----------------------------------------------------------------
 *	Worker main loop
 * ----------------------------------------------------------------
 */

/*
 * Clear shmem latch pointer on worker exit so other workers
 * don't SetLatch on a stale/freed PGPROC latch.
 */
static void
strata_ingest_worker_shmem_exit(int code, Datum arg)
{
	StrataGlobal->ingest_worker_latch = NULL;
	StrataGlobal->ingest_worker_pid = 0;
}

void
StrataIngestWorkerMain(Datum main_arg)
{
	XLogReaderState			   *reader;
	StrataIngestReaderPrivate	priv;
	XLogRecord				   *record;
	char					   *errormsg;

	/* Set up signal handlers */
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, die);

	BackgroundWorkerUnblockSignals();

	/* Register our latch for WAL availability notifications */
	StrataGlobal->ingest_worker_latch = MyLatch;
	StrataGlobal->ingest_worker_pid = MyProcPid;
	before_shmem_exit(strata_ingest_worker_shmem_exit, (Datum) 0);

	/* Allocate work buffers */
	StrataWorkBufs = (StrataWorkBuffers *)
		MemoryContextAllocZero(TopMemoryContext, sizeof(StrataWorkBuffers));

	/* Register custom wait event */
	if (strata_ingest_wait_event == 0)
		strata_ingest_wait_event = WaitEventExtensionNew("StrataIngestMain");

	/*
	 * Wait for initial synchronous catch-up to complete.
	 * This runs in the postmaster during StrataGlobalShmemInit().
	 */
	while (!StrataGlobal->initial_catchup_done)
	{
		CHECK_FOR_INTERRUPTS();
		(void) WaitLatch(MyLatch,
						 WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
						 100L,	/* 100ms */
						 strata_ingest_wait_event);
		ResetLatch(MyLatch);
	}

	elog(LOG, "strata ingest worker started (pid %d), ingested_lsn = %X/%X",
		 MyProcPid, LSN_FORMAT_ARGS(StrataGlobal->ingested_lsn));

	/*
	 * Strata V1 only supports timeline 1.  After standby promotion,
	 * WAL switches to a new timeline that the ingest worker cannot
	 * follow.  Reject early rather than silently diverging from md.c.
	 */
	{
		TimeLineID tli = GetWALInsertionTimeLine();

		if (tli != 1)
			ereport(FATAL,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("strata does not support timeline switches"),
					 errdetail("Current timeline is %u, but strata requires timeline 1.", tli),
					 errhint("Disable strata_enabled before promoting a standby.")));
	}

	/* Set up XLogReader */
	priv.timeline = 1;			/* [Zhao] V1: single timeline only (Phase 6) */
	priv.seg_fd = -1;
	priv.seg_no = 0;

	reader = XLogReaderAllocate(wal_segment_size, DataDir,
								XL_ROUTINE(.page_read = ingest_read_page,
										   .segment_close = StrataIngestSegmentClose),
								&priv);
	if (reader == NULL)
		elog(ERROR, "strata ingest worker: failed to allocate XLogReader");

	XLogBeginRead(reader, StrataGlobal->ingested_lsn);

	/*
	 * Baseline for the WAL-distance and timeout triggers: pretend the
	 * last freeze happened right here.  Everything below ingested_lsn
	 * is covered by persisted layers plus the catch-up that just ran.
	 */
	freeze_triggers_reset();

	/* Main loop: continuously read and ingest WAL */
	for (;;)
	{
		bool	made_progress = false;

		ResetLatch(MyLatch);
		CHECK_FOR_INTERRUPTS();

		if (ConfigReloadPending)
		{
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);
		}

		/* Process available WAL records */
		while ((record = XLogReadRecord(reader, &errormsg)) != NULL)
		{
			ingest_one_record(reader, record);
			made_progress = true;

			CHECK_FOR_INTERRUPTS();
		}

		/*
		 * Handle XLogReader errors.
		 *
		 * After crash recovery, persisted_lsn may land inside a post-recovery
		 * WAL record rather than at a record boundary.  This happens because
		 * recovery may determine the last valid pre-crash record ends BEFORE
		 * persisted_lsn (the crash left a partially-written record that the
		 * ingest worker's XLogReader accepted but PG's recovery rejected).
		 * Recovery then writes the end-of-recovery checkpoint starting from
		 * the earlier position, so persisted_lsn falls mid-record.
		 *
		 * Fix: use XLogFindNextRecord to locate the next valid record
		 * boundary and restart the reader from there.  No WAL data is lost
		 * because everything up to persisted_lsn was already flushed to
		 * layer files.
		 */
		if (errormsg != NULL)
		{
			XLogRecPtr	stuck_pos = reader->EndRecPtr;
			XLogRecPtr	next_rec;

			elog(LOG, "strata ingest: XLogReadRecord error at %X/%X: %s",
				 LSN_FORMAT_ARGS(stuck_pos), errormsg);

			next_rec = XLogFindNextRecord(reader, stuck_pos);
			if (next_rec != InvalidXLogRecPtr && next_rec != stuck_pos)
			{
				elog(LOG, "strata ingest: re-synchronizing from %X/%X to "
					 "next valid record at %X/%X",
					 LSN_FORMAT_ARGS(stuck_pos),
					 LSN_FORMAT_ARGS(next_rec));
				XLogBeginRead(reader, next_rec);
				StrataGlobal->ingested_lsn = next_rec;

				/* Retry immediately instead of sleeping */
				continue;
			}
		}

		/* Wake any backends waiting in StrataWaitForIngest */
		if (made_progress)
		{
			XLogRecPtr	flush_ptr = GetFlushRecPtr(NULL);
			XLogRecPtr	ingested = StrataGlobal->ingested_lsn;

			ConditionVariableBroadcast(&StrataGlobal->ingest_cv);

			/*
			 * Warn if ingest lag exceeds 50% of max_wal_size.  At that
			 * point checkpoint-driven WAL recycling is approaching the
			 * retention boundary.
			 */
			if (flush_ptr > ingested)
			{
				uint64	lag = flush_ptr - ingested;
				uint64	threshold = (uint64) max_wal_size_mb * (1024 * 1024) / 2;

				if (lag > threshold)
					elog(WARNING, "strata ingest: WAL lag %lu MB exceeds 50%% of "
						 "max_wal_size (%d MB); flushed=%X/%X, ingested=%X/%X",
						 (unsigned long)(lag / (1024 * 1024)),
						 max_wal_size_mb,
						 LSN_FORMAT_ARGS(flush_ptr),
						 LSN_FORMAT_ARGS(ingested));
			}
		}

		/* Light-load freeze triggers and pinned-WAL warning */
		ingest_check_freeze_triggers();

		if (!made_progress)
		{
			/* No WAL available: sleep until notified or timeout */
			(void) WaitLatch(MyLatch,
							 WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
							 100L,	/* 100ms poll interval */
							 strata_ingest_wait_event);
		}
	}

	/* Not reached; worker runs until SIGTERM */
	StrataIngestSegmentClose(reader);
	XLogReaderFree(reader);
}

/* ----------------------------------------------------------------
 *	Registration and wakeup
 * ----------------------------------------------------------------
 */

void
StrataIngestWorkerRegister(void)
{
	BackgroundWorker worker;

	if (!strata_enabled)
		return;

	memset(&worker, 0, sizeof(worker));
	snprintf(worker.bgw_name, BGW_MAXLEN, "strata ingest worker");
	snprintf(worker.bgw_type, BGW_MAXLEN, "strata ingest worker");
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS;
	worker.bgw_start_time = BgWorkerStart_ConsistentState;
	worker.bgw_restart_time = 5;
	snprintf(worker.bgw_library_name, BGW_MAXLEN, "postgres");
	snprintf(worker.bgw_function_name, BGW_MAXLEN, "StrataIngestWorkerMain");
	worker.bgw_main_arg = (Datum) 0;
	worker.bgw_notify_pid = 0;

	RegisterBackgroundWorker(&worker);
}

/*
 * StrataIngestWakeup
 *		Called from xlog.c after WAL is flushed to disk.
 *		Sets the ingest worker's latch so it wakes up promptly.
 */
void
StrataIngestWakeup(void)
{
	if (StrataGlobal != NULL && StrataGlobal->ingest_worker_latch != NULL)
		SetLatch(StrataGlobal->ingest_worker_latch);
}
