/*-------------------------------------------------------------------------
 *
 * strata_flush_worker.c
 *	  Background flush worker for the Strata storage engine.
 *
 *	  Dequeues frozen pool slots and writes them to delta layer files
 *	  on disk, freeing the pool for reuse.  Runs as a PostgreSQL
 *	  background worker process.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_flush_worker.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "miscadmin.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "storage/strata/strata_flush.h"
#include "storage/strata/strata_flush_worker.h"
#include "storage/strata/strata_global.h"
#include "storage/strata/strata_filemap.h"
#include "tcop/tcopprot.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/wait_event.h"

static uint32 strata_flush_wait_event = 0;

static void
strata_flush_worker_shmem_exit(int code, Datum arg)
{
	StrataGlobal->flush_worker_latch = NULL;
	StrataGlobal->flush_worker_pid = 0;
}

/*
 * StrataFlushWorkerMain
 *		Entry point for the background flush worker.
 */
void
StrataFlushWorkerMain(Datum main_arg)
{
	/* Set up signal handlers */
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, die);

	BackgroundWorkerUnblockSignals();

	/* Register our latch so producers can wake us */
	StrataGlobal->flush_worker_latch = MyLatch;
	StrataGlobal->flush_worker_pid = MyProcPid;
	before_shmem_exit(strata_flush_worker_shmem_exit, (Datum) 0);

	/*
	 * Allocate work buffers in our own process context.
	 * Needed for StrataFlushFrozenLayer -> StrataMemTableIterate -> palloc.
	 */
	StrataWorkBufs = (StrataWorkBuffers *)
		MemoryContextAllocZero(TopMemoryContext, sizeof(StrataWorkBuffers));

	/* Register custom wait event */
	if (strata_flush_wait_event == 0)
		strata_flush_wait_event = WaitEventExtensionNew("StrataFlushMain");

	elog(LOG, "strata flush worker started (pid %d)", MyProcPid);

	/* Main loop */
	for (;;)
	{
		int		pool_idx;

		ResetLatch(MyLatch);
		CHECK_FOR_INTERRUPTS();

		if (ConfigReloadPending)
		{
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);
		}

		/* Dequeue one frozen pool slot */
		LWLockAcquire(&StrataGlobal->global_lock, LW_EXCLUSIVE);
		pool_idx = strata_flush_queue_dequeue();
		LWLockRelease(&StrataGlobal->global_lock);

		if (pool_idx >= 0)
		{
			StrataPoolSlot *slot = &StrataGlobal->slots[pool_idx];

			Assert(slot->state == STRATA_POOL_FROZEN);

			/*
			 * Back-pressure: if L0 is near capacity and compaction is
			 * enabled, signal the compact worker and wait for it to
			 * reduce the L0 count.  Compact worker SetLatches us after
			 * each compaction.  Skip when compaction is disabled
			 * (trigger=0) to avoid stalling forever.
			 */
			if (strata_l0_compaction_trigger > 0 &&
				StrataGlobal->file_map.num_l0 >= STRATA_MAX_L0_LAYERS - 1)
			{
				if (StrataGlobal->compact_worker_latch != NULL)
					SetLatch(StrataGlobal->compact_worker_latch);

				elog(LOG, "strata flush: L0 near capacity (%d/%d), waiting for compaction",
					 StrataGlobal->file_map.num_l0, STRATA_MAX_L0_LAYERS);

				while (StrataGlobal->file_map.num_l0 >= STRATA_MAX_L0_LAYERS - 1)
				{
					(void) WaitLatch(MyLatch,
									 WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
									 1000L,
									 strata_flush_wait_event);
					ResetLatch(MyLatch);
					CHECK_FOR_INTERRUPTS();
				}
			}

			/* Flush the frozen layer to a delta file */
			if (StrataFlushFrozenLayer(slot) < 0)
				elog(WARNING, "strata flush worker: flush failed, slot remains FROZEN");

			/* Check for more work immediately (no sleep) */
			continue;
		}

		/* No work: sleep until signaled or timeout */
		(void) WaitLatch(MyLatch,
						 WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
						 1000L,		/* 1 second timeout */
						 strata_flush_wait_event);
	}
}

/*
 * StrataFlushWorkerRegister
 *		Register the flush background worker with the postmaster.
 *
 * Called during postmaster startup, before shared memory is initialized.
 */
void
StrataFlushWorkerRegister(void)
{
	BackgroundWorker worker;

	if (!strata_enabled)
		return;

	memset(&worker, 0, sizeof(worker));
	snprintf(worker.bgw_name, BGW_MAXLEN, "strata flush worker");
	snprintf(worker.bgw_type, BGW_MAXLEN, "strata flush worker");
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS;
	worker.bgw_start_time = BgWorkerStart_ConsistentState;
	worker.bgw_restart_time = 5;		/* restart after 5 seconds on crash */
	snprintf(worker.bgw_library_name, BGW_MAXLEN, "postgres");
	snprintf(worker.bgw_function_name, BGW_MAXLEN, "StrataFlushWorkerMain");
	worker.bgw_main_arg = (Datum) 0;
	worker.bgw_notify_pid = 0;

	RegisterBackgroundWorker(&worker);
}
