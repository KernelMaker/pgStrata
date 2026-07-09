/*-------------------------------------------------------------------------
 *
 * strata_compact_worker.c
 *	  Background compaction worker for the Strata storage engine.
 *
 *	  Monitors the L0 layer count and runs StrataCompactL0ToL1() when
 *	  the count reaches strata_l0_compaction_trigger.  Signaled by the
 *	  flush worker via latch after each new L0 is registered.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_compact_worker.c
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
#include "storage/strata/strata_compact.h"
#include "storage/strata/strata_compact_worker.h"
#include "storage/strata/strata_global.h"
#include "storage/strata/strata_image.h"
#include "tcop/tcopprot.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/wait_event.h"

static uint32 strata_compact_wait_event = 0;

static void
strata_compact_worker_shmem_exit(int code, Datum arg)
{
	StrataGlobal->compact_worker_latch = NULL;
	StrataGlobal->compact_worker_pid = 0;
}

/*
 * StrataCompactWorkerMain
 *		Entry point for the background compaction worker.
 *
 * Sleeps on a latch until the flush worker signals that the L0 count
 * has reached strata_l0_compaction_trigger, then runs compaction.
 * Uses WL_EXIT_ON_PM_DEATH for immediate shutdown response.
 */
void
StrataCompactWorkerMain(Datum main_arg)
{
	/* Set up signal handlers */
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, die);

	BackgroundWorkerUnblockSignals();

	/* Register our latch so the flush worker can wake us */
	StrataGlobal->compact_worker_latch = MyLatch;
	StrataGlobal->compact_worker_pid = MyProcPid;
	before_shmem_exit(strata_compact_worker_shmem_exit, (Datum) 0);

	/*
	 * Allocate work buffers in our own process context.
	 * Needed for future retention (inline page reconstruction via redo).
	 */
	StrataWorkBufs = (StrataWorkBuffers *)
		MemoryContextAllocZero(TopMemoryContext, sizeof(StrataWorkBuffers));

	/* Register custom wait event */
	if (strata_compact_wait_event == 0)
		strata_compact_wait_event = WaitEventExtensionNew("StrataCompactMain");

	elog(LOG, "strata compact worker started (pid %d)", MyProcPid);

	/* Main loop */
	for (;;)
	{
		bool	need_compact;

		ResetLatch(MyLatch);
		CHECK_FOR_INTERRUPTS();

		if (ConfigReloadPending)
		{
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);
		}

		/* Check if L0 count has reached the compaction trigger (0 = disabled) */
		LWLockAcquire(&StrataGlobal->global_lock, LW_SHARED);
		need_compact = (strata_l0_compaction_trigger > 0 &&
						StrataGlobal->file_map.num_l0 >= strata_l0_compaction_trigger);
		LWLockRelease(&StrataGlobal->global_lock);

		if (need_compact)
		{
			StrataCompactL0ToL1();
			StrataTryDeletePendingFiles();

			/* Wake flush worker if it's stalled on L0 back-pressure */
			if (StrataGlobal->flush_worker_latch != NULL)
				SetLatch(StrataGlobal->flush_worker_latch);

			/* Loop immediately; more L0 may have accumulated during compaction */
			continue;
		}

		/*
		 * No compaction pending: run the image generation pass.  It
		 * gates itself on WAL distance and yields back here when L0
		 * layers pile up, so compaction always takes priority.
		 */
		StrataImageCheckAndGenerate(false);

		/* Nothing to do: sleep until signaled or timeout */
		(void) WaitLatch(MyLatch,
						 WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
						 1000L,		/* 1 second, periodic re-check */
						 strata_compact_wait_event);
	}
}

/*
 * StrataCompactWorkerRegister
 *		Register the compact background worker with the postmaster.
 *
 * Called during postmaster startup, before shared memory is initialized.
 */
void
StrataCompactWorkerRegister(void)
{
	BackgroundWorker worker;

	if (!strata_enabled)
		return;

	memset(&worker, 0, sizeof(worker));
	snprintf(worker.bgw_name, BGW_MAXLEN, "strata compact worker");
	snprintf(worker.bgw_type, BGW_MAXLEN, "strata compact worker");
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS;
	worker.bgw_start_time = BgWorkerStart_ConsistentState;
	worker.bgw_restart_time = 5;		/* restart after 5 seconds on crash */
	snprintf(worker.bgw_library_name, BGW_MAXLEN, "postgres");
	snprintf(worker.bgw_function_name, BGW_MAXLEN, "StrataCompactWorkerMain");
	worker.bgw_main_arg = (Datum) 0;
	worker.bgw_notify_pid = 0;

	RegisterBackgroundWorker(&worker);
}
