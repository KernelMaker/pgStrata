/*-------------------------------------------------------------------------
 *
 * strata_timetravel.c
 *	  Per-backend Time Travel state for the Strata storage engine.
 *
 *	  Manages the per-backend flag and target LSN for Time Travel mode.
 *	  Implements the strata.travel_time GUC check/assign hooks,
 *	  synthetic MVCC snapshot construction, and local buffer cleanup.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_timetravel.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/transam.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/pg_control.h"
#include "storage/buf_internals.h"
#include "storage/bufmgr.h"
#include "storage/smgr.h"
#include "storage/strata/strata_global.h"
#include "storage/strata/strata_meta_ingest.h"
#include "storage/strata/strata_timetravel.h"
#include "storage/strata/strata_tslsn.h"
#include "storage/strata/strata_walingest.h"
#include "nodes/miscnodes.h"
#include "utils/builtins.h"
#include "utils/datetime.h"
#include "optimizer/cost.h"
#include "utils/guc.h"
#include "utils/inval.h"
#include "utils/timestamp.h"

/*
 * Resolved form of a strata.travel_time value, built in the check hook
 * and applied by the assign hook (GUC "extra" mechanism).
 */
typedef struct StrataTravelTimeExtra
{
	XLogRecPtr		lsn;
	TransactionId	next_xid;
	TransactionId	oldest_xid;		/* from the checkpoint at or before lsn */
} StrataTravelTimeExtra;

/* Per-backend Time Travel state */
static bool strata_tt_active = false;
static XLogRecPtr strata_tt_lsn = InvalidXLogRecPtr;
static TransactionId strata_tt_next_xid = InvalidTransactionId;

/* Synthetic snapshot for Time Travel */
static SnapshotData strata_tt_snapshot_data;
static bool strata_tt_snapshot_valid = false;

/* Saved session state before Time Travel activation */
static bool strata_tt_saved_default_read_only = false;
static bool strata_tt_saved_xact_read_only = false;
static int  strata_tt_saved_max_parallel_workers_per_gather = 2;

/* Defined here, declared in smgr.h -- bufmgr.c checks this flag */
bool smgr_force_sync_reads = false;

/* Forward declaration */
static void StrataSetupTimeTravelSnapshot(XLogRecPtr target_lsn,
										  TransactionId next_xid,
										  TransactionId oldest_xid);


/* ----------------------------------------------------------------
 *	Core Time Travel state management
 * ----------------------------------------------------------------
 */

bool
StrataTimeTravelActive(void)
{
	return strata_tt_active;
}

XLogRecPtr
StrataTimeTravelLsn(void)
{
	return strata_tt_lsn;
}

void
StrataTimeTravelSet(XLogRecPtr target_lsn)
{
	strata_tt_active = true;
	strata_tt_lsn = target_lsn;
	smgr_force_sync_reads = true;
}

void
StrataTimeTravelReset(void)
{
	strata_tt_active = false;
	strata_tt_lsn = InvalidXLogRecPtr;
	strata_tt_next_xid = InvalidTransactionId;
	strata_tt_snapshot_valid = false;
	smgr_force_sync_reads = false;
}


/* ----------------------------------------------------------------
 *	GUC check hook: strata.travel_time
 *
 *	Everything that can fail lives here: source/enabled validation,
 *	timestamp parsing (soft errors), the written-transaction check,
 *	timestamp-to-LSN resolution, and the checkpoint lookup that seeds
 *	the synthetic snapshot.  The result is stashed in *extra
 *	for the assign hook, which must never throw (it re-runs during
 *	transaction abort when AtEOXact_GUC restores a SET LOCAL value).
 * ----------------------------------------------------------------
 */
bool
strata_travel_time_check(char **newval, void **extra, GucSource source)
{
	TimestampTz		target_ts;
	XLogRecPtr		lsn;
	TransactionId	next_xid;
	CheckPoint		cp;
	Datum			tsdatum;
	ErrorSaveContext escontext = {T_ErrorSaveContext};
	StrataTravelTimeExtra *myextra;

	/* NULL or empty string means reset -- always OK */
	if (*newval == NULL || (*newval)[0] == '\0')
		return true;

	/*
	 * Only allow SET (session) and connection-string (client) sources.
	 * Reject postgresql.conf, ALTER SYSTEM, ALTER DATABASE ... SET, and
	 * ALTER ROLE ... SET: these would silently put all affected connections
	 * into read-only Time Travel mode.
	 */
	if (source != PGC_S_SESSION && source != PGC_S_CLIENT)
	{
		GUC_check_errdetail("strata.travel_time is a per-session parameter.");
		GUC_check_errhint("Use SET strata.travel_time = '...' within a session, "
						  "or pass it via the connection string.");
		return false;
	}

	/* strata must be enabled */
	if (!strata_enabled)
	{
		GUC_check_errdetail("strata.travel_time requires strata_enabled = on.");
		return false;
	}

	/*
	 * Everything that can fail happens here, in the check hook: the assign
	 * hook runs again during transaction abort (AtEOXact_GUC restoring a
	 * SET LOCAL), where an ERROR would escalate.  Parse the timestamp
	 * softly and resolve it to an LSN now; the assign hook just applies
	 * the precomputed result from *extra.  This also freezes the value's
	 * meaning at SET time: a rollback re-assignment must not re-derive it
	 * under, say, a different DateStyle.
	 */
	if (!DirectInputFunctionCallSafe(timestamptz_in, *newval,
									 InvalidOid, -1,
									 (Node *) &escontext, &tsdatum))
	{
		GUC_check_errdetail("Invalid timestamp: \"%s\".", *newval);
		return false;
	}
	target_ts = DatumGetTimestampTz(tsdatum);

	/*
	 * Block activation if the current transaction has already written
	 * data.  A write assigns an XID lazily; a read-only transaction has
	 * none.  This prevents the confusing mid-transaction switch where an
	 * INSERT commits but is invisible in TT mode.
	 */
	if (!strata_tt_active &&
		TransactionIdIsValid(GetCurrentTransactionIdIfAny()))
	{
		GUC_check_errdetail("The current transaction has already performed writes.");
		GUC_check_errhint("Use a separate read-only transaction: BEGIN; SET LOCAL strata.travel_time = '...'; SELECT ...; COMMIT;");
		return false;
	}

	/*
	 * No wait for the ingest worker; TT uses whatever is already
	 * ingested.  If the requested timestamp hasn't been ingested yet, the
	 * lookup fails and the user gets a clear error.  To force ingestion,
	 * call strata_wal_catch_up() first.
	 */
	if (!StrataTsLsnLookup(target_ts, &lsn, &next_xid))
	{
		GUC_check_errdetail("No committed transaction found at or before timestamp \"%s\".",
							*newval);
		return false;
	}

	/*
	 * The synthetic snapshot's xmin comes from the most recent checkpoint
	 * at or before the target LSN.  Resolve it here as well: the assign
	 * hook cannot report a failure.
	 */
	if (!StrataReadCheckpointAtLsn(lsn, &cp))
	{
		GUC_check_errdetail("No checkpoint found at or before LSN %X/%X for timestamp \"%s\".",
							LSN_FORMAT_ARGS(lsn), *newval);
		return false;
	}

	myextra = (StrataTravelTimeExtra *)
		guc_malloc(LOG, sizeof(StrataTravelTimeExtra));
	if (myextra == NULL)
		return false;
	myextra->lsn = lsn;
	myextra->next_xid = next_xid;
	myextra->oldest_xid = cp.oldestXid;
	*extra = myextra;

	return true;
}


/* ----------------------------------------------------------------
 *	GUC assign hook: strata.travel_time
 *
 *	Activates or deactivates Time Travel mode by applying the state
 *	resolved by the check hook.  Must never throw.
 * ----------------------------------------------------------------
 */
void
strata_travel_time_assign(const char *newval, void *extra)
{
	XLogRecPtr		lsn;
	TransactionId	next_xid;
	TransactionId	oldest_xid;

	if (newval == NULL || newval[0] == '\0')
	{
		/* Reset: leave Time Travel mode */
		if (strata_tt_active)
		{
			StrataTimeTravelFlushLocalBuffers();
			StrataTimeTravelReset();

			/* Restore saved session state */
			DefaultXactReadOnly = strata_tt_saved_default_read_only;
			XactReadOnly = strata_tt_saved_xact_read_only;
			max_parallel_workers_per_gather = strata_tt_saved_max_parallel_workers_per_gather;

			/* Rebuild caches from current pages */
			InvalidateSystemCaches();
			ResetTransactionLogCache();

			ereport(NOTICE,
					(errmsg("time travel deactivated \u2014 returned to current database state")));
		}
		return;
	}

	/*
	 * All validation, parsing, and LSN resolution happened in the check
	 * hook; apply its precomputed result.  This hook must never throw: it
	 * re-runs during transaction abort when AtEOXact_GUC restores a
	 * SET LOCAL value.
	 */
	if (extra == NULL)
	{
		/* cannot happen: the check hook always builds extra */
		elog(WARNING, "strata.travel_time assigned without resolved state; ignoring");
		return;
	}
	lsn = ((StrataTravelTimeExtra *) extra)->lsn;
	next_xid = ((StrataTravelTimeExtra *) extra)->next_xid;
	oldest_xid = ((StrataTravelTimeExtra *) extra)->oldest_xid;

	/* Save current session state before overriding */
	if (!strata_tt_active)
	{
		strata_tt_saved_default_read_only = DefaultXactReadOnly;
		strata_tt_saved_xact_read_only = XactReadOnly;
		strata_tt_saved_max_parallel_workers_per_gather = max_parallel_workers_per_gather;
	}
	else
	{
		/*
		 * Switching between TT timestamps: flush local buffers that
		 * contain pages reconstructed at the old target LSN.  Without
		 * this, a cache hit would return the old timestamp's page
		 * instead of reconstructing at the new LSN.
		 */
		StrataTimeTravelFlushLocalBuffers();
	}

	/* Enter Time Travel mode */
	StrataTimeTravelSet(lsn);
	strata_tt_next_xid = next_xid;

	/* Block all writes: set both current and default for future txns */
	DefaultXactReadOnly = true;
	XactReadOnly = true;

	/*
	 * Disable parallel query: TT routes reads through local buffers,
	 * which parallel workers in separate processes cannot access.
	 */
	max_parallel_workers_per_gather = 0;

	/* Build synthetic MVCC snapshot */
	StrataSetupTimeTravelSnapshot(lsn, next_xid, oldest_xid);

	/*
	 * Invalidate relcache and catcache so they rebuild from historical
	 * pages.  Without this, cached catalog state from before TT activation
	 * would be used (e.g., a dropped table wouldn't appear).
	 *
	 * Also reset the TransactionLogFetch single-entry cache; it may hold
	 * a current-timeline result (or a result from a different TT timestamp)
	 * that would produce a stale cache hit.
	 */
	InvalidateSystemCaches();
	ResetTransactionLogCache();

	ereport(NOTICE,
			(errmsg("time travel activated for this session"),
			 errdetail("All queries now return the database state as of %s "
					   "(LSN %X/%X). Other connections are not affected.",
					   newval,
					   LSN_FORMAT_ARGS(lsn))));
}


/* ----------------------------------------------------------------
 *	Synthetic MVCC snapshot construction
 *
 *	At a commit boundary (which is what the ts-lsn index resolves to),
 *	every XID is either committed, aborted, or never assigned.
 *	The CLOG at the target LSN has the definitive answer for each XID.
 *
 *	Snapshot:
 *	  xmin = checkpoint.oldestXid (safe lower bound; the check hook
 *	         resolved it, so nothing here can fail)
 *	  xmax = accumulated nextXid from ts-lsn index
 *	  xcnt = 0 (no in-progress XIDs at a commit boundary)
 *
 *	HeapTupleSatisfiesMVCC calls XidInMVCCSnapshot which, for XIDs
 *	between xmin and xmax not in xip[], treats them as "completed"
 *	and falls through to TransactionIdDidCommit() -> CLOG lookup
 *	from strata layers at the target LSN.
 * ----------------------------------------------------------------
 */

static void
StrataSetupTimeTravelSnapshot(XLogRecPtr target_lsn,
							  TransactionId next_xid,
							  TransactionId oldest_xid)
{
	/* Build the synthetic snapshot */
	memset(&strata_tt_snapshot_data, 0, sizeof(SnapshotData));
	strata_tt_snapshot_data.snapshot_type = SNAPSHOT_MVCC;
	strata_tt_snapshot_data.xmin = oldest_xid;
	strata_tt_snapshot_data.xmax = next_xid;
	strata_tt_snapshot_data.xip = NULL;
	strata_tt_snapshot_data.xcnt = 0;
	strata_tt_snapshot_data.subxip = NULL;
	strata_tt_snapshot_data.subxcnt = 0;
	strata_tt_snapshot_data.suboverflowed = false;
	strata_tt_snapshot_data.takenDuringRecovery = false;
	strata_tt_snapshot_data.copied = false;
	strata_tt_snapshot_data.curcid = FirstCommandId;
	strata_tt_snapshot_data.active_count = 0;
	strata_tt_snapshot_data.regd_count = 0;
	strata_tt_snapshot_data.snapXactCompletionCount = 0;

	strata_tt_snapshot_valid = true;

	elog(LOG, "strata: Time Travel snapshot constructed: "
		 "xmin=%u xmax=%u at LSN %X/%X",
		 oldest_xid, next_xid,
		 LSN_FORMAT_ARGS(target_lsn));
}

Snapshot
StrataTimeTravelSnapshot(void)
{
	if (!strata_tt_snapshot_valid)
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("strata: Time Travel snapshot not initialized")));

	return &strata_tt_snapshot_data;
}


/* ----------------------------------------------------------------
 *	Local buffer cleanup
 *
 *	When Time Travel mode is deactivated, we must invalidate any
 *	local buffers that contain historical page versions.  Otherwise
 *	a subsequent non-TT read might find a stale historical page in
 *	the local buffer hash.
 * ----------------------------------------------------------------
 */

void
StrataTimeTravelFlushLocalBuffers(void)
{
	/*
	 * Drop all local buffer entries.  This is a simple but effective
	 * approach: iterate all local buffer descriptors and invalidate
	 * any that are in use.
	 *
	 * AtEOXact_LocalBuffers already does this; for mid-session RESET
	 * we need to do it explicitly.
	 */
	for (int i = 0; i < NLocBuffer; i++)
	{
		BufferDesc *bufHdr = GetLocalBufferDescriptor(i);
		uint32		buf_state = pg_atomic_read_u32(&bufHdr->state);

		if (buf_state & BM_TAG_VALID)
			InvalidateLocalBuffer(bufHdr, false);
	}
}
