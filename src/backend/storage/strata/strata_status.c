/*-------------------------------------------------------------------------
 *
 * strata_status.c
 *	  Built-in SQL function for strata runtime observability.
 *
 *	  pg_strata_status() returns a single row of operational metrics
 *	  read from StrataGlobal shared memory: LSN positions, pool usage,
 *	  layer counts, worker PIDs, and compaction state.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_status.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/xlog.h"
#include "funcapi.h"
#include "utils/builtins.h"
#include "utils/pg_lsn.h"
#include "storage/strata/strata_global.h"

#define PG_STRATA_STATUS_COLS	16

Datum		pg_strata_status(PG_FUNCTION_ARGS);

/*
 * pg_strata_status
 *		Return one row of strata runtime status.
 *
 * When strata is disabled or not initialized, returns enabled=false
 * with all other columns NULL.
 */
Datum
pg_strata_status(PG_FUNCTION_ARGS)
{
	TupleDesc	tupdesc;
	Datum		values[PG_STRATA_STATUS_COLS];
	bool		nulls[PG_STRATA_STATUS_COLS];
	HeapTuple	htup;

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");

	memset(nulls, true, sizeof(nulls));

	/* Column 0: enabled (never NULL) */
	values[0] = BoolGetDatum(strata_enabled && StrataGlobal != NULL);
	nulls[0] = false;

	if (strata_enabled && StrataGlobal != NULL)
	{
		int		active_idx;
		int		num_frozen = 0;
		int		i;

		/* Columns 1-2: LSN positions */
		values[1] = LSNGetDatum(StrataGlobal->ingested_lsn);
		nulls[1] = false;

		values[2] = LSNGetDatum(StrataGlobal->persisted_lsn);
		nulls[2] = false;

		/* Columns 3-4: active pool usage */
		active_idx = StrataGlobal->active_pool_idx;
		if (active_idx >= 0 && active_idx < StrataGlobal->num_pools &&
			StrataGlobal->slots[active_idx].state == STRATA_POOL_ACTIVE)
		{
			values[3] = Int64GetDatum((int64) StrataGlobal->slots[active_idx].pool.used);
			nulls[3] = false;

			values[4] = Int64GetDatum((int64) StrataGlobal->slots[active_idx].pool.size);
			nulls[4] = false;
		}

		/* Column 5: count pools in FROZEN state */
		for (i = 0; i < StrataGlobal->num_pools; i++)
		{
			if (StrataGlobal->slots[i].state == STRATA_POOL_FROZEN)
				num_frozen++;
		}
		values[5] = Int32GetDatum(num_frozen);
		nulls[5] = false;

		/* Column 6: flush queue depth */
		values[6] = Int32GetDatum(StrataGlobal->flush_queue_count);
		nulls[6] = false;

		/* Columns 7-8: on-disk layer counts */
		values[7] = Int32GetDatum(StrataGlobal->file_map.num_l0);
		nulls[7] = false;

		values[8] = Int32GetDatum(StrataGlobal->file_map.num_l1);
		nulls[8] = false;

		/* Columns 9-11: worker PIDs (0 if not running) */
		values[9] = Int32GetDatum((int32) StrataGlobal->ingest_worker_pid);
		nulls[9] = false;

		values[10] = Int32GetDatum((int32) StrataGlobal->flush_worker_pid);
		nulls[10] = false;

		values[11] = Int32GetDatum((int32) StrataGlobal->compact_worker_pid);
		nulls[11] = false;

		/* Column 12: compaction in progress */
		values[12] = BoolGetDatum(StrataGlobal->compaction_in_progress);
		nulls[12] = false;

		/* Column 13: pending file deletions */
		values[13] = Int32GetDatum(StrataGlobal->num_pending_deletions);
		nulls[13] = false;

		/* Column 14: image layer count */
		values[14] = Int32GetDatum(StrataGlobal->file_map.num_images);
		nulls[14] = false;

		/* Column 15: WAL held back from recycling, in MB */
		{
			XLogRecPtr	flushed = GetFlushRecPtr(NULL);
			XLogRecPtr	retention = StrataGetRetentionLsn();
			uint64		pinned = 0;

			if (!XLogRecPtrIsInvalid(retention) && flushed > retention)
				pinned = flushed - retention;

			values[15] = Int64GetDatum((int64) (pinned >> 20));
			nulls[15] = false;
		}
	}

	htup = heap_form_tuple(tupdesc, values, nulls);

	PG_RETURN_DATUM(HeapTupleGetDatum(htup));
}
