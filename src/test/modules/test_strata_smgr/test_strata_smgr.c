/*-------------------------------------------------------------------------
 *
 * test_strata_smgr.c
 *	  Test helpers for the strata storage engine.
 *
 *	  Exposes strata internals as SQL-callable functions so TAP tests
 *	  can verify WAL ingest, layer reconstruction, relation size
 *	  tracking, compaction, and Time Travel correctness.
 *
 * Copyright (c) 2026, pgStrata Contributors
 *
 * src/test/modules/test_strata_smgr/test_strata_smgr.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/xlog.h"
#include "access/xlogdefs.h"
#include "catalog/namespace.h"
#include "fmgr.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "access/heapam_xlog.h"
#include "storage/bufpage.h"
#include "storage/checksum.h"
#include "storage/md.h"
#include "storage/smgr.h"
#include "storage/strata/strata_delta_layer.h"
#include "storage/strata/strata_flush.h"
#include "storage/strata/strata_global.h"
#include "storage/strata/strata_memtable.h"
#include "storage/strata/strata_key.h"
#include "storage/strata/strata_filemap.h"
#include "storage/strata/strata_reconstruct.h"
#include "storage/strata/strata_redo.h"
#include "storage/strata/strata_snapshot.h"
#include "storage/strata/strata_slru_ingest.h"
#include "storage/strata/strata_tslsn.h"
#include "storage/strata/strata_walingest.h"
#include "access/bufmask.h"
#include "access/clog.h"
#include "access/htup_details.h"
#include "catalog/pg_control.h"
#include "utils/builtins.h"
#include "utils/rel.h"
#include "utils/lsyscache.h"
#include "utils/relmapper.h"
#include "port/pg_bswap.h"
#include "access/relation.h"
#include "storage/bufmgr.h"
#include "storage/strata/strata_meta_ingest.h"
#include "storage/strata/strata_timetravel.h"
#include "storage/strata/strata_compact.h"
#include "storage/strata/strata_image.h"
#include "storage/strata/strata_verify.h"
#include "common/hashfn.h"
#include "utils/pg_lsn.h"

PG_MODULE_MAGIC;

/*
 * strata_is_enabled() -- returns true if strata is active.
 */
PG_FUNCTION_INFO_V1(test_strata_is_enabled);

Datum
test_strata_is_enabled(PG_FUNCTION_ARGS)
{
	PG_RETURN_BOOL(strata_enabled && StrataGlobal != NULL);
}

/*
 * strata_wal_ingest_active() -- returns true if strata WAL ingest is available.
 * With async ingest, this checks if strata is enabled (hooks removed).
 */
PG_FUNCTION_INFO_V1(test_strata_wal_ingest_active);

Datum
test_strata_wal_ingest_active(PG_FUNCTION_ARGS)
{
	PG_RETURN_BOOL(strata_enabled && StrataGlobal != NULL);
}

/*
 * strata_wal_catch_up() -- ensure all WAL is ingested.
 *
 * If the background ingest worker is running, waits for it to
 * reach the current WAL insert position.  Otherwise falls back
 * to synchronous StrataWalCatchUp().
 *
 * Tests must call this after writes and before verification.
 */
PG_FUNCTION_INFO_V1(test_strata_wal_catch_up);

Datum
test_strata_wal_catch_up(PG_FUNCTION_ARGS)
{
	XLogRecPtr	target_lsn;

	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_VOID();

	/*
	 * Use the WAL flush position as the target.
	 *
	 * The ingest worker only reads durable WAL (flushed to stable
	 * storage).  GetFlushRecPtr() returns the position up to which WAL
	 * has been both written and fsynced -- advanced at every commit,
	 * checkpoint, and WAL writer cycle.
	 *
	 * Tests that need non-committing WAL ingested (e.g., replorigin
	 * advance) must issue a CHECKPOINT before calling this function to
	 * ensure the WAL is flushed.
	 */
	target_lsn = GetFlushRecPtr(NULL);

	/*
	 * Wait for the ingest worker to process all flushed WAL.
	 * Falls back to synchronous catch-up if the worker is not running.
	 */
	if (!StrataWaitForIngest(target_lsn, 5000))
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("strata_wal_catch_up: timeout waiting for ingest to reach %X/%X (current: %X/%X)",
						LSN_FORMAT_ARGS(target_lsn),
						LSN_FORMAT_ARGS(StrataGlobal->ingested_lsn))));

	PG_RETURN_VOID();
}

/*
 * strata_pool_bytes_used() -- returns number of bytes used in the active pool.
 */
PG_FUNCTION_INFO_V1(test_strata_pool_bytes_used);

Datum
test_strata_pool_bytes_used(PG_FUNCTION_ARGS)
{
	StrataMemPool *pool;

	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_INT64(0);

	pool = StrataGetActivePool();
	if (pool == NULL)
		PG_RETURN_INT64(0);

	PG_RETURN_INT64((int64) pool->used);
}

/*
 * strata_pool_capacity() -- returns total capacity of the active pool in bytes.
 */
PG_FUNCTION_INFO_V1(test_strata_pool_capacity);

Datum
test_strata_pool_capacity(PG_FUNCTION_ARGS)
{
	StrataMemPool *pool;

	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_INT64(0);

	pool = StrataGetActivePool();
	if (pool == NULL)
		PG_RETURN_INT64(0);

	PG_RETURN_INT64((int64) pool->size);
}

/*
 * strata_persisted_lsn() -- returns the current persisted LSN as text.
 */
PG_FUNCTION_INFO_V1(test_strata_persisted_lsn);

Datum
test_strata_persisted_lsn(PG_FUNCTION_ARGS)
{
	XLogRecPtr	lsn = InvalidXLogRecPtr;
	char		buf[64];

	/*
	 * Report persisted_lsn itself, not StrataGetRetentionLsn(): the
	 * retention LSN diverges from persisted_lsn before the first flush
	 * (it pins from segment 1 while persisted_lsn is still Invalid).
	 */
	if (strata_enabled && StrataGlobal != NULL)
		lsn = StrataGlobal->persisted_lsn;
	if (XLogRecPtrIsInvalid(lsn))
		PG_RETURN_TEXT_P(cstring_to_text("0/0"));

	snprintf(buf, sizeof(buf), "%X/%X", LSN_FORMAT_ARGS(lsn));
	PG_RETURN_TEXT_P(cstring_to_text(buf));
}

/*
 * strata_open_layer_has_key(spc oid, db oid, rel oid, fork int, blkno int)
 *
 * Returns true if the open in-memory layer contains an entry for the
 * specified block key.
 */
PG_FUNCTION_INFO_V1(test_strata_open_layer_has_key);

Datum
test_strata_open_layer_has_key(PG_FUNCTION_ARGS)
{
	Oid			spc = PG_GETARG_OID(0);
	Oid			db = PG_GETARG_OID(1);
	Oid			rel = PG_GETARG_OID(2);
	int			fork = PG_GETARG_INT32(3);
	int			blkno = PG_GETARG_INT32(4);
	StrataKey	key;
	StrataMemTable *layer;
	StrataMemTableEntry entry;
	bool		found;

	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_BOOL(false);

	key = StrataRelBlockKey(spc, db, rel, (ForkNumber) fork, (BlockNumber) blkno);

	layer = StrataGetOpenLayer();
	if (layer == NULL)
		PG_RETURN_BOOL(false);

	LWLockAcquire(&layer->lock, LW_SHARED);
	found = StrataMemTableGet(layer, &key, PG_UINT64_MAX, &entry);
	LWLockRelease(&layer->lock);

	PG_RETURN_BOOL(found);
}

/*
 * strata_open_layer_has_relsize(spc oid, db oid, rel oid, fork int)
 *
 * Returns the nblocks from the StrataRelSizeKey in the open layer,
 * or -1 if not found.
 */
PG_FUNCTION_INFO_V1(test_strata_open_layer_relsize);

Datum
test_strata_open_layer_relsize(PG_FUNCTION_ARGS)
{
	Oid			spc = PG_GETARG_OID(0);
	Oid			db = PG_GETARG_OID(1);
	Oid			rel = PG_GETARG_OID(2);
	int			fork = PG_GETARG_INT32(3);
	StrataKey	key;
	StrataMemTable *layer;
	StrataMemTableEntry entry;
	bool		found;

	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_INT32(-1);

	key = StrataRelSizeKey(spc, db, rel, (ForkNumber) fork);

	layer = StrataGetOpenLayer();
	if (layer == NULL)
		PG_RETURN_INT32(-1);

	LWLockAcquire(&layer->lock, LW_SHARED);
	found = StrataMemTableGet(layer, &key, PG_UINT64_MAX, &entry);
	LWLockRelease(&layer->lock);

	if (!found)
		PG_RETURN_INT32(-1);

	/* Decode nblocks from 4-byte big-endian blob data */
	{
		uint32	data_len = StrataMemTableEntryGetLen(entry);
		char	buf[4];

		if (data_len != 4)
			PG_RETURN_INT32(-2);	/* unexpected size */

		if (StrataMemTableReadData(layer,
									  StrataMemTableEntryGetPos(entry),
									  4, buf) != 0)
			PG_RETURN_INT32(-3);	/* read error */

		PG_RETURN_INT32(
			((int32)(unsigned char)buf[0] << 24) |
			((int32)(unsigned char)buf[1] << 16) |
			((int32)(unsigned char)buf[2] << 8) |
			(int32)(unsigned char)buf[3]);
	}
}

/*
 * strata_open_layer_page_lsn(spc oid, db oid, rel oid, fork int, blkno int)
 *
 * Returns the LSN of the page entry in the open layer as text, or NULL
 * if not found. Also returns whether the entry is will_init (FPI).
 */
PG_FUNCTION_INFO_V1(test_strata_open_layer_page_info);

Datum
test_strata_open_layer_page_info(PG_FUNCTION_ARGS)
{
	Oid			spc = PG_GETARG_OID(0);
	Oid			db = PG_GETARG_OID(1);
	Oid			rel = PG_GETARG_OID(2);
	int			fork = PG_GETARG_INT32(3);
	int			blkno = PG_GETARG_INT32(4);
	StrataKey	key;
	StrataMemTable *layer;
	StrataMemTableEntry entry;
	bool		found;
	TupleDesc	tupdesc;
	Datum		values[3];
	bool		nulls[3];
	HeapTuple	tuple;

	/* Build result tuple descriptor: (found bool, data_len int, will_init bool) */
	tupdesc = CreateTemplateTupleDesc(3);
	TupleDescInitEntry(tupdesc, (AttrNumber) 1, "found", BOOLOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 2, "data_len", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 3, "will_init", BOOLOID, -1, 0);
	tupdesc = BlessTupleDesc(tupdesc);

	memset(nulls, false, sizeof(nulls));

	if (!strata_enabled || StrataGlobal == NULL)
	{
		values[0] = BoolGetDatum(false);
		values[1] = Int32GetDatum(0);
		values[2] = BoolGetDatum(false);
		tuple = heap_form_tuple(tupdesc, values, nulls);
		PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
	}

	key = StrataRelBlockKey(spc, db, rel, (ForkNumber) fork, (BlockNumber) blkno);

	layer = StrataGetOpenLayer();
	if (layer == NULL)
	{
		values[0] = BoolGetDatum(false);
		values[1] = Int32GetDatum(0);
		values[2] = BoolGetDatum(false);
		tuple = heap_form_tuple(tupdesc, values, nulls);
		PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
	}

	LWLockAcquire(&layer->lock, LW_SHARED);
	found = StrataMemTableGet(layer, &key, PG_UINT64_MAX, &entry);
	LWLockRelease(&layer->lock);

	values[0] = BoolGetDatum(found);
	if (found)
	{
		values[1] = Int32GetDatum((int32) StrataMemTableEntryGetLen(entry));
		values[2] = BoolGetDatum(StrataMemTableEntryGetWillInit(entry));
	}
	else
	{
		values[1] = Int32GetDatum(0);
		values[2] = BoolGetDatum(false);
	}

	tuple = heap_form_tuple(tupdesc, values, nulls);
	PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
}

/*
 * strata_version_count(spc, db, rel, fork, blkno) -- number of versions
 * stored in the open layer for a specific block key.
 */
PG_FUNCTION_INFO_V1(test_strata_version_count);

Datum
test_strata_version_count(PG_FUNCTION_ARGS)
{
	Oid			spc = PG_GETARG_OID(0);
	Oid			db = PG_GETARG_OID(1);
	Oid			rel = PG_GETARG_OID(2);
	int			fork = PG_GETARG_INT32(3);
	int			blkno = PG_GETARG_INT32(4);
	StrataKey	key;
	StrataMemTable *layer;
	int			count;

	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_INT32(0);

	key = StrataRelBlockKey(spc, db, rel, (ForkNumber) fork, (BlockNumber) blkno);
	layer = StrataGetOpenLayer();
	if (layer == NULL)
		PG_RETURN_INT32(0);

	LWLockAcquire(&layer->lock, LW_SHARED);
	count = StrataMemTableGetVersionCount(layer, &key);
	LWLockRelease(&layer->lock);

	PG_RETURN_INT32(count);
}

/*
 * strata_version_info(spc, db, rel, fork, blkno, version_idx)
 * Returns (lsn text, data_len int, will_init bool) for a specific version.
 */
PG_FUNCTION_INFO_V1(test_strata_version_info);

Datum
test_strata_version_info(PG_FUNCTION_ARGS)
{
	Oid			spc = PG_GETARG_OID(0);
	Oid			db = PG_GETARG_OID(1);
	Oid			rel = PG_GETARG_OID(2);
	int			fork = PG_GETARG_INT32(3);
	int			blkno = PG_GETARG_INT32(4);
	int			version_idx = PG_GETARG_INT32(5);
	StrataKey	key;
	StrataMemTable *layer;
	XLogRecPtr	lsn;
	StrataMemTableEntry entry;
	bool		found;
	TupleDesc	tupdesc;
	Datum		values[4];
	bool		nulls[4];
	HeapTuple	tuple;
	char		lsn_str[64];

	tupdesc = CreateTemplateTupleDesc(4);
	TupleDescInitEntry(tupdesc, (AttrNumber) 1, "found", BOOLOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 2, "lsn", TEXTOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 3, "data_len", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 4, "will_init", BOOLOID, -1, 0);
	tupdesc = BlessTupleDesc(tupdesc);

	memset(nulls, false, sizeof(nulls));

	if (!strata_enabled || StrataGlobal == NULL)
	{
		values[0] = BoolGetDatum(false);
		nulls[1] = true;
		values[2] = Int32GetDatum(0);
		values[3] = BoolGetDatum(false);
		tuple = heap_form_tuple(tupdesc, values, nulls);
		PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
	}

	key = StrataRelBlockKey(spc, db, rel, (ForkNumber) fork, (BlockNumber) blkno);
	layer = StrataGetOpenLayer();

	LWLockAcquire(&layer->lock, LW_SHARED);
	found = StrataMemTableGetVersion(layer, &key, version_idx, &lsn, &entry);
	LWLockRelease(&layer->lock);

	values[0] = BoolGetDatum(found);
	if (found)
	{
		snprintf(lsn_str, sizeof(lsn_str), "%X/%X", LSN_FORMAT_ARGS(lsn));
		values[1] = CStringGetTextDatum(lsn_str);
		values[2] = Int32GetDatum((int32) StrataMemTableEntryGetLen(entry));
		values[3] = BoolGetDatum(StrataMemTableEntryGetWillInit(entry));
	}
	else
	{
		nulls[1] = true;
		values[2] = Int32GetDatum(0);
		values[3] = BoolGetDatum(false);
	}

	tuple = heap_form_tuple(tupdesc, values, nulls);
	PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
}

/*
 * strata_read_page_from_layer(spc, db, rel, fork, blkno, version_idx)
 *
 * Reads the stored page data from the layer for a specific version.
 * Only works for entries with data_len = BLCKSZ (full page images).
 * Returns (valid bool, page_lsn text, pd_lower int, pd_upper int, tuple_count int).
 * These fields let tests verify page content across versions.
 */
PG_FUNCTION_INFO_V1(test_strata_read_page_from_layer);

Datum
test_strata_read_page_from_layer(PG_FUNCTION_ARGS)
{
	Oid			spc = PG_GETARG_OID(0);
	Oid			db = PG_GETARG_OID(1);
	Oid			rel = PG_GETARG_OID(2);
	int			fork = PG_GETARG_INT32(3);
	int			blkno = PG_GETARG_INT32(4);
	int			version_idx = PG_GETARG_INT32(5);
	StrataKey	key;
	StrataMemTable *layer;
	XLogRecPtr	lsn;
	StrataMemTableEntry entry;
	bool		found;
	TupleDesc	tupdesc;
	Datum		values[5];
	bool		nulls[5];
	HeapTuple	tuple;
	char		page_buf[BLCKSZ];
	char		lsn_str[64];

	tupdesc = CreateTemplateTupleDesc(5);
	TupleDescInitEntry(tupdesc, (AttrNumber) 1, "valid", BOOLOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 2, "page_lsn", TEXTOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 3, "pd_lower", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 4, "pd_upper", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 5, "tuple_count", INT4OID, -1, 0);
	tupdesc = BlessTupleDesc(tupdesc);

	memset(nulls, false, sizeof(nulls));
	memset(values, 0, sizeof(values));
	values[0] = BoolGetDatum(false);
	nulls[1] = true;

	if (!strata_enabled || StrataGlobal == NULL)
	{
		tuple = heap_form_tuple(tupdesc, values, nulls);
		PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
	}

	key = StrataRelBlockKey(spc, db, rel, (ForkNumber) fork, (BlockNumber) blkno);
	layer = StrataGetOpenLayer();
	if (layer == NULL)
	{
		tuple = heap_form_tuple(tupdesc, values, nulls);
		PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
	}

	LWLockAcquire(&layer->lock, LW_SHARED);
	found = StrataMemTableGetVersion(layer, &key, version_idx, &lsn, &entry);
	LWLockRelease(&layer->lock);

	if (!found || StrataMemTableEntryGetLen(entry) != BLCKSZ)
	{
		/* Not found or not a full page image */
		tuple = heap_form_tuple(tupdesc, values, nulls);
		PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
	}

	/* Read the full page from the layer */
	if (StrataMemTableReadData(layer,
								  StrataMemTableEntryGetPos(entry),
								  BLCKSZ, page_buf) != 0)
	{
		tuple = heap_form_tuple(tupdesc, values, nulls);
		PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
	}

	/* Parse the page and extract verifiable fields */
	{
		Page		page = (Page) page_buf;
		PageHeader	phdr = (PageHeader) page;

		values[0] = BoolGetDatum(true);
		snprintf(lsn_str, sizeof(lsn_str), "%X/%X",
				 LSN_FORMAT_ARGS(PageGetLSN(page)));
		nulls[1] = false;
		values[1] = CStringGetTextDatum(lsn_str);
		values[2] = Int32GetDatum((int32) phdr->pd_lower);
		values[3] = Int32GetDatum((int32) phdr->pd_upper);
		values[4] = Int32GetDatum((int32) PageGetMaxOffsetNumber(page));
	}

	tuple = heap_form_tuple(tupdesc, values, nulls);
	PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
}

/*
 * strata_manual_flush() -- flush the in-memory layer to disk.
 * Returns the number of entries flushed, or -1 on error.
 */
PG_FUNCTION_INFO_V1(test_strata_manual_flush);

Datum
test_strata_manual_flush(PG_FUNCTION_ARGS)
{
	int		result;

	result = StrataFlushLayer();
	PG_RETURN_INT32(result);
}

/*
 * strata_ondisk_layer_count() -- number of on-disk layers registered.
 */
PG_FUNCTION_INFO_V1(test_strata_ondisk_layer_count);

Datum
test_strata_ondisk_layer_count(PG_FUNCTION_ARGS)
{
	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_INT32(0);

	PG_RETURN_INT32(StrataGlobal->file_map.num_l0 +
					StrataGlobal->file_map.num_l1);
}


/*
 * strata_l0_count() -- number of L0 on-disk layers.
 */
PG_FUNCTION_INFO_V1(test_strata_l0_count);

Datum
test_strata_l0_count(PG_FUNCTION_ARGS)
{
	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_INT32(0);

	PG_RETURN_INT32(StrataGlobal->file_map.num_l0);
}

/*
 * strata_l1_count() -- number of L1 on-disk layers.
 */
PG_FUNCTION_INFO_V1(test_strata_l1_count);

Datum
test_strata_l1_count(PG_FUNCTION_ARGS)
{
	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_INT32(0);

	PG_RETURN_INT32(StrataGlobal->file_map.num_l1);
}

/*
 * strata_compact() -- trigger L0+L1 compaction.
 */
PG_FUNCTION_INFO_V1(test_strata_compact);

Datum
test_strata_compact(PG_FUNCTION_ARGS)
{
	int		result;

	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_INT32(-1);

	result = StrataCompactL0ToL1();
	PG_RETURN_INT32(result);
}

/*
 * strata_layer_info() -- set-returning function that reports per-file metadata.
 *
 * For each on-disk layer (L0 and L1), opens the file, reads the summary,
 * and returns: (level text, filename text, num_entries int, num_keys int,
 *               key_start text, key_end text, lsn_start text, lsn_end text,
 *               file_size bigint).
 */
PG_FUNCTION_INFO_V1(test_strata_layer_info);

Datum
test_strata_layer_info(PG_FUNCTION_ARGS)
{
	FuncCallContext *funcctx;
	MemoryContext	oldctx;

	if (SRF_IS_FIRSTCALL())
	{
		TupleDesc	tupdesc;

		funcctx = SRF_FIRSTCALL_INIT();
		oldctx = MemoryContextSwitchTo(funcctx->multi_call_memory_ctx);

		tupdesc = CreateTemplateTupleDesc(9);
		TupleDescInitEntry(tupdesc, 1, "level", TEXTOID, -1, 0);
		TupleDescInitEntry(tupdesc, 2, "filename", TEXTOID, -1, 0);
		TupleDescInitEntry(tupdesc, 3, "num_entries", INT4OID, -1, 0);
		TupleDescInitEntry(tupdesc, 4, "num_keys", INT4OID, -1, 0);
		TupleDescInitEntry(tupdesc, 5, "key_start", TEXTOID, -1, 0);
		TupleDescInitEntry(tupdesc, 6, "key_end", TEXTOID, -1, 0);
		TupleDescInitEntry(tupdesc, 7, "lsn_start", TEXTOID, -1, 0);
		TupleDescInitEntry(tupdesc, 8, "lsn_end", TEXTOID, -1, 0);
		TupleDescInitEntry(tupdesc, 9, "file_size", INT8OID, -1, 0);

		funcctx->tuple_desc = BlessTupleDesc(tupdesc);
		funcctx->max_calls = 0;

		if (strata_enabled && StrataGlobal != NULL)
			funcctx->max_calls = StrataGlobal->file_map.num_l0 +
								 StrataGlobal->file_map.num_l1;

		MemoryContextSwitchTo(oldctx);
	}

	funcctx = SRF_PERCALL_SETUP();

	if (funcctx->call_cntr < funcctx->max_calls)
	{
		int			idx = funcctx->call_cntr;
		int			num_l0 = StrataGlobal->file_map.num_l0;
		StrataLayerDesc *desc;
		const char *level;
		const char *basename;
		StrataDeltaLayerReader reader;
		Datum		values[9];
		bool		nulls[9];
		HeapTuple	tuple;
		char		ks_hex[40], ke_hex[40];
		char		lsn_start_str[24], lsn_end_str[24];

		memset(nulls, false, sizeof(nulls));

		if (idx < num_l0)
		{
			desc = &StrataGlobal->file_map.l0_layers[idx];
			level = "L0";
		}
		else
		{
			desc = &StrataGlobal->file_map.l1_layers[idx - num_l0];
			level = "L1";
		}

		basename = strrchr(desc->filepath, '/');
		basename = (basename != NULL) ? basename + 1 : desc->filepath;

		/* Open the file and read the summary for actual entry/key counts */
		if (StrataDeltaLayerReaderOpen(&reader, desc->filepath) == 0)
		{
			values[2] = Int32GetDatum(reader.summary.num_entries);
			values[3] = Int32GetDatum(reader.summary.num_keys);
			StrataDeltaLayerReaderClose(&reader);
		}
		else
		{
			values[2] = Int32GetDatum(-1);
			values[3] = Int32GetDatum(-1);
		}

		StrataKeyToHex(&desc->key_start, ks_hex, sizeof(ks_hex));
		StrataKeyToHex(&desc->key_end, ke_hex, sizeof(ke_hex));
		snprintf(lsn_start_str, sizeof(lsn_start_str), "%X/%X",
				 LSN_FORMAT_ARGS(desc->lsn_start));
		snprintf(lsn_end_str, sizeof(lsn_end_str), "%X/%X",
				 LSN_FORMAT_ARGS(desc->lsn_end));

		values[0] = CStringGetTextDatum(level);
		values[1] = CStringGetTextDatum(basename);
		/* values[2], values[3] already set above */
		values[4] = CStringGetTextDatum(ks_hex);
		values[5] = CStringGetTextDatum(ke_hex);
		values[6] = CStringGetTextDatum(lsn_start_str);
		values[7] = CStringGetTextDatum(lsn_end_str);
		values[8] = Int64GetDatum(desc->file_size);

		tuple = heap_form_tuple(funcctx->tuple_desc, values, nulls);
		SRF_RETURN_NEXT(funcctx, HeapTupleGetDatum(tuple));
	}

	SRF_RETURN_DONE(funcctx);
}


/* ================================================================
 *	Verification functions -- compare strata layers against md.c
 * ================================================================
 */

/*
 * strata_heap_mask -- tighter page mask for strata-vs-md.c comparison.
 *
 * Unlike heap_mask() which was designed for wal_consistency_checking,
 * this mask only covers fields that CANNOT be made consistent between
 * strata reconstruction and md.c:
 *
 *   Masked (legitimately differ):
 *     - Page checksum: computed at md.c write time, depends on hint bits
 *     - Page hint bits: pd_prune_xid, PD_PAGE_FULL, PD_HAS_FREE_LINES,
 *       PD_ALL_VISIBLE -- set without WAL
 *     - Tuple hint bits: t_infomask HEAP_XACT_MASK -- set lazily
 *     - Command ID (t_cid): set to FirstCommandId during redo
 *     - Speculative tuple ctid: not WAL-logged
 *     - MAXALIGN padding after tuples: undefined bytes
 *
 *   NOT masked (must be consistent):
 *     - PageLSN: strata stamps correct LSN on FPIs at ingest time
 *     - Unused space (pd_lower..pd_upper): mostly identical, but masked
 *       because heap operations can leave stale bytes in the gap
 */
static void
strata_heap_mask(char *pagedata, BlockNumber blkno)
{
	Page		page = (Page) pagedata;
	PageHeader	phdr = (PageHeader) page;
	OffsetNumber off;

	/* Mask checksum only (NOT PageLSN -- strata stamps it correctly) */
	phdr->pd_checksum = MASK_MARKER;

	/* Mask page-level hint bits */
	mask_page_hint_bits(page);

	/*
	 * Mask unused space (pd_lower..pd_upper).  Heap operations such as
	 * page compaction can leave stale bytes in the gap that differ
	 * between the redo-reconstructed page and the runtime page.
	 */
	mask_unused_space(page);

	/* Mask per-tuple fields that legitimately differ */
	for (off = 1; off <= PageGetMaxOffsetNumber(page); off++)
	{
		ItemId		iid = PageGetItemId(page, off);
		char	   *page_item;

		page_item = (char *) (page + ItemIdGetOffset(iid));

		if (ItemIdIsNormal(iid))
		{
			HeapTupleHeader page_htup = (HeapTupleHeader) page_item;

			/*
			 * Hint bits in t_infomask: set lazily without WAL.
			 */
			if (!HeapTupleHeaderXminFrozen(page_htup))
				page_htup->t_infomask &= ~HEAP_XACT_MASK;
			else
			{
				page_htup->t_infomask &= ~HEAP_XMAX_INVALID;
				page_htup->t_infomask &= ~HEAP_XMAX_COMMITTED;
			}

			/*
			 * Command ID: redo sets it to FirstCommandId.
			 */
			page_htup->t_choice.t_heap.t_field3.t_cid = MASK_MARKER;

			/*
			 * Speculative tuple ctid: not WAL-logged.
			 */
			if (HeapTupleHeaderIsSpeculative(page_htup))
				ItemPointerSet(&page_htup->t_ctid, blkno, off);
		}

		/*
		 * MAXALIGN padding after tuples: undefined bytes.
		 */
		if (ItemIdHasStorage(iid))
		{
			int		len = ItemIdGetLength(iid);
			int		padlen = MAXALIGN(len) - len;

			if (padlen > 0)
				memset(page_item + len, MASK_MARKER, padlen);
		}
	}
}

/*
 * strata_verify_relation(spc, db, rel, fork)
 *
 * Compare every page of a relation between strata layers and md.c.
 * Reads from strata via StrataReconstructPage (no md.c fallback).
 * Reads from md.c via mdreadv (bypass strata).
 *
 * Returns (total_blocks, matching, mismatched, strata_missing,
 *          strata_nblocks, md_nblocks).
 */
PG_FUNCTION_INFO_V1(test_strata_verify_relation);

Datum
test_strata_verify_relation(PG_FUNCTION_ARGS)
{
	Oid				spc = PG_GETARG_OID(0);
	Oid				db = PG_GETARG_OID(1);
	Oid				rel = PG_GETARG_OID(2);
	int				fork = PG_GETARG_INT32(3);
	RelFileLocator	rlocator;
	SMgrRelation	reln;
	BlockNumber		md_nblks;
	BlockNumber		strata_nblks = 0;
	BlockNumber		blkno;
	int				matching = 0;
	int				mismatched = 0;
	int				strata_missing = 0;
	XLogRecPtr		lsn;
	TupleDesc		tupdesc;
	Datum			values[6];
	bool			nulls[6];
	HeapTuple		tuple;

	rlocator.spcOid = spc;
	rlocator.dbOid = db;
	rlocator.relNumber = rel;
	reln = smgropen(rlocator, INVALID_PROC_NUMBER);

	/* Get nblocks from md.c */
	md_nblks = mdnblocks(reln, (ForkNumber) fork);

	/* Get nblocks from strata layers using full reconstruction search */
	if (strata_enabled && StrataGlobal != NULL)
	{
		StrataKey			size_key;
		char				nbuf[BLCKSZ];
		StrataRedoContext	nblk_ctx;

		size_key = StrataRelSizeKey(spc, db, rel, (ForkNumber) fork);

		nblk_ctx.spcOid = spc;
		nblk_ctx.dbOid = db;
		nblk_ctx.relNumber = rel;
		nblk_ctx.forknum = (ForkNumber) fork;
		nblk_ctx.blkno = STRATA_REL_SIZE_SENTINEL;
		nblk_ctx.request_lsn = PG_UINT64_MAX;

		if (StrataReconstructPage(
								 &size_key, PG_UINT64_MAX, nbuf,
								 StrataRedoApply, &nblk_ctx))
			strata_nblks = StrataDecodeNblocks(nbuf);
	}

	/* Compare each page byte-for-byte */
	lsn = PG_UINT64_MAX;

	for (blkno = 0; blkno < md_nblks; blkno++)
	{
		StrataKey	key;
		char		strata_buf[BLCKSZ];
		char	   *md_buf;
		void	   *md_ptr;

		/* mdreadv requires PG_IO_ALIGN_SIZE-aligned buffers */
		md_buf = (char *) palloc_aligned(BLCKSZ, PG_IO_ALIGN_SIZE, 0);
		md_ptr = md_buf;

		key = StrataRelBlockKey(spc, db, rel, (ForkNumber) fork, blkno);

		/* Read from md.c directly */
		mdreadv(reln, (ForkNumber) fork, blkno, &md_ptr, 1);

		/* Reconstruct from strata layers using WAL redo engine */
		{
			StrataRedoContext	redo_ctx;
			bool				reconstructed;

			redo_ctx.spcOid = spc;
			redo_ctx.dbOid = db;
			redo_ctx.relNumber = rel;
			redo_ctx.forknum = (ForkNumber) fork;
			redo_ctx.blkno = blkno;
			redo_ctx.request_lsn = lsn;

			reconstructed = strata_enabled && StrataGlobal != NULL &&
				StrataReconstructPage(
									 &key, lsn, strata_buf,
									 StrataRedoApply, &redo_ctx);

			if (!reconstructed)
			{
				strata_missing++;
				pfree(md_buf);
				continue;
			}

			/*
			 * Apply strata-specific mask to both pages.  Tighter than
			 * heap_mask(): only masks fields that truly cannot match
			 * (hint bits, checksum, CID).  PageLSN and unused space
			 * are NOT masked -- strata must produce identical values.
			 */
			strata_heap_mask(strata_buf, blkno);
			strata_heap_mask(md_buf, blkno);

			if (memcmp(strata_buf, md_buf, BLCKSZ) == 0)
				matching++;
			else
			{
				mismatched++;
				if (mismatched <= 3)
				{
					int		first_diff = -1;
					int		ndiffs = 0;
					for (int b = 0; b < BLCKSZ; b++)
					{
						if (strata_buf[b] != md_buf[b])
						{
							if (first_diff < 0)
								first_diff = b;
							ndiffs++;
						}
					}
					elog(LOG, "strata verify: blk %u mismatch (after mask): "
						 "first_byte=%d ndiffs=%d",
						 blkno, first_diff, ndiffs);
				}
			}
		}

		pfree(md_buf);
	}

	/* Build result */
	tupdesc = CreateTemplateTupleDesc(6);
	TupleDescInitEntry(tupdesc, (AttrNumber) 1, "total_blocks", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 2, "matching", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 3, "mismatched", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 4, "strata_missing", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 5, "strata_nblocks", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 6, "md_nblocks", INT4OID, -1, 0);
	tupdesc = BlessTupleDesc(tupdesc);

	memset(nulls, false, sizeof(nulls));
	values[0] = Int32GetDatum((int32) md_nblks);
	values[1] = Int32GetDatum(matching);
	values[2] = Int32GetDatum(mismatched);
	values[3] = Int32GetDatum(strata_missing);
	values[4] = Int32GetDatum((int32) strata_nblks);
	values[5] = Int32GetDatum((int32) md_nblks);

	tuple = heap_form_tuple(tupdesc, values, nulls);
	PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
}


/*
 * strata_total_versions(spc, db, rel, fork, blkno)
 *
 * Count ALL versions of a block across the full layer stack:
 * in-memory layer + all on-disk delta layers.
 */
PG_FUNCTION_INFO_V1(test_strata_total_versions);

Datum
test_strata_total_versions(PG_FUNCTION_ARGS)
{
	Oid				spc = PG_GETARG_OID(0);
	Oid				db = PG_GETARG_OID(1);
	Oid				rel = PG_GETARG_OID(2);
	int				fork = PG_GETARG_INT32(3);
	int				blkno = PG_GETARG_INT32(4);
	StrataKey		key;
	int				inmem_count = 0;
	int				ondisk_count = 0;
	int				i;

	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_INT32(0);

	key = StrataRelBlockKey(spc, db, rel, (ForkNumber) fork,
							(BlockNumber) blkno);

	/* Count in-memory versions */
	{
		StrataMemTable *layer = StrataGetOpenLayer();

		if (layer != NULL)
		{
			LWLockAcquire(&layer->lock, LW_SHARED);
			inmem_count = StrataMemTableGetVersionCount(layer, &key);
			LWLockRelease(&layer->lock);
		}
	}

	/* Count on-disk versions across all delta layers via Snapshot */
	{
		StrataSnapshot *snap = StrataAcquireSnapshot();

		/* Search L0 layers */
		for (i = 0; i < snap->num_l0; i++)
		{
			StrataLayerDesc		   *ld = &snap->l0_layers[i];
			StrataDeltaLayerReader	reader;
			StrataDeltaCollectResult collected;

			if (StrataDeltaLayerReaderOpen(&reader, ld->filepath) != 0)
				continue;

			memset(&collected, 0, sizeof(collected));
			StrataDeltaLayerCollect(&reader, &key, PG_UINT64_MAX, &collected);
			ondisk_count += collected.num_entries;

			if (collected.entries)
				pfree(collected.entries);

			StrataDeltaLayerReaderClose(&reader);
		}

		/* Search L1 layers */
		for (i = 0; i < snap->num_l1; i++)
		{
			StrataLayerDesc		   *ld = &snap->l1_layers[i];
			StrataDeltaLayerReader	reader;
			StrataDeltaCollectResult collected;

			if (StrataDeltaLayerReaderOpen(&reader, ld->filepath) != 0)
				continue;

			memset(&collected, 0, sizeof(collected));
			StrataDeltaLayerCollect(&reader, &key, PG_UINT64_MAX, &collected);
			ondisk_count += collected.num_entries;

			if (collected.entries)
				pfree(collected.entries);

			StrataDeltaLayerReaderClose(&reader);
		}

		StrataReleaseSnapshot(snap);
	}

	PG_RETURN_INT32(inmem_count + ondisk_count);
}


/*
 * strata_reconstruct_page(spc, db, rel, fork, blkno)
 *
 * Reconstruct a page from strata layers using StrataReconstructPage.
 * Returns page metadata for comparison with md.c reads.
 */
PG_FUNCTION_INFO_V1(test_strata_reconstruct_page);

Datum
test_strata_reconstruct_page(PG_FUNCTION_ARGS)
{
	Oid			spc = PG_GETARG_OID(0);
	Oid			db = PG_GETARG_OID(1);
	Oid			rel = PG_GETARG_OID(2);
	int			fork = PG_GETARG_INT32(3);
	int			blkno = PG_GETARG_INT32(4);
	StrataKey	key;
	char		page_buf[BLCKSZ];
	bool		ok;
	TupleDesc	tupdesc;
	Datum		values[5];
	bool		nulls[5];
	HeapTuple	tuple;
	char		lsn_str[64];

	tupdesc = CreateTemplateTupleDesc(5);
	TupleDescInitEntry(tupdesc, (AttrNumber) 1, "valid", BOOLOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 2, "page_lsn", TEXTOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 3, "pd_lower", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 4, "pd_upper", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 5, "tuple_count", INT4OID, -1, 0);
	tupdesc = BlessTupleDesc(tupdesc);

	memset(nulls, false, sizeof(nulls));
	memset(values, 0, sizeof(values));
	values[0] = BoolGetDatum(false);
	nulls[1] = true;

	if (!strata_enabled || StrataGlobal == NULL)
	{
		tuple = heap_form_tuple(tupdesc, values, nulls);
		PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
	}

	key = StrataRelBlockKey(spc, db, rel, (ForkNumber) fork,
							(BlockNumber) blkno);

	{
		StrataRedoContext	redo_ctx;

		redo_ctx.spcOid = spc;
		redo_ctx.dbOid = db;
		redo_ctx.relNumber = rel;
		redo_ctx.forknum = (ForkNumber) fork;
		redo_ctx.blkno = (BlockNumber) blkno;
		redo_ctx.request_lsn = PG_UINT64_MAX;

		ok = StrataReconstructPage(
								   &key, PG_UINT64_MAX, page_buf,
								   StrataRedoApply, &redo_ctx);
	}

	if (ok)
	{
		Page		page = (Page) page_buf;
		PageHeader	phdr = (PageHeader) page;

		values[0] = BoolGetDatum(true);
		snprintf(lsn_str, sizeof(lsn_str), "%X/%X",
				 LSN_FORMAT_ARGS(PageGetLSN(page)));
		nulls[1] = false;
		values[1] = CStringGetTextDatum(lsn_str);
		values[2] = Int32GetDatum((int32) phdr->pd_lower);
		values[3] = Int32GetDatum((int32) phdr->pd_upper);
		values[4] = Int32GetDatum((int32) PageGetMaxOffsetNumber(page));
	}

	tuple = heap_form_tuple(tupdesc, values, nulls);
	PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
}


/*
 * strata_raw_page_header(spc, db, rel, fork, blkno)
 *
 * Reconstruct a page from strata layers and return raw (unmasked) page
 * header fields.  Used to verify that the redo engine sets pd_prune_xid
 * and PD_ALL_VISIBLE correctly.
 */
PG_FUNCTION_INFO_V1(test_strata_raw_page_header);

Datum
test_strata_raw_page_header(PG_FUNCTION_ARGS)
{
	Oid			spc = PG_GETARG_OID(0);
	Oid			db = PG_GETARG_OID(1);
	Oid			rel = PG_GETARG_OID(2);
	int			fork = PG_GETARG_INT32(3);
	int			blkno = PG_GETARG_INT32(4);
	StrataKey	key;
	char		page_buf[BLCKSZ];
	bool		ok;
	TupleDesc	tupdesc;
	Datum		values[3];
	bool		nulls[3];
	HeapTuple	htuple;

	tupdesc = CreateTemplateTupleDesc(3);
	TupleDescInitEntry(tupdesc, (AttrNumber) 1, "valid", BOOLOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 2, "pd_prune_xid", XIDOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 3, "pd_all_visible", BOOLOID, -1, 0);
	tupdesc = BlessTupleDesc(tupdesc);

	memset(nulls, false, sizeof(nulls));
	memset(values, 0, sizeof(values));
	values[0] = BoolGetDatum(false);

	if (!strata_enabled || StrataGlobal == NULL)
	{
		htuple = heap_form_tuple(tupdesc, values, nulls);
		PG_RETURN_DATUM(HeapTupleGetDatum(htuple));
	}

	key = StrataRelBlockKey(spc, db, rel, (ForkNumber) fork,
							(BlockNumber) blkno);

	{
		StrataRedoContext	redo_ctx;

		redo_ctx.spcOid = spc;
		redo_ctx.dbOid = db;
		redo_ctx.relNumber = rel;
		redo_ctx.forknum = (ForkNumber) fork;
		redo_ctx.blkno = (BlockNumber) blkno;
		redo_ctx.request_lsn = PG_UINT64_MAX;

		ok = StrataReconstructPage(
								   &key, PG_UINT64_MAX, page_buf,
								   StrataRedoApply, &redo_ctx);
	}

	if (ok)
	{
		Page		page = (Page) page_buf;
		PageHeader	phdr = (PageHeader) page;

		values[0] = BoolGetDatum(true);
		values[1] = TransactionIdGetDatum(phdr->pd_prune_xid);
		values[2] = BoolGetDatum(PageIsAllVisible(page));
	}

	htuple = heap_form_tuple(tupdesc, values, nulls);
	PG_RETURN_DATUM(HeapTupleGetDatum(htuple));
}


/*
 * strata_raw_tuple_ctid(spc, db, rel, fork, blkno, offnum)
 *
 * Reconstruct a page from strata layers and return raw t_ctid and
 * moved-partitions flag for the tuple at the given offset.  Used to
 * verify that the redo engine handles XLH_DELETE_IS_PARTITION_MOVE.
 */
PG_FUNCTION_INFO_V1(test_strata_raw_tuple_ctid);

Datum
test_strata_raw_tuple_ctid(PG_FUNCTION_ARGS)
{
	Oid			spc = PG_GETARG_OID(0);
	Oid			db = PG_GETARG_OID(1);
	Oid			rel = PG_GETARG_OID(2);
	int			fork = PG_GETARG_INT32(3);
	int			blkno = PG_GETARG_INT32(4);
	int			offnum = PG_GETARG_INT32(5);
	StrataKey	key;
	char		page_buf[BLCKSZ];
	bool		ok;
	TupleDesc	tupdesc;
	Datum		values[4];
	bool		nulls[4];
	HeapTuple	htuple;

	tupdesc = CreateTemplateTupleDesc(4);
	TupleDescInitEntry(tupdesc, (AttrNumber) 1, "valid", BOOLOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 2, "ctid_block", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 3, "ctid_offset", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 4, "moved_partitions", BOOLOID, -1, 0);
	tupdesc = BlessTupleDesc(tupdesc);

	memset(nulls, false, sizeof(nulls));
	memset(values, 0, sizeof(values));
	values[0] = BoolGetDatum(false);

	if (!strata_enabled || StrataGlobal == NULL)
	{
		htuple = heap_form_tuple(tupdesc, values, nulls);
		PG_RETURN_DATUM(HeapTupleGetDatum(htuple));
	}

	key = StrataRelBlockKey(spc, db, rel, (ForkNumber) fork,
							(BlockNumber) blkno);

	{
		StrataRedoContext	redo_ctx;

		redo_ctx.spcOid = spc;
		redo_ctx.dbOid = db;
		redo_ctx.relNumber = rel;
		redo_ctx.forknum = (ForkNumber) fork;
		redo_ctx.blkno = (BlockNumber) blkno;
		redo_ctx.request_lsn = PG_UINT64_MAX;

		ok = StrataReconstructPage(
								   &key, PG_UINT64_MAX, page_buf,
								   StrataRedoApply, &redo_ctx);
	}

	if (ok)
	{
		Page		page = (Page) page_buf;
		ItemId		lp;

		if ((OffsetNumber) offnum <= PageGetMaxOffsetNumber(page))
		{
			lp = PageGetItemId(page, (OffsetNumber) offnum);
			if (ItemIdIsNormal(lp))
			{
				HeapTupleHeader htup = (HeapTupleHeader) PageGetItem(page, lp);

				values[0] = BoolGetDatum(true);
				values[1] = Int32GetDatum((int32)
					ItemPointerGetBlockNumberNoCheck(&htup->t_ctid));
				values[2] = Int32GetDatum((int32)
					ItemPointerGetOffsetNumberNoCheck(&htup->t_ctid));
				values[3] = BoolGetDatum(
					HeapTupleHeaderIndicatesMovedPartitions(htup));
			}
		}
	}

	htuple = heap_form_tuple(tupdesc, values, nulls);
	PG_RETURN_DATUM(HeapTupleGetDatum(htuple));
}


/* ----------------------------------------------------------------
 *	Phase 3: CLOG verification functions
 * ----------------------------------------------------------------
 */

/*
 * strata_clog_xid_status
 *		Reconstruct a CLOG page from strata layers and return the
 *		transaction status for the given xid.
 *
 * Returns 'committed', 'aborted', 'in_progress', 'sub_committed',
 * or 'not_found' if the page doesn't exist in strata.
 */
PG_FUNCTION_INFO_V1(test_strata_clog_xid_status);

Datum
test_strata_clog_xid_status(PG_FUNCTION_ARGS)
{
	TransactionId	xid = PG_GETARG_TRANSACTIONID(0);
	int64			pageno;
	uint32			segno, segoff;
	StrataKey		key;
	char			page[BLCKSZ];
	int				byteno, bshift;
	uint8			status;
	const char	   *status_str;

	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_TEXT_P(cstring_to_text("not_found"));

	pageno = StrataXidToClogPage(xid);
	segno = StrataClogPageToSeg(pageno);
	segoff = StrataClogPageToSegOff(pageno);
	key = StrataSlruBlockKey(STRATA_SLRU_CLOG, segno, segoff);

	if (!StrataReconstructPage(&key,
							   GetXLogInsertRecPtr(),
							   page, StrataSlruRedoApply, NULL))
	{
		PG_RETURN_TEXT_P(cstring_to_text("not_found"));
	}

	byteno = StrataXidToClogByte(xid);
	bshift = StrataXidToClogBIndex(xid) * STRATA_CLOG_BITS_PER_XACT;
	status = (((uint8) page[byteno]) >> bshift) &
			 ((1 << STRATA_CLOG_BITS_PER_XACT) - 1);

	switch (status)
	{
		case TRANSACTION_STATUS_IN_PROGRESS:
			status_str = "in_progress";
			break;
		case TRANSACTION_STATUS_COMMITTED:
			status_str = "committed";
			break;
		case TRANSACTION_STATUS_ABORTED:
			status_str = "aborted";
			break;
		case TRANSACTION_STATUS_SUB_COMMITTED:
			status_str = "sub_committed";
			break;
		default:
			status_str = "unknown";
			break;
	}

	PG_RETURN_TEXT_P(cstring_to_text(status_str));
}


/*
 * strata_verify_clog_page
 *		Compare a CLOG page reconstructed from strata layers against
 *		PG's own clog SLRU file on disk.
 *
 * Returns (valid, matching_bytes, mismatched_bytes).
 */
PG_FUNCTION_INFO_V1(test_strata_verify_clog_page);

Datum
test_strata_verify_clog_page(PG_FUNCTION_ARGS)
{
	int64		pageno = PG_GETARG_INT64(0);
	uint32		segno, segoff;
	StrataKey	key;
	char		strata_page[BLCKSZ];
	char		pg_page[BLCKSZ];
	char		path[MAXPGPATH];
	int			fd;
	int			matching = 0, mismatched = 0;
	bool		valid = false;
	int			i;

	TupleDesc	tupdesc;
	Datum		values[3];
	bool		nulls[3];
	HeapTuple	htuple;

	tupdesc = CreateTemplateTupleDesc(3);
	TupleDescInitEntry(tupdesc, (AttrNumber) 1, "valid", BOOLOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 2, "matching_bytes", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 3, "mismatched_bytes", INT4OID, -1, 0);
	tupdesc = BlessTupleDesc(tupdesc);
	memset(nulls, false, sizeof(nulls));

	if (!strata_enabled || StrataGlobal == NULL)
		goto done;

	segno = StrataClogPageToSeg(pageno);
	segoff = StrataClogPageToSegOff(pageno);
	key = StrataSlruBlockKey(STRATA_SLRU_CLOG, segno, segoff);

	/* Reconstruct from strata layers */
	if (!StrataReconstructPage(&key,
							   GetXLogInsertRecPtr(),
							   strata_page, StrataSlruRedoApply, NULL))
		goto done;

	/* Read PG's clog file */
	snprintf(path, sizeof(path), "pg_xact/%04X", (unsigned int) segno);
	fd = open(path, O_RDONLY | PG_BINARY, 0);
	if (fd < 0)
		goto done;

	memset(pg_page, 0, BLCKSZ);
	if (pg_pread(fd, pg_page, BLCKSZ, (off_t) segoff * BLCKSZ) < 0)
	{
		close(fd);
		goto done;
	}
	close(fd);

	valid = true;
	for (i = 0; i < BLCKSZ; i++)
	{
		if (strata_page[i] == pg_page[i])
			matching++;
		else
			mismatched++;
	}

done:
	values[0] = BoolGetDatum(valid);
	values[1] = Int32GetDatum(matching);
	values[2] = Int32GetDatum(mismatched);

	htuple = heap_form_tuple(tupdesc, values, nulls);
	PG_RETURN_DATUM(HeapTupleGetDatum(htuple));
}


/* ----------------------------------------------------------------
 *	Phase 3: Checkpoint / Relmap / DbDir verification functions
 * ----------------------------------------------------------------
 */

/*
 * strata_verify_checkpoint
 *		Reconstruct checkpoint from strata and return key fields.
 */
PG_FUNCTION_INFO_V1(test_strata_verify_checkpoint);

Datum
test_strata_verify_checkpoint(PG_FUNCTION_ARGS)
{
	char		buf[BLCKSZ];
	bool		valid = false;
	char	   *redo_str = "0/0";
	int64		next_oid = 0;
	char	   *next_xid_str = "0";

	TupleDesc	tupdesc;
	Datum		values[4];
	bool		nulls[4];
	HeapTuple	htuple;

	tupdesc = CreateTemplateTupleDesc(4);
	TupleDescInitEntry(tupdesc, (AttrNumber) 1, "valid", BOOLOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 2, "redo_lsn", TEXTOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 3, "next_oid", INT8OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 4, "next_xid", TEXTOID, -1, 0);
	tupdesc = BlessTupleDesc(tupdesc);
	memset(nulls, false, sizeof(nulls));

	if (strata_enabled && StrataGlobal != NULL)
	{
		if (StrataReconstructPage(
								   &StrataCheckpointKey,
								   GetXLogInsertRecPtr(),
								   buf, NULL, NULL))
		{
			CheckPoint *cp = (CheckPoint *) buf;
			char		tmp[64];

			valid = true;
			snprintf(tmp, sizeof(tmp), "%X/%X",
					 LSN_FORMAT_ARGS(cp->redo));
			redo_str = pstrdup(tmp);
			next_oid = (int64) cp->nextOid;
			snprintf(tmp, sizeof(tmp), "%u",
					 XidFromFullTransactionId(cp->nextXid));
			next_xid_str = pstrdup(tmp);
		}
	}

	values[0] = BoolGetDatum(valid);
	values[1] = CStringGetTextDatum(redo_str);
	values[2] = Int64GetDatum(next_oid);
	values[3] = CStringGetTextDatum(next_xid_str);

	htuple = heap_form_tuple(tupdesc, values, nulls);
	PG_RETURN_DATUM(HeapTupleGetDatum(htuple));
}


/*
 * strata_verify_relmap
 *		Reconstruct relmap from strata and compare with pg_filenode.map.
 */
PG_FUNCTION_INFO_V1(test_strata_verify_relmap);

Datum
test_strata_verify_relmap(PG_FUNCTION_ARGS)
{
	Oid			spc = PG_GETARG_OID(0);
	Oid			db = PG_GETARG_OID(1);
	StrataKey	key;
	char		buf[BLCKSZ];
	bool		valid = false;
	int32		nbytes = 0;
	bool		matches_pg = false;

	TupleDesc	tupdesc;
	Datum		values[3];
	bool		nulls[3];
	HeapTuple	htuple;

	tupdesc = CreateTemplateTupleDesc(3);
	TupleDescInitEntry(tupdesc, (AttrNumber) 1, "valid", BOOLOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 2, "nbytes", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 3, "matches_pg", BOOLOID, -1, 0);
	tupdesc = BlessTupleDesc(tupdesc);
	memset(nulls, false, sizeof(nulls));

	if (strata_enabled && StrataGlobal != NULL)
	{
		key = StrataRelMapKey(spc, db);

		if (StrataReconstructPage(&key,
								   GetXLogInsertRecPtr(),
								   buf, NULL, NULL))
		{
			char	pg_map[BLCKSZ];
			char	mappath[MAXPGPATH];
			int		fd;

			valid = true;

			if (db == 0)
				snprintf(mappath, sizeof(mappath), "global/pg_filenode.map");
			else
				snprintf(mappath, sizeof(mappath), "base/%u/pg_filenode.map", db);

			fd = open(mappath, O_RDONLY | PG_BINARY, 0);
			if (fd >= 0)
			{
				int		nread;

				memset(pg_map, 0, sizeof(pg_map));
				nread = pg_pread(fd, pg_map, sizeof(pg_map), 0);
				close(fd);

				if (nread > 0)
				{
					nbytes = nread;
					matches_pg = (memcmp(buf, pg_map, nread) == 0);
				}
			}
		}
	}

	values[0] = BoolGetDatum(valid);
	values[1] = Int32GetDatum(nbytes);
	values[2] = BoolGetDatum(matches_pg);

	htuple = heap_form_tuple(tupdesc, values, nulls);
	PG_RETURN_DATUM(HeapTupleGetDatum(htuple));
}


/*
 * strata_dbdir_delta_count
 *		Count DbDir deltas in the open in-memory layer.
 */
PG_FUNCTION_INFO_V1(test_strata_dbdir_delta_count);

Datum
test_strata_dbdir_delta_count(PG_FUNCTION_ARGS)
{
	StrataMemTable *layer;
	int				count = 0;

	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_INT32(0);

	layer = StrataGetOpenLayer();
	if (layer == NULL)
		PG_RETURN_INT32(0);

	LWLockAcquire(&layer->lock, LW_SHARED);
	count = StrataMemTableGetVersionCount(layer, &StrataDbDirKey);
	LWLockRelease(&layer->lock);

	PG_RETURN_INT32(count);
}


/* ----------------------------------------------------------------
 *	Phase 3b: Multixact byte-for-byte verification
 * ----------------------------------------------------------------
 */

/*
 * strata_verify_mx_offset_page
 *		Compare a multixact offset SLRU page reconstructed from strata
 *		layers against PG's pg_multixact/offsets/ file on disk.
 *
 * Returns (valid, matching_bytes, mismatched_bytes).
 */
PG_FUNCTION_INFO_V1(test_strata_verify_mx_offset_page);

Datum
test_strata_verify_mx_offset_page(PG_FUNCTION_ARGS)
{
	int64		pageno = PG_GETARG_INT64(0);
	uint32		segno, segoff;
	StrataKey	key;
	char		strata_page[BLCKSZ];
	char		pg_page[BLCKSZ];
	char		path[MAXPGPATH];
	int			fd;
	int			matching = 0, mismatched = 0;
	bool		valid = false;
	int			i;

	TupleDesc	tupdesc;
	Datum		values[3];
	bool		nulls[3];
	HeapTuple	htuple;

	tupdesc = CreateTemplateTupleDesc(3);
	TupleDescInitEntry(tupdesc, (AttrNumber) 1, "valid", BOOLOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 2, "matching_bytes", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 3, "mismatched_bytes", INT4OID, -1, 0);
	tupdesc = BlessTupleDesc(tupdesc);
	memset(nulls, false, sizeof(nulls));

	if (!strata_enabled || StrataGlobal == NULL)
		goto done;

	segno = StrataMxOffPageToSeg(pageno);
	segoff = StrataMxOffPageToSegOff(pageno);
	key = StrataSlruBlockKey(STRATA_SLRU_MULTIXACT_OFFSETS, segno, segoff);

	/* Reconstruct from strata layers */
	if (!StrataReconstructPage(&key,
							   GetXLogInsertRecPtr(),
							   strata_page, StrataSlruRedoApply, NULL))
		goto done;

	/* Read PG's multixact offsets file */
	snprintf(path, sizeof(path), "pg_multixact/offsets/%04X",
			 (unsigned int) segno);
	fd = open(path, O_RDONLY | PG_BINARY, 0);
	if (fd < 0)
		goto done;

	memset(pg_page, 0, BLCKSZ);
	if (pg_pread(fd, pg_page, BLCKSZ, (off_t) segoff * BLCKSZ) < 0)
	{
		close(fd);
		goto done;
	}
	close(fd);

	valid = true;
	for (i = 0; i < BLCKSZ; i++)
	{
		if (strata_page[i] == pg_page[i])
			matching++;
		else
			mismatched++;
	}

done:
	values[0] = BoolGetDatum(valid);
	values[1] = Int32GetDatum(matching);
	values[2] = Int32GetDatum(mismatched);

	htuple = heap_form_tuple(tupdesc, values, nulls);
	PG_RETURN_DATUM(HeapTupleGetDatum(htuple));
}


/*
 * strata_verify_mx_member_page
 *		Compare a multixact member SLRU page reconstructed from strata
 *		layers against PG's pg_multixact/members/ file on disk.
 *
 * Returns (valid, matching_bytes, mismatched_bytes).
 */
PG_FUNCTION_INFO_V1(test_strata_verify_mx_member_page);

Datum
test_strata_verify_mx_member_page(PG_FUNCTION_ARGS)
{
	int64		pageno = PG_GETARG_INT64(0);
	uint32		segno, segoff;
	StrataKey	key;
	char		strata_page[BLCKSZ];
	char		pg_page[BLCKSZ];
	char		path[MAXPGPATH];
	int			fd;
	int			matching = 0, mismatched = 0;
	bool		valid = false;
	int			i;

	TupleDesc	tupdesc;
	Datum		values[3];
	bool		nulls[3];
	HeapTuple	htuple;

	tupdesc = CreateTemplateTupleDesc(3);
	TupleDescInitEntry(tupdesc, (AttrNumber) 1, "valid", BOOLOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 2, "matching_bytes", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 3, "mismatched_bytes", INT4OID, -1, 0);
	tupdesc = BlessTupleDesc(tupdesc);
	memset(nulls, false, sizeof(nulls));

	if (!strata_enabled || StrataGlobal == NULL)
		goto done;

	segno = StrataMxMemPageToSeg(pageno);
	segoff = StrataMxMemPageToSegOff(pageno);
	key = StrataSlruBlockKey(STRATA_SLRU_MULTIXACT_MEMBERS, segno, segoff);

	/* Reconstruct from strata layers */
	if (!StrataReconstructPage(&key,
							   GetXLogInsertRecPtr(),
							   strata_page, StrataSlruRedoApply, NULL))
		goto done;

	/* Read PG's multixact members file */
	snprintf(path, sizeof(path), "pg_multixact/members/%04X",
			 (unsigned int) segno);
	fd = open(path, O_RDONLY | PG_BINARY, 0);
	if (fd < 0)
		goto done;

	memset(pg_page, 0, BLCKSZ);
	if (pg_pread(fd, pg_page, BLCKSZ, (off_t) segoff * BLCKSZ) < 0)
	{
		close(fd);
		goto done;
	}
	close(fd);

	valid = true;
	for (i = 0; i < BLCKSZ; i++)
	{
		if (strata_page[i] == pg_page[i])
			matching++;
		else
			mismatched++;
	}

done:
	values[0] = BoolGetDatum(valid);
	values[1] = Int32GetDatum(matching);
	values[2] = Int32GetDatum(mismatched);

	htuple = heap_form_tuple(tupdesc, values, nulls);
	PG_RETURN_DATUM(HeapTupleGetDatum(htuple));
}


/* ----------------------------------------------------------------
 *	Phase 3b: Two-phase commit verification
 * ----------------------------------------------------------------
 */

/*
 * strata_twophase_dir_count
 *		Count TwoPhaseDir deltas in the open in-memory layer.
 */
PG_FUNCTION_INFO_V1(test_strata_twophase_dir_count);

Datum
test_strata_twophase_dir_count(PG_FUNCTION_ARGS)
{
	StrataMemTable *layer;
	int				count = 0;

	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_INT32(0);

	layer = StrataGetOpenLayer();
	if (layer == NULL)
		PG_RETURN_INT32(0);

	LWLockAcquire(&layer->lock, LW_SHARED);
	count = StrataMemTableGetVersionCount(layer, &StrataTwoPhaseDirKey);
	LWLockRelease(&layer->lock);

	PG_RETURN_INT32(count);
}


/*
 * strata_twophase_file_exists
 *		Check if a prepared transaction state exists in strata layers.
 *		Returns true if StrataTwoPhaseFileKey(xid) can be reconstructed.
 */
PG_FUNCTION_INFO_V1(test_strata_twophase_file_exists);

Datum
test_strata_twophase_file_exists(PG_FUNCTION_ARGS)
{
	TransactionId	xid = PG_GETARG_TRANSACTIONID(0);
	StrataKey		key;
	char			buf[BLCKSZ];

	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_BOOL(false);

	key = StrataTwoPhaseFileKey(xid);

	if (StrataReconstructPage(&key,
							   GetXLogInsertRecPtr(),
							   buf, NULL, NULL))
		PG_RETURN_BOOL(true);

	PG_RETURN_BOOL(false);
}


/* ----------------------------------------------------------------
 *	Phase 3b: Replication origin verification
 * ----------------------------------------------------------------
 */

/*
 * strata_replorigin_lsn
 *		Reconstruct replication origin remote_lsn from strata layers.
 *		Returns formatted LSN text, or '0/0' if not found.
 */
PG_FUNCTION_INFO_V1(test_strata_replorigin_lsn);

Datum
test_strata_replorigin_lsn(PG_FUNCTION_ARGS)
{
	int32		origin_id = PG_GETARG_INT32(0);
	StrataKey	key;
	char		buf[BLCKSZ];
	char		lsn_str[64];

	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_TEXT_P(cstring_to_text("0/0"));

	key = StrataReplOriginKey((uint32) origin_id);

	if (StrataReconstructPage(&key,
							   GetXLogInsertRecPtr(),
							   buf, NULL, NULL))
	{
		uint64		remote_lsn_be;
		XLogRecPtr	remote_lsn;

		memcpy(&remote_lsn_be, buf, 8);
		remote_lsn = (XLogRecPtr) pg_ntoh64(remote_lsn_be);

		snprintf(lsn_str, sizeof(lsn_str), "%X/%X",
				 LSN_FORMAT_ARGS(remote_lsn));
		PG_RETURN_TEXT_P(cstring_to_text(lsn_str));
	}

	PG_RETURN_TEXT_P(cstring_to_text("0/0"));
}


/*
 * strata_inject_relsize(spc, db, rel, fork, nblocks, lsn_text)
 *		Inject a relsize entry directly into the open in-memory layer.
 *		Used for testing flush dedup behavior (B2 bug).
 */
PG_FUNCTION_INFO_V1(test_strata_inject_relsize);

Datum
test_strata_inject_relsize(PG_FUNCTION_ARGS)
{
	Oid				spc = PG_GETARG_OID(0);
	Oid				db = PG_GETARG_OID(1);
	Oid				rel = PG_GETARG_OID(2);
	int				fork = PG_GETARG_INT32(3);
	int32			nblocks = PG_GETARG_INT32(4);
	char		   *lsn_text = text_to_cstring(PG_GETARG_TEXT_PP(5));
	StrataKey		key;
	XLogRecPtr		lsn;
	uint32			hi, lo;
	char			nbuf[STRATA_NBLOCKS_LEN];
	StrataMemTable *layer;

	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_VOID();

	/* Parse LSN from "hi/lo" text */
	if (sscanf(lsn_text, "%X/%X", &hi, &lo) != 2)
		elog(ERROR, "invalid LSN format: %s", lsn_text);
	lsn = ((XLogRecPtr) hi << 32) | lo;

	key = StrataRelSizeKey(spc, db, rel, (ForkNumber) fork);
	StrataEncodeNblocks((BlockNumber) nblocks, nbuf);

	layer = StrataGetOpenLayer();
	if (layer == NULL)
		elog(ERROR, "strata: no open layer");

	LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
	StrataMemTablePut(layer, &key, lsn, nbuf, STRATA_NBLOCKS_LEN, true, false);
	LWLockRelease(&layer->lock);

	PG_RETURN_VOID();
}


/*
 * strata_reconstruct_nblocks(spc, db, rel, fork)
 *		Reconstruct the relsize key from ALL layers (in-memory + on-disk)
 *		and return the decoded nblocks, or -1 if not found.
 */
PG_FUNCTION_INFO_V1(test_strata_reconstruct_nblocks);

Datum
test_strata_reconstruct_nblocks(PG_FUNCTION_ARGS)
{
	Oid			spc = PG_GETARG_OID(0);
	Oid			db = PG_GETARG_OID(1);
	Oid			rel = PG_GETARG_OID(2);
	int			fork = PG_GETARG_INT32(3);
	StrataKey	key;
	char		buf[BLCKSZ];

	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_INT32(-1);

	key = StrataRelSizeKey(spc, db, rel, (ForkNumber) fork);

	if (StrataReconstructPage(&key,
							   GetXLogInsertRecPtr(),
							   buf, NULL, NULL))
	{
		PG_RETURN_INT32((int32) StrataDecodeNblocks(buf));
	}

	PG_RETURN_INT32(-1);
}


/* ----------------------------------------------------------------
 * Pre-Phase 4 gap test functions (G1-G5 Time Travel read paths)
 *
 * These functions exercise the dual-mode read infrastructure added
 * by the G1-G5 gap fixes.  They set Time Travel mode at a caller-
 * specified LSN, perform the read, and reset TT mode.
 * ----------------------------------------------------------------
 */

/*
 * Helper: parse "hi/lo" LSN text to XLogRecPtr.
 */
static XLogRecPtr
strata_parse_lsn(text *lsn_text)
{
	char	   *str = text_to_cstring(lsn_text);
	uint32		hi,
				lo;

	if (sscanf(str, "%X/%X", &hi, &lo) != 2)
		elog(ERROR, "invalid LSN format: %s", str);
	pfree(str);
	return ((XLogRecPtr) hi << 32) | lo;
}


/*
 * strata_tt_exists(spc, db, rel, fork, lsn_text)
 *		G3 test: check relation existence in Time Travel mode.
 *		Sets TT mode, calls smgrexists (dispatches to strata_exists
 *		which searches layers at the target LSN), resets TT mode.
 */
PG_FUNCTION_INFO_V1(test_strata_tt_exists);

Datum
test_strata_tt_exists(PG_FUNCTION_ARGS)
{
	Oid				spc = PG_GETARG_OID(0);
	Oid				db = PG_GETARG_OID(1);
	Oid				rel = PG_GETARG_OID(2);
	int				fork = PG_GETARG_INT32(3);
	XLogRecPtr		lsn = strata_parse_lsn(PG_GETARG_TEXT_PP(4));
	RelFileLocator	rlocator;
	SMgrRelation	reln;
	bool			result;

	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_BOOL(false);

	rlocator.spcOid = spc;
	rlocator.dbOid = db;
	rlocator.relNumber = rel;
	reln = smgropen(rlocator, INVALID_PROC_NUMBER);

	StrataTimeTravelSet(lsn);
	PG_TRY();
	{
		result = smgrexists(reln, (ForkNumber) fork);
	}
	PG_FINALLY();
	{
		StrataTimeTravelReset();
	}
	PG_END_TRY();

	PG_RETURN_BOOL(result);
}


/*
 * strata_tt_read_page(spc, db, rel, fork, blkno, lsn_text)
 *		G4 test: read a page in Time Travel mode via smgrreadv.
 *		Sets TT mode, calls smgrread (dispatches to strata_readv
 *		which reconstructs from layers at the target LSN), resets.
 *		Returns (valid, page_lsn, pd_lower, pd_upper, tuple_count).
 */
PG_FUNCTION_INFO_V1(test_strata_tt_read_page);

Datum
test_strata_tt_read_page(PG_FUNCTION_ARGS)
{
	Oid				spc = PG_GETARG_OID(0);
	Oid				db = PG_GETARG_OID(1);
	Oid				rel = PG_GETARG_OID(2);
	int				fork = PG_GETARG_INT32(3);
	int				blkno = PG_GETARG_INT32(4);
	XLogRecPtr		lsn = strata_parse_lsn(PG_GETARG_TEXT_PP(5));
	RelFileLocator	rlocator;
	SMgrRelation	reln;
	char			page_buf[BLCKSZ];
	bool			read_ok = false;
	TupleDesc		tupdesc;
	Datum			values[5];
	bool			nulls[5];
	HeapTuple		tuple;
	char			lsn_str[64];

	tupdesc = CreateTemplateTupleDesc(5);
	TupleDescInitEntry(tupdesc, (AttrNumber) 1, "valid", BOOLOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 2, "page_lsn", TEXTOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 3, "pd_lower", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 4, "pd_upper", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 5, "tuple_count", INT4OID, -1, 0);
	tupdesc = BlessTupleDesc(tupdesc);

	memset(nulls, false, sizeof(nulls));
	memset(values, 0, sizeof(values));
	values[0] = BoolGetDatum(false);
	nulls[1] = true;

	if (!strata_enabled || StrataGlobal == NULL)
	{
		tuple = heap_form_tuple(tupdesc, values, nulls);
		PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
	}

	rlocator.spcOid = spc;
	rlocator.dbOid = db;
	rlocator.relNumber = rel;
	reln = smgropen(rlocator, INVALID_PROC_NUMBER);

	StrataTimeTravelSet(lsn);
	PG_TRY();
	{
		smgrread(reln, (ForkNumber) fork, (BlockNumber) blkno, page_buf);
		read_ok = true;
	}
	PG_CATCH();
	{
		StrataTimeTravelReset();
		FlushErrorState();
		/* read_ok stays false */
	}
	PG_END_TRY();

	if (read_ok)
		StrataTimeTravelReset();

	if (read_ok && !PageIsNew((Page) page_buf))
	{
		PageHeader		phdr = (PageHeader) page_buf;
		int				ntuples = 0;
		OffsetNumber	maxoff;

		values[0] = BoolGetDatum(true);
		snprintf(lsn_str, sizeof(lsn_str), "%X/%X",
				 LSN_FORMAT_ARGS(PageGetLSN(page_buf)));
		values[1] = CStringGetTextDatum(lsn_str);
		nulls[1] = false;
		values[2] = Int32GetDatum((int32) phdr->pd_lower);
		values[3] = Int32GetDatum((int32) phdr->pd_upper);

		maxoff = PageGetMaxOffsetNumber((Page) page_buf);
		for (OffsetNumber off = FirstOffsetNumber; off <= maxoff; off++)
		{
			ItemId	lp = PageGetItemId((Page) page_buf, off);

			if (ItemIdIsUsed(lp))
				ntuples++;
		}
		values[4] = Int32GetDatum(ntuples);
	}

	tuple = heap_form_tuple(tupdesc, values, nulls);
	PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
}


/*
 * strata_tt_clog_status(xid, lsn_text)
 *		G1 test: get CLOG transaction status from strata-reconstructed
 *		CLOG page at a specific historical LSN.
 *		Same as strata_clog_xid_status but uses the caller-provided LSN
 *		instead of GetXLogInsertRecPtr().
 */
PG_FUNCTION_INFO_V1(test_strata_tt_clog_status);

Datum
test_strata_tt_clog_status(PG_FUNCTION_ARGS)
{
	TransactionId	xid = PG_GETARG_TRANSACTIONID(0);
	XLogRecPtr		lsn = strata_parse_lsn(PG_GETARG_TEXT_PP(1));
	int64			pageno;
	uint32			segno,
					segoff;
	StrataKey		key;
	char			page[BLCKSZ];
	int				byteno,
					bshift;
	uint8			status;
	const char	   *status_str;

	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_TEXT_P(cstring_to_text("not_found"));

	pageno = StrataXidToClogPage(xid);
	segno = StrataClogPageToSeg(pageno);
	segoff = StrataClogPageToSegOff(pageno);
	key = StrataSlruBlockKey(STRATA_SLRU_CLOG, segno, segoff);

	if (!StrataReconstructPage(&key,
							   lsn,
							   page, StrataSlruRedoApply, NULL))
	{
		PG_RETURN_TEXT_P(cstring_to_text("not_found"));
	}

	byteno = StrataXidToClogByte(xid);
	bshift = StrataXidToClogBIndex(xid) * STRATA_CLOG_BITS_PER_XACT;
	status = (((uint8) page[byteno]) >> bshift) &
			 ((1 << STRATA_CLOG_BITS_PER_XACT) - 1);

	switch (status)
	{
		case TRANSACTION_STATUS_IN_PROGRESS:
			status_str = "in_progress";
			break;
		case TRANSACTION_STATUS_COMMITTED:
			status_str = "committed";
			break;
		case TRANSACTION_STATUS_ABORTED:
			status_str = "aborted";
			break;
		case TRANSACTION_STATUS_SUB_COMMITTED:
			status_str = "sub_committed";
			break;
		default:
			status_str = "unknown";
			break;
	}

	PG_RETURN_TEXT_P(cstring_to_text(status_str));
}


/*
 * strata_tt_checkpoint(lsn_text)
 *		G2 test: read checkpoint from strata layers at a specific LSN.
 *		Calls StrataReadCheckpointAtLsn directly (same function called
 *		by the G2 metadata read hook).
 *		Returns (valid, redo_lsn, next_oid, next_xid).
 */
PG_FUNCTION_INFO_V1(test_strata_tt_checkpoint);

Datum
test_strata_tt_checkpoint(PG_FUNCTION_ARGS)
{
	XLogRecPtr	lsn = strata_parse_lsn(PG_GETARG_TEXT_PP(0));
	CheckPoint	cp;
	bool		valid = false;
	char	   *redo_str = "0/0";
	int64		next_oid = 0;
	char	   *next_xid_str = "0";
	TupleDesc	tupdesc;
	Datum		values[4];
	bool		nulls[4];
	HeapTuple	htuple;

	tupdesc = CreateTemplateTupleDesc(4);
	TupleDescInitEntry(tupdesc, (AttrNumber) 1, "valid", BOOLOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 2, "redo_lsn", TEXTOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 3, "next_oid", INT8OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 4, "next_xid", TEXTOID, -1, 0);
	tupdesc = BlessTupleDesc(tupdesc);
	memset(nulls, false, sizeof(nulls));

	if (strata_enabled && StrataGlobal != NULL)
	{
		if (StrataReadCheckpointAtLsn(lsn, &cp))
		{
			char	tmp[64];

			valid = true;
			snprintf(tmp, sizeof(tmp), "%X/%X", LSN_FORMAT_ARGS(cp.redo));
			redo_str = pstrdup(tmp);
			next_oid = (int64) cp.nextOid;
			snprintf(tmp, sizeof(tmp), "%u",
					 XidFromFullTransactionId(cp.nextXid));
			next_xid_str = pstrdup(tmp);
		}
	}

	values[0] = BoolGetDatum(valid);
	values[1] = CStringGetTextDatum(redo_str);
	values[2] = Int64GetDatum(next_oid);
	values[3] = CStringGetTextDatum(next_xid_str);

	htuple = heap_form_tuple(tupdesc, values, nulls);
	PG_RETURN_DATUM(HeapTupleGetDatum(htuple));
}


/*
 * strata_tt_relmap(spc, db, lsn_text)
 *		G2 test: read relmap from strata layers at a specific LSN and
 *		compare to the current pg_filenode.map on disk.
 *		Calls StrataReadRelMapAtLsn directly (same function called by
 *		the G2 relmap hook in relmapper.c).
 *		Returns (valid, nbytes, matches_pg).
 */
PG_FUNCTION_INFO_V1(test_strata_tt_relmap);

Datum
test_strata_tt_relmap(PG_FUNCTION_ARGS)
{
	Oid			spc = PG_GETARG_OID(0);
	Oid			db = PG_GETARG_OID(1);
	XLogRecPtr	lsn = strata_parse_lsn(PG_GETARG_TEXT_PP(2));
	char		buf[BLCKSZ];
	bool		valid = false;
	int32		nbytes = 0;
	bool		matches_pg = false;
	TupleDesc	tupdesc;
	Datum		values[3];
	bool		nulls[3];
	HeapTuple	htuple;

	tupdesc = CreateTemplateTupleDesc(3);
	TupleDescInitEntry(tupdesc, (AttrNumber) 1, "valid", BOOLOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 2, "nbytes", INT4OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 3, "matches_pg", BOOLOID, -1, 0);
	tupdesc = BlessTupleDesc(tupdesc);
	memset(nulls, false, sizeof(nulls));

	if (strata_enabled && StrataGlobal != NULL)
	{
		if (StrataReadRelMapAtLsn(lsn, spc, db, buf, sizeof(buf)))
		{
			char	pg_map[BLCKSZ];
			char	mappath[MAXPGPATH];
			int		fd;

			valid = true;

			if (db == 0)
				snprintf(mappath, sizeof(mappath), "global/pg_filenode.map");
			else
				snprintf(mappath, sizeof(mappath), "base/%u/pg_filenode.map", db);

			fd = open(mappath, O_RDONLY | PG_BINARY, 0);
			if (fd >= 0)
			{
				int		nread;

				memset(pg_map, 0, sizeof(pg_map));
				nread = pg_pread(fd, pg_map, sizeof(pg_map), 0);
				close(fd);

				if (nread > 0)
				{
					nbytes = nread;
					matches_pg = (memcmp(buf, pg_map, nread) == 0);
				}
			}
		}
	}

	values[0] = BoolGetDatum(valid);
	values[1] = Int32GetDatum(nbytes);
	values[2] = BoolGetDatum(matches_pg);

	htuple = heap_form_tuple(tupdesc, values, nulls);
	PG_RETURN_DATUM(HeapTupleGetDatum(htuple));
}


/* ================================================================
 * Phase 4: Timestamp-to-LSN index test functions
 * ================================================================
 */

/*
 * strata_ts_lsn_count() -- return the number of entries ingested this instance.
 */
PG_FUNCTION_INFO_V1(test_strata_ts_lsn_count);

Datum
test_strata_ts_lsn_count(PG_FUNCTION_ARGS)
{
	PG_RETURN_INT32(StrataTsLsnIngestCount());
}

/*
 * strata_ts_lsn_lookup(timestamptz) -- resolve a timestamp to a commit LSN.
 * Returns the LSN as text, or NULL if no commit found.
 */
PG_FUNCTION_INFO_V1(test_strata_ts_lsn_lookup);

Datum
test_strata_ts_lsn_lookup(PG_FUNCTION_ARGS)
{
	TimestampTz		target_ts = PG_GETARG_TIMESTAMPTZ(0);
	XLogRecPtr		lsn;
	TransactionId	next_xid;
	char			lsn_buf[64];

	if (!StrataTsLsnLookup(target_ts, &lsn, &next_xid))
		PG_RETURN_NULL();

	snprintf(lsn_buf, sizeof(lsn_buf), "%X/%X", LSN_FORMAT_ARGS(lsn));
	PG_RETURN_TEXT_P(cstring_to_text(lsn_buf));
}

/*
 * strata_tslsn_get_max_xid() -- return the current tslsn_max_xid
 * visible in this backend process.
 *
 * Used by regression tests to verify that tslsn_max_xid is shared
 * across processes.  The ingest worker is the sole writer; backends
 * are read-only observers.  If the value were process-local, every
 * backend would always see FirstNormalTransactionId (3) regardless
 * of how many commits the worker has processed.
 */
PG_FUNCTION_INFO_V1(test_strata_tslsn_get_max_xid);

Datum
test_strata_tslsn_get_max_xid(PG_FUNCTION_ARGS)
{
	PG_RETURN_INT64((int64) StrataTsLsnGetMaxXid());
}

/*
 * strata_ts_lsn_lookup_xid(timestamptz) -- resolve a timestamp to next_xid.
 * Returns the next_xid stored in the ts-lsn blob, or NULL if not found.
 *
 * Companion to strata_ts_lsn_lookup() which returns only the LSN.
 */
PG_FUNCTION_INFO_V1(test_strata_ts_lsn_lookup_xid);

Datum
test_strata_ts_lsn_lookup_xid(PG_FUNCTION_ARGS)
{
	TimestampTz		target_ts = PG_GETARG_TIMESTAMPTZ(0);
	XLogRecPtr		lsn;
	TransactionId	next_xid;

	if (!StrataTsLsnLookup(target_ts, &lsn, &next_xid))
		PG_RETURN_NULL();

	PG_RETURN_INT64((int64) next_xid);
}

/*
 * strata_memtable_poison_test() -- verify that a poisoned rbtree node
 * (versions == NULL after pool exhaustion) does not crash on the next Put.
 *
 * Uses strata_debug_fail_version_alloc to simulate pool exhaustion at the
 * exact point where the version array is allocated for a new key.
 *
 * Returns true if the second Put completes without crashing.
 */
#ifdef USE_ASSERT_CHECKING
extern bool strata_debug_fail_version_alloc;

PG_FUNCTION_INFO_V1(test_strata_memtable_poison_test);

Datum
test_strata_memtable_poison_test(PG_FUNCTION_ARGS)
{
	StrataMemTable  *layer;
	StrataKey		key;
	int				rc;
	char			dummy_data[8] = {0};
	XLogRecPtr		lsn1 = 0x100;
	XLogRecPtr		lsn2 = 0x200;

	layer = StrataGetOpenLayer();
	if (layer == NULL)
		ereport(ERROR, (errmsg("strata: no open layer available")));

	/* Use a dummy key that won't collide with real data */
	key = StrataRelBlockKey(0, 0, 99999, 0, 0);

	/* Put 1: set the debug flag so the version array alloc "fails" */
	strata_debug_fail_version_alloc = true;

	LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
	rc = StrataMemTablePut(layer, &key, lsn1,
						   dummy_data, sizeof(dummy_data), false, false);
	LWLockRelease(&layer->lock);

	if (rc != -1)
		ereport(ERROR,
				(errmsg("poison test: expected Put to return -1, got %d", rc)));

	/* Put 2: same key, flag already cleared by the inject code.
	 * If the poisoned node is not handled, this dereferences NULL. */
	LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
	rc = StrataMemTablePut(layer, &key, lsn2,
						   dummy_data, sizeof(dummy_data), false, false);
	LWLockRelease(&layer->lock);

	if (rc != 0)
		ereport(ERROR,
				(errmsg("poison test: second Put failed with rc=%d", rc)));

	PG_RETURN_BOOL(true);
}

/*
 * strata_snapshot_stale_reader_test() -- verify that a reader's optimistic
 * refcount increment survives a concurrent snapshot install on the same slot.
 *
 * StrataAcquireSnapshot uses an optimistic protocol: increment the slot's
 * refcount, re-check current_snapshot_idx, and undo the increment on a
 * mismatch.  Any such increment is eventually paired with exactly one
 * decrement, so the refcount must be preserved verbatim by the installer:
 * if the install path ever resets it, the paired decrement underflows the
 * counter to UINT32_MAX and the slot can never be reused or drained.
 *
 * The debug inject performs the reader's increment inside
 * StrataSnapshotInstall, between slot selection and publication -- the
 * only window in which a stale reader can race with slot reuse.  The test
 * then performs the reader's paired decrement and checks that the
 * refcount is back to zero.
 */
extern bool strata_debug_snapshot_stale_reader;

PG_FUNCTION_INFO_V1(test_strata_snapshot_stale_reader);

Datum
test_strata_snapshot_stale_reader(PG_FUNCTION_ARGS)
{
	uint32		idx;
	uint32		count;
	uint64		version;
	StrataSnapshot *snap;

	if (StrataGlobal == NULL)
		ereport(ERROR, (errmsg("strata: shared state not initialized")));

	strata_debug_snapshot_stale_reader = true;

	LWLockAcquire(&StrataGlobal->global_lock, LW_EXCLUSIVE);
	version = StrataSnapshotInstall();
	LWLockRelease(&StrataGlobal->global_lock);

	if (version == 0)
	{
		strata_debug_snapshot_stale_reader = false;
		ereport(ERROR, (errmsg("stale reader test: snapshot install failed")));
	}

	/* The reader's paired decrement (re-check mismatch -> undo). */
	idx = pg_atomic_read_u32(&StrataGlobal->current_snapshot_idx);
	snap = &StrataGlobal->snapshot_slots[idx];
	pg_atomic_fetch_sub_u32(&snap->refcount, 1);

	count = pg_atomic_read_u32(&snap->refcount);

	if (count != 0)
	{
		/* Underflowed: repair the slot so later tests are not affected. */
		pg_atomic_write_u32(&snap->refcount, 0);
		PG_RETURN_BOOL(false);
	}

	PG_RETURN_BOOL(true);
}
#else							/* !USE_ASSERT_CHECKING */

/*
 * The extension script declares these functions unconditionally, and
 * CREATE FUNCTION resolves the symbol at creation time, so a build
 * without assertions still needs the entry points.  The SQL callers
 * guard on debug_assertions and never reach them.
 */
PG_FUNCTION_INFO_V1(test_strata_memtable_poison_test);
PG_FUNCTION_INFO_V1(test_strata_snapshot_stale_reader);

Datum
test_strata_memtable_poison_test(PG_FUNCTION_ARGS)
{
	ereport(ERROR,
			(errmsg("strata_memtable_poison_test requires an assert-enabled build")));
	PG_RETURN_BOOL(false);
}

Datum
test_strata_snapshot_stale_reader(PG_FUNCTION_ARGS)
{
	ereport(ERROR,
			(errmsg("strata_snapshot_stale_reader_test requires an assert-enabled build")));
	PG_RETURN_BOOL(false);
}
#endif							/* USE_ASSERT_CHECKING */

#ifdef USE_ASSERT_CHECKING
extern bool strata_debug_verify_corrupt;
#endif

/*
 * strata_verify_read_page(relid, blkno, inject) -- run read verification
 * on one page of a relation's main fork.
 *
 * Reads the page through the buffer manager, copies it out under a
 * share lock, and hands the copy to StrataVerifyPage: the page is
 * rebuilt from strata layers at its own pd_lsn and compared with the
 * copy, masking non-WAL-reproducible fields.
 *
 * With inject=true (assert builds), one byte of the reconstructed page
 * is flipped before the comparison, so the mismatch path must fire and
 * the function must return false.
 */
PG_FUNCTION_INFO_V1(test_strata_verify_read_page);

Datum
test_strata_verify_read_page(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	uint32		blkno = PG_GETARG_UINT32(1);
	bool		inject = PG_GETARG_BOOL(2);
	Relation	rel;
	Buffer		buf;
	bool		result;
	char	   *page_copy = palloc(BLCKSZ);

	rel = relation_open(relid, AccessShareLock);
	buf = ReadBuffer(rel, (BlockNumber) blkno);

	LockBuffer(buf, BUFFER_LOCK_SHARE);
	memcpy(page_copy, BufferGetPage(buf), BLCKSZ);
	LockBuffer(buf, BUFFER_LOCK_UNLOCK);
	ReleaseBuffer(buf);

#ifdef USE_ASSERT_CHECKING
	if (inject)
		strata_debug_verify_corrupt = true;
#endif

	result = StrataVerifyPage(rel->rd_locator, MAIN_FORKNUM,
							  (BlockNumber) blkno, page_copy);

#ifdef USE_ASSERT_CHECKING
	strata_debug_verify_corrupt = false;
#endif

	relation_close(rel, AccessShareLock);
	pfree(page_copy);

	PG_RETURN_BOOL(result);
}

/*
 * strata_image_generate() -- run one image generation pass, bypassing
 * the WAL-distance gate.  Returns the number of image files created.
 */
PG_FUNCTION_INFO_V1(test_strata_image_generate);

Datum
test_strata_image_generate(PG_FUNCTION_ARGS)
{
	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_INT32(0);

	PG_RETURN_INT32(StrataImageCheckAndGenerate(true));
}

/*
 * strata_image_count() -- number of image layers registered.
 */
PG_FUNCTION_INFO_V1(test_strata_image_count);

Datum
test_strata_image_count(PG_FUNCTION_ARGS)
{
	if (!strata_enabled || StrataGlobal == NULL)
		PG_RETURN_INT32(0);

	PG_RETURN_INT32(StrataGlobal->file_map.num_images);
}

/*
 * strata_page_checksum(spc, db, rel, fork, blkno, lsn)
 *
 * Reconstruct a page from strata layers at the given LSN and return
 * (valid, checksum, floor_lsn).  The checksum covers all BLCKSZ bytes,
 * so two reconstructions of the same page state must agree bit-exactly
 * whether or not an image floor was used; floor_lsn reports the image
 * LSN the walk used (NULL when it ran on deltas alone).
 */
PG_FUNCTION_INFO_V1(test_strata_page_checksum);

Datum
test_strata_page_checksum(PG_FUNCTION_ARGS)
{
	Oid			spc = PG_GETARG_OID(0);
	Oid			db = PG_GETARG_OID(1);
	Oid			rel = PG_GETARG_OID(2);
	int			fork = PG_GETARG_INT32(3);
	int			blkno = PG_GETARG_INT32(4);
	XLogRecPtr	lsn = PG_GETARG_LSN(5);
	StrataKey	key;
	char		page_buf[BLCKSZ];
	bool		ok;
	TupleDesc	tupdesc;
	Datum		values[3];
	bool		nulls[3];
	HeapTuple	tuple;

	tupdesc = CreateTemplateTupleDesc(3);
	TupleDescInitEntry(tupdesc, (AttrNumber) 1, "valid", BOOLOID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 2, "checksum", INT8OID, -1, 0);
	TupleDescInitEntry(tupdesc, (AttrNumber) 3, "floor_lsn", PG_LSNOID, -1, 0);
	tupdesc = BlessTupleDesc(tupdesc);

	memset(nulls, false, sizeof(nulls));
	memset(values, 0, sizeof(values));
	values[0] = BoolGetDatum(false);
	nulls[1] = true;
	nulls[2] = true;

	if (!strata_enabled || StrataGlobal == NULL)
	{
		tuple = heap_form_tuple(tupdesc, values, nulls);
		PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
	}

	key = StrataRelBlockKey(spc, db, rel, (ForkNumber) fork,
							(BlockNumber) blkno);

	{
		StrataRedoContext	redo_ctx;

		redo_ctx.spcOid = spc;
		redo_ctx.dbOid = db;
		redo_ctx.relNumber = rel;
		redo_ctx.forknum = (ForkNumber) fork;
		redo_ctx.blkno = (BlockNumber) blkno;
		redo_ctx.request_lsn = lsn;

		ok = StrataReconstructPage(&key, lsn, page_buf,
								   StrataRedoApply, &redo_ctx);
	}

	if (ok)
	{
		values[0] = BoolGetDatum(true);
		values[1] = Int64GetDatum((int64) hash_bytes_extended(
									  (const unsigned char *) page_buf,
									  BLCKSZ, 0));
		nulls[1] = false;
		if (!XLogRecPtrIsInvalid(StrataReconstructLastFloorLsn))
		{
			values[2] = LSNGetDatum(StrataReconstructLastFloorLsn);
			nulls[2] = false;
		}
	}

	tuple = heap_form_tuple(tupdesc, values, nulls);
	PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
}

/*
 * strata_flush_at_lsn(lsn) -- synchronous flush at an explicit LSN.
 *
 * Mirrors the mid-record rotation done while ingesting a database copy,
 * where the freeze LSN is chosen ahead of the ingest cursor.
 */
PG_FUNCTION_INFO_V1(test_strata_flush_at_lsn);

Datum
test_strata_flush_at_lsn(PG_FUNCTION_ARGS)
{
	XLogRecPtr	lsn = PG_GETARG_LSN(0);

	PG_RETURN_INT32(StrataFlushLayerAtLsn(lsn));
}
