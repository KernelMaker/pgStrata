/*-------------------------------------------------------------------------
 *
 * strata_tslsn.c
 *	  Timestamp-to-LSN index for Time Travel.
 *
 *	  Stores commit entries as (TSLSN key, LSN, next_xid blob) in the
 *	  layer store.  Lookup is a floor search across all layers via
 *	  Snapshot.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_tslsn.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/transam.h"
#include "port/pg_bswap.h"
#include "storage/lwlock.h"
#include "storage/strata/strata_tslsn.h"
#include "storage/strata/strata_memtable.h"
#include "storage/strata/strata_delta_layer.h"
#include "storage/strata/strata_snapshot.h"
#include "storage/strata/strata_global.h"

/* Blob size: 4-byte big-endian TransactionId */
#define TSLSN_BLOB_SIZE		4

/*
 * Sign-bit XOR mask: converts signed int64 to unsigned-sortable uint64.
 * Positive values (post-2000) become 0x8000... to 0xFFFF... (high).
 * Negative values (pre-2000) become 0x0000... to 0x7FFF... (low).
 * memcmp on big-endian gives correct chronological ordering.
 */
#define TSLSN_SIGN_XOR		UINT64CONST(0x8000000000000000)

/* Minimum key in the TSLSN section, used for layer skip optimization */
static const StrataKey TsLsnKeyMin = {{STRATA_SECTION_TSLSN, 0}};

/*
 * tslsn_max_xid lives in StrataGlobal->tslsn_max_xid (shared memory)
 * so it survives ingest worker crash-restart and is visible to all
 * processes.  Declared pg_atomic_uint32: the single writer is the
 * ingest worker (WAL ingest is serialized), but readers can be any
 * backend, and atomic access guarantees torn-free reads and prevents
 * the compiler from hoisting the load out of a polling loop.
 */


/* ----------------------------------------------------------------
 *	Key constructors and extractors
 * ----------------------------------------------------------------
 */

StrataKey
StrataTsLsnEntryKey(TimestampTz commit_time, XLogRecPtr commit_lsn)
{
	StrataKey	key;
	uint64		sortable_ts;
	uint64		tmp;

	memset(&key, 0, sizeof(key));
	key.data[0] = STRATA_SECTION_TSLSN;

	/* Timestamp: bytes 1-8 (big-endian, sign-bit XOR) */
	sortable_ts = (uint64) commit_time ^ TSLSN_SIGN_XOR;
	tmp = pg_hton64(sortable_ts);
	memcpy(&key.data[1], &tmp, 8);

	/* Commit LSN: bytes 9-16 (big-endian) */
	tmp = pg_hton64(commit_lsn);
	memcpy(&key.data[9], &tmp, 8);

	/* byte 17 = 0 (from memset) */
	return key;
}

StrataKey
StrataTsLsnTargetKey(TimestampTz target_time)
{
	return StrataTsLsnEntryKey(target_time, PG_UINT64_MAX);
}

TimestampTz
StrataTsLsnKeyGetTime(const StrataKey *key)
{
	uint64		sortable_ts;

	memcpy(&sortable_ts, &key->data[1], 8);
	sortable_ts = pg_ntoh64(sortable_ts);
	return (TimestampTz)(sortable_ts ^ TSLSN_SIGN_XOR);
}

XLogRecPtr
StrataTsLsnKeyGetLsn(const StrataKey *key)
{
	uint64		lsn;

	memcpy(&lsn, &key->data[9], 8);
	return pg_ntoh64(lsn);
}


/* ----------------------------------------------------------------
 *	Blob encoding/decoding: 4-byte big-endian TransactionId
 * ----------------------------------------------------------------
 */

static inline void
tslsn_encode_xid(TransactionId xid, char *buf)
{
	uint32		tmp = pg_hton32(xid);

	memcpy(buf, &tmp, 4);
}

static inline TransactionId
tslsn_decode_xid(const char *buf)
{
	uint32		tmp;

	memcpy(&tmp, buf, 4);
	return (TransactionId) pg_ntoh32(tmp);
}


/* ----------------------------------------------------------------
 *	Lookup helper: update best candidate from a TSLSN blob
 * ----------------------------------------------------------------
 */

/*
 * Candidate state for floor search across layers.
 */
typedef struct TsLsnFloorState
{
	StrataKey		best_key;
	XLogRecPtr		best_lsn;
	TransactionId	best_xid;
	bool			found;
} TsLsnFloorState;

/*
 * Try to accept a candidate key with a 4-byte next_xid blob.
 * Updates state if the candidate is a valid TSLSN key that is
 * closer to (but not exceeding) the target than the current best.
 */
static void
tslsn_accept_candidate(TsLsnFloorState *state,
					   const StrataKey *cand_key,
					   const char *blob, int blob_len)
{
	if (!StrataKeyIsTsLsnKey(cand_key))
		return;
	if (state->found && StrataKeyCmp(cand_key, &state->best_key) <= 0)
		return;
	if (blob_len != TSLSN_BLOB_SIZE)
		return;

	state->best_key = *cand_key;
	state->best_lsn = StrataTsLsnKeyGetLsn(cand_key);
	state->best_xid = tslsn_decode_xid(blob);
	state->found = true;
}


/* ----------------------------------------------------------------
 *	Ingest: write commit entries to the layer store
 * ----------------------------------------------------------------
 */

void
StrataTsLsnIngest(TimestampTz commit_time, XLogRecPtr commit_lsn,
				  TransactionId commit_xid,
				  int nsubxacts, TransactionId *subxacts)
{
	StrataKey			key;
	char				blob[TSLSN_BLOB_SIZE];
	StrataMemTable   *layer;
	TransactionId		new_max;

	if (StrataGlobal == NULL || !StrataGlobal->enabled)
		return;

	/* Update running max_xid from this commit's XIDs */
	new_max = pg_atomic_read_u32(&StrataGlobal->tslsn_max_xid);

	if (TransactionIdIsNormal(commit_xid) && commit_xid >= new_max)
		new_max = commit_xid + 1;

	for (int i = 0; i < nsubxacts; i++)
	{
		if (TransactionIdIsNormal(subxacts[i]) && subxacts[i] >= new_max)
			new_max = subxacts[i] + 1;
	}

	pg_atomic_write_u32(&StrataGlobal->tslsn_max_xid, new_max);

	/* Build key and blob */
	key = StrataTsLsnEntryKey(commit_time, commit_lsn);
	tslsn_encode_xid(new_max, blob);

	/* Write to the open in-memory layer */
	layer = StrataGetOpenLayer();
	if (layer == NULL)
		return;

	LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
	StrataMemTablePut(layer, &key, commit_lsn,
						blob, TSLSN_BLOB_SIZE, true, false);
	LWLockRelease(&layer->lock);

	pg_atomic_fetch_add_u32(&StrataGlobal->tslsn_ingest_count, 1);
}


/* ----------------------------------------------------------------
 *	Lookup: floor search across all layers via Snapshot
 * ----------------------------------------------------------------
 */

bool
StrataTsLsnLookup(TimestampTz target_time,
				  XLogRecPtr *lsn_out,
				  TransactionId *next_xid_out)
{
	StrataKey			target_key;
	StrataSnapshot *snap;
	TsLsnFloorState		state;
	int					i;

	if (StrataGlobal == NULL || !StrataGlobal->enabled)
		return false;

	target_key = StrataTsLsnTargetKey(target_time);
	memset(&state, 0, sizeof(state));

	snap = StrataAcquireSnapshot();
	if (snap == NULL)
		return false;

	/* Search the open in-memory layer */
	if (snap->memtable != NULL)
	{
		StrataKey				cand_key;
		XLogRecPtr				cand_lsn;
		StrataMemTableEntry	cand_entry;

		LWLockAcquire(&snap->memtable->lock, LW_SHARED);
		if (StrataMemTableFloor(snap->memtable, &target_key,
								  &cand_key, &cand_lsn, &cand_entry) &&
			StrataKeyIsTsLsnKey(&cand_key) &&
			StrataMemTableEntryGetLen(cand_entry) == TSLSN_BLOB_SIZE)
		{
			char	buf[TSLSN_BLOB_SIZE];

			if (StrataMemTableReadData(snap->memtable,
										 StrataMemTableEntryGetPos(cand_entry),
										 TSLSN_BLOB_SIZE, buf) == 0)
				tslsn_accept_candidate(&state, &cand_key, buf, TSLSN_BLOB_SIZE);
		}
		LWLockRelease(&snap->memtable->lock);
	}

	/* Search frozen in-memory layers */
	for (i = snap->num_frozen - 1; i >= 0; i--)
	{
		StrataMemTable	   *flayer = snap->frozen_memtables[i];
		StrataKey				cand_key;
		XLogRecPtr				cand_lsn;
		StrataMemTableEntry	cand_entry;

		if (flayer == NULL)
			continue;

		LWLockAcquire(&flayer->lock, LW_SHARED);
		if (StrataMemTableFloor(flayer, &target_key,
								  &cand_key, &cand_lsn, &cand_entry) &&
			StrataKeyIsTsLsnKey(&cand_key) &&
			StrataMemTableEntryGetLen(cand_entry) == TSLSN_BLOB_SIZE)
		{
			char	buf[TSLSN_BLOB_SIZE];

			if (StrataMemTableReadData(flayer,
										 StrataMemTableEntryGetPos(cand_entry),
										 TSLSN_BLOB_SIZE, buf) == 0)
				tslsn_accept_candidate(&state, &cand_key, buf, TSLSN_BLOB_SIZE);
		}
		LWLockRelease(&flayer->lock);
	}

	/* Search L0 on-disk delta layers */
	for (i = 0; i < snap->num_l0; i++)
	{
		StrataLayerDesc		   *ld = &snap->l0_layers[i];
		StrataKey				cand_key;
		uint64					cand_valueref;
		StrataDeltaLayerReader	reader;

		/* Skip layers whose key range can't contain TSLSN keys */
		if (StrataKeyCmp(&ld->key_start, &target_key) > 0)
			continue;
		if (StrataKeyCmp(&ld->key_end, &TsLsnKeyMin) < 0)
			continue;

		if (StrataDeltaLayerReaderOpen(&reader, ld->filepath) != 0)
			continue;

		if (StrataDeltaLayerFloor(&reader, &target_key,
								  &cand_key, &cand_valueref))
		{
			char	buf[TSLSN_BLOB_SIZE];
			int		nread;

			nread = StrataDeltaLayerReadBlob(&reader,
											 StrataValueRefGetOffset(cand_valueref),
											 buf, TSLSN_BLOB_SIZE);
			tslsn_accept_candidate(&state, &cand_key, buf, nread);
		}

		StrataDeltaLayerReaderClose(&reader);
	}

	/* Search L1 on-disk delta layers */
	for (i = 0; i < snap->num_l1; i++)
	{
		StrataLayerDesc		   *ld = &snap->l1_layers[i];
		StrataKey				cand_key;
		uint64					cand_valueref;
		StrataDeltaLayerReader	reader;

		/* Skip layers whose key range can't contain TSLSN keys */
		if (StrataKeyCmp(&ld->key_start, &target_key) > 0)
			continue;
		if (StrataKeyCmp(&ld->key_end, &TsLsnKeyMin) < 0)
			continue;

		if (StrataDeltaLayerReaderOpen(&reader, ld->filepath) != 0)
			continue;

		if (StrataDeltaLayerFloor(&reader, &target_key,
								  &cand_key, &cand_valueref))
		{
			char	buf[TSLSN_BLOB_SIZE];
			int		nread;

			nread = StrataDeltaLayerReadBlob(&reader,
											 StrataValueRefGetOffset(cand_valueref),
											 buf, TSLSN_BLOB_SIZE);
			tslsn_accept_candidate(&state, &cand_key, buf, nread);
		}

		StrataDeltaLayerReaderClose(&reader);
	}

	StrataReleaseSnapshot(snap);

	if (state.found)
	{
		*lsn_out = state.best_lsn;
		*next_xid_out = state.best_xid;
	}
	return state.found;
}


/* ----------------------------------------------------------------
 *	Diagnostics
 * ----------------------------------------------------------------
 */

/*
 * StrataTsLsnIngestCount
 *		Number of ts-lsn entries ingested during this server instance.
 *
 * Returns 0 after crash recovery if all WAL was already flushed to
 * layers before the crash (no new commits to re-ingest).  Use
 * StrataTsLsnLookup() to check if entries exist in the layer store.
 */
int
StrataTsLsnIngestCount(void)
{
	if (StrataGlobal == NULL)
		return 0;
	return (int) pg_atomic_read_u32(&StrataGlobal->tslsn_ingest_count);
}


/* ----------------------------------------------------------------
 *	Observability
 * ----------------------------------------------------------------
 */

TransactionId
StrataTsLsnGetMaxXid(void)
{
	if (StrataGlobal == NULL)
		return FirstNormalTransactionId;
	return pg_atomic_read_u32(&StrataGlobal->tslsn_max_xid);
}


/* ----------------------------------------------------------------
 *	Startup: initialize max_xid from flushed layers
 * ----------------------------------------------------------------
 */

void
StrataTsLsnInitMaxXid(void)
{
	StrataKey			target_key;
	StrataFileMap	   *map;
	TsLsnFloorState		state;
	int					i;

	if (StrataGlobal == NULL || !StrataGlobal->enabled)
		return;

	/*
	 * Search flushed layers for the latest TSLSN entry.
	 * Use max possible timestamp as the target.
	 */
	target_key = StrataTsLsnTargetKey(DT_NOEND);
	memset(&state, 0, sizeof(state));

	map = &StrataGlobal->file_map;

	/* Search L0 layers */
	for (i = 0; i < map->num_l0; i++)
	{
		StrataLayerDesc		   *ld = &map->l0_layers[i];
		StrataKey				cand_key;
		uint64					cand_valueref;
		StrataDeltaLayerReader	reader;

		/* Skip layers that end before the TSLSN section */
		if (StrataKeyCmp(&ld->key_end, &TsLsnKeyMin) < 0)
			continue;

		if (StrataDeltaLayerReaderOpen(&reader, ld->filepath) != 0)
			continue;

		if (StrataDeltaLayerFloor(&reader, &target_key,
								  &cand_key, &cand_valueref))
		{
			char	buf[TSLSN_BLOB_SIZE];
			int		nread;

			nread = StrataDeltaLayerReadBlob(&reader,
											 StrataValueRefGetOffset(cand_valueref),
											 buf, TSLSN_BLOB_SIZE);
			tslsn_accept_candidate(&state, &cand_key, buf, nread);
		}

		StrataDeltaLayerReaderClose(&reader);
	}

	/* Search L1 layers */
	for (i = 0; i < map->num_l1; i++)
	{
		StrataLayerDesc		   *ld = &map->l1_layers[i];
		StrataKey				cand_key;
		uint64					cand_valueref;
		StrataDeltaLayerReader	reader;

		if (StrataKeyCmp(&ld->key_end, &TsLsnKeyMin) < 0)
			continue;

		if (StrataDeltaLayerReaderOpen(&reader, ld->filepath) != 0)
			continue;

		if (StrataDeltaLayerFloor(&reader, &target_key,
								  &cand_key, &cand_valueref))
		{
			char	buf[TSLSN_BLOB_SIZE];
			int		nread;

			nread = StrataDeltaLayerReadBlob(&reader,
											 StrataValueRefGetOffset(cand_valueref),
											 buf, TSLSN_BLOB_SIZE);
			tslsn_accept_candidate(&state, &cand_key, buf, nread);
		}

		StrataDeltaLayerReaderClose(&reader);
	}

	if (state.found)
	{
		pg_atomic_write_u32(&StrataGlobal->tslsn_max_xid, state.best_xid);
		elog(LOG, "strata: ts-lsn max_xid initialized from layers: %u",
			 pg_atomic_read_u32(&StrataGlobal->tslsn_max_xid));
	}
	else
		elog(LOG, "strata: ts-lsn max_xid initialized to default (no flushed entries)");
}
