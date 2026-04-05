/*-------------------------------------------------------------------------
 *
 * strata_walingest_common.c
 *	  Shared WAL ingest helpers for the Strata storage engine.
 *
 *	  Contains functions used by both the synchronous catch-up path
 *	  (strata_walingest.c) and the background ingest worker
 *	  (strata_ingest_worker.c).  Extracted per CR-08 to eliminate
 *	  duplicated code.
 *
 *	  Each caller provides its own:
 *	    - XLogReader read_page callback (sync reads all WAL,
 *	      async checks GetFlushRecPtr)
 *	    - Pool-full strategy (sync uses watermark + flush,
 *	      async uses freeze + rotate)
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_walingest_common.c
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
#include "access/visibilitymapdefs.h"
#include "catalog/storage_xlog.h"
#include "storage/bufpage.h"
#include "storage/strata/strata_global.h"
#include "storage/strata/strata_memtable.h"
#include "storage/strata/strata_key.h"
#include "storage/strata/strata_meta_ingest.h"
#include "storage/strata/strata_reconstruct.h"
#include "storage/strata/strata_redo.h"
#include "storage/strata/strata_relsize.h"
#include "storage/strata/strata_slru_ingest.h"
#include "storage/strata/strata_walingest_common.h"

/* ----------------------------------------------------------------
 *	XLogReader callback: segment close
 * ----------------------------------------------------------------
 */
void
StrataIngestSegmentClose(XLogReaderState *reader)
{
	StrataIngestReaderPrivate *priv =
		(StrataIngestReaderPrivate *) reader->private_data;

	if (priv->seg_fd >= 0)
	{
		close(priv->seg_fd);
		priv->seg_fd = -1;
	}
}

/* ----------------------------------------------------------------
 *	Raw record accessor
 * ----------------------------------------------------------------
 */

/*
 * StrataIngestGetRawRecord
 *		Get a pointer to the raw (on-disk format) XLogRecord bytes.
 *
 * PG18's XLogReadRecord returns &decoded->header, which is just the
 * header struct inside the DecodedXLogRecord, NOT the contiguous raw
 * record.  The actual raw bytes are in readRecordBuf (if the record
 * spanned pages) or readBuf (if it fit in one page).
 */
const char *
StrataIngestGetRawRecord(XLogReaderState *reader)
{
	uint32		page_offset;
	uint32		tot_len;

	tot_len = reader->record->header.xl_tot_len;
	page_offset = reader->ReadRecPtr % XLOG_BLCKSZ;

	/*
	 * If the record fits within the current page, the raw bytes are in
	 * readBuf at the page offset.  Otherwise they were assembled into
	 * readRecordBuf.
	 *
	 * Must match XLogDecodeNextRecord's assembly condition exactly:
	 *   assembled = (total_len > XLOG_BLCKSZ - page_offset)
	 */
	if (page_offset + tot_len <= XLOG_BLCKSZ)
		return reader->readBuf + page_offset;
	else
		return reader->readRecordBuf;
}

/* ----------------------------------------------------------------
 *	Relsize update
 * ----------------------------------------------------------------
 */

/*
 * StrataIngestUpdateRelSize
 *		Ensure nblocks >= blknum + 1 for the given relation.
 *
 * Ensure nblocks >= blknum + 1 for the given relation fork.
 *
 * The IN-MEMORY LAYER value drives the write decision.
 *
 * Two-level fallback (always outside critical section):
 *   1. Check in-memory layer (fast path: our own recent writes)
 *   2. Full layer search via StrataReconstructPage (definitive)
 *
 * Caller must hold the in-memory layer's exclusive lock.
 */
void
StrataIngestUpdateRelSize(StrataMemTable *layer,
						  RelFileLocator rlocator,
						  ForkNumber forknum,
						  BlockNumber blknum,
						  XLogRecPtr lsn)
{
	StrataKey				size_key;
	StrataMemTableEntry	size_entry;
	BlockNumber				cur_nblocks = 0;
	BlockNumber				new_nblocks = blknum + 1;
	char					nbuf[STRATA_NBLOCKS_LEN];

	size_key = StrataRelSizeKey(rlocator.spcOid, rlocator.dbOid,
								rlocator.relNumber, forknum);

	/* Check current nblocks from in-memory layer */
	if (StrataMemTableGet(layer, &size_key, lsn, &size_entry))
	{
		uint32	len = StrataMemTableEntryGetLen(size_entry);
		uint64	pos = StrataMemTableEntryGetPos(size_entry);

		if (len >= STRATA_NBLOCKS_LEN)
		{
			char	buf[STRATA_NBLOCKS_LEN];

			if (StrataMemTableReadData(layer, pos,
										  STRATA_NBLOCKS_LEN, buf) == 0)
				cur_nblocks = StrataDecodeNblocks(buf);
		}

		if (new_nblocks <= cur_nblocks)
			return;				/* already up to date */

		/* Extension needed; fall through to write */
	}
	else
	{
		/*
		 * Not in the in-memory layer (common after a flush or at the
		 * start of catch-up).  Do a full layer search.
		 *
		 * Release the layer lock; StrataReconstructPage reads layers
		 * with LW_SHARED which would deadlock with LW_EXCLUSIVE.
		 */
		char			rbuf[BLCKSZ];
		StrataRedoContext ctx;

		LWLockRelease(&layer->lock);

		ctx.spcOid = rlocator.spcOid;
		ctx.dbOid = rlocator.dbOid;
		ctx.relNumber = rlocator.relNumber;
		ctx.forknum = forknum;
		ctx.blkno = STRATA_REL_SIZE_SENTINEL;
		ctx.request_lsn = lsn;

		if (StrataReconstructPage(&size_key,
								   lsn, rbuf, StrataRedoApply, &ctx))
			cur_nblocks = StrataDecodeNblocks(rbuf);

		LWLockAcquire(&layer->lock, LW_EXCLUSIVE);

		/* Fall through to write max(cur_nblocks, new_nblocks) */
	}

	/*
	 * Write max(cur_nblocks, new_nblocks) to in-memory layer.
	 */
	{
		BlockNumber write_nblocks = Max(cur_nblocks, new_nblocks);
		StrataEncodeNblocks(write_nblocks, nbuf);
		if (StrataMemTablePut(layer, &size_key, lsn,
							  nbuf, STRATA_NBLOCKS_LEN, true, false) != 0)
			elog(ERROR, "strata ingest: pool exhausted in StrataIngestUpdateRelSize");
	}
}

/* ----------------------------------------------------------------
 *	SMGR ingest handlers
 * ----------------------------------------------------------------
 */

/*
 * StrataIngestSmgrCreate
 *		Handle XLOG_SMGR_CREATE: write StrataRelSizeKey(nblocks=0)
 *		and RelDir delta for the new relation fork.
 *
 * data/len: contiguous xl_smgr_create bytes.
 */
void
StrataIngestSmgrCreate(XLogRecPtr lsn, const char *data, uint32 len)
{
	xl_smgr_create		xlrec;
	StrataKey			size_key;
	char				nbuf[STRATA_NBLOCKS_LEN];
	StrataMemTable   *layer;

	if (len < sizeof(xl_smgr_create))
		return;

	memcpy(&xlrec, data, sizeof(xl_smgr_create));

	size_key = StrataRelSizeKey(xlrec.rlocator.spcOid,
								xlrec.rlocator.dbOid,
								xlrec.rlocator.relNumber,
								xlrec.forkNum);
	StrataEncodeNblocks(0, nbuf);

	layer = StrataGetOpenLayer();
	if (layer == NULL)
		return;

	LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
	if (StrataMemTablePut(layer, &size_key, lsn,
						  nbuf, STRATA_NBLOCKS_LEN, true, false) != 0)
		elog(ERROR, "strata ingest: pool exhausted in StrataIngestSmgrCreate");

	/* RelDir delta: track (relNode, forkNum) in the database directory */
	StrataIngestRelDirDelta(layer, lsn,
							xlrec.rlocator.spcOid,
							xlrec.rlocator.dbOid,
							xlrec.rlocator.relNumber,
							xlrec.forkNum,
							STRATA_DIR_TAG_ADD);

	LWLockRelease(&layer->lock);
}

/*
 * StrataIngestSmgrTruncate
 *		Handle XLOG_SMGR_TRUNCATE: update StrataRelSizeKey for each
 *		truncated fork.
 *
 * data/len: contiguous xl_smgr_truncate bytes.
 */
void
StrataIngestSmgrTruncate(XLogRecPtr lsn, const char *data, uint32 len)
{
	xl_smgr_truncate	xlrec;
	StrataKey			size_key;
	char				nbuf[STRATA_NBLOCKS_LEN];
	StrataMemTable   *layer;

	if (len < sizeof(xl_smgr_truncate))
		return;

	memcpy(&xlrec, data, sizeof(xl_smgr_truncate));

	layer = StrataGetOpenLayer();
	if (layer == NULL)
		return;

	LWLockAcquire(&layer->lock, LW_EXCLUSIVE);

	if (xlrec.flags & SMGR_TRUNCATE_HEAP)
	{
		size_key = StrataRelSizeKey(xlrec.rlocator.spcOid,
									xlrec.rlocator.dbOid,
									xlrec.rlocator.relNumber,
									MAIN_FORKNUM);
		StrataEncodeNblocks(xlrec.blkno, nbuf);
		if (StrataMemTablePut(layer, &size_key, lsn,
							  nbuf, STRATA_NBLOCKS_LEN, true, false) != 0)
			elog(ERROR, "strata ingest: pool exhausted in StrataIngestSmgrTruncate");
	}
	if (xlrec.flags & SMGR_TRUNCATE_FSM)
	{
		/*
		 * FSM nblocks: the FSM uses a multi-level tree layout (see
		 * freespace.c fsm_logical_to_physical) that makes the correct
		 * block count impossible to compute without duplicating FSM
		 * internals.  Skip the update; the pre-truncation nblocks
		 * (from StrataIngestUpdateRelSize) stays in the layer store.
		 * This is an overestimate, but FSM is never accessed in TT
		 * read-only mode, so the impact is limited to
		 * pg_relation_size(rel, 'fsm') in TT mode returning a stale
		 * value.
		 *
		 * PG's smgr_redo calls FreeSpaceMapPrepareTruncateRel() to
		 * get the correct FSM nblocks and then smgrtruncate(), which
		 * updates the runtime relsize cache via strata_truncate().
		 * So normal-mode nblocks is always correct.
		 */
	}
	if (xlrec.flags & SMGR_TRUNCATE_VM)
	{
		/*
		 * VM nblocks: each VM page covers HEAPBLOCKS_PER_PAGE heap
		 * blocks (2 bits per heap block).  Compute the correct nblocks
		 * for the VM fork from the heap's new size.
		 */
#define STRATA_VM_MAPSIZE		(BLCKSZ - MAXALIGN(SizeOfPageHeaderData))
#define STRATA_VM_HEAPBLKS_PER_BYTE		(BITS_PER_BYTE / BITS_PER_HEAPBLOCK)
#define STRATA_VM_HEAPBLKS_PER_PAGE		(STRATA_VM_MAPSIZE * STRATA_VM_HEAPBLKS_PER_BYTE)

		BlockNumber vm_nblocks;

		if (xlrec.blkno == 0)
			vm_nblocks = 0;
		else
			vm_nblocks = (xlrec.blkno - 1) / STRATA_VM_HEAPBLKS_PER_PAGE + 1;

		size_key = StrataRelSizeKey(xlrec.rlocator.spcOid,
									xlrec.rlocator.dbOid,
									xlrec.rlocator.relNumber,
									VISIBILITYMAP_FORKNUM);
		StrataEncodeNblocks(vm_nblocks, nbuf);
		if (StrataMemTablePut(layer, &size_key, lsn,
							  nbuf, STRATA_NBLOCKS_LEN, true, false) != 0)
			elog(ERROR, "strata ingest: pool exhausted in StrataIngestSmgrTruncate");
	}

	LWLockRelease(&layer->lock);
}

/* ----------------------------------------------------------------
 *	Record-level rmgr dispatch
 * ----------------------------------------------------------------
 */

/*
 * StrataIngestDispatchRecord
 *		Dispatch a single WAL record to the appropriate rmgr handler.
 *
 * Per-block data (FPI + delta) is handled by the caller's own loop
 * (different pool-full strategies).  This function handles only the
 * record-level metadata: SMGR create/truncate, CLOG, XACT, MULTIXACT,
 * checkpoint, relmap, DBASE, replorigin.
 */
void
StrataIngestDispatchRecord(XLogReaderState *reader, XLogRecPtr lsn)
{
	RmgrId			rmid = XLogRecGetRmid(reader);
	uint8			info = XLogRecGetInfo(reader);
	const char	   *rec_data = (const char *) XLogRecGetData(reader);
	uint32			rec_len = XLogRecGetDataLen(reader);
	uint8			subinfo = info & ~XLR_INFO_MASK;
	TransactionId	rec_xid = XLogRecGetXid(reader);

	switch (rmid)
	{
		case RM_SMGR_ID:
			if (subinfo == XLOG_SMGR_CREATE)
				StrataIngestSmgrCreate(lsn, rec_data, rec_len);
			else if (subinfo == XLOG_SMGR_TRUNCATE)
				StrataIngestSmgrTruncate(lsn, rec_data, rec_len);
			break;

		case RM_CLOG_ID:
			StrataIngestClogRecord(lsn, subinfo, rec_data, rec_len);
			break;

		case RM_XACT_ID:
			StrataIngestXactRecord(lsn, info, rec_xid,
								   rec_data, rec_len);
			break;

		case RM_MULTIXACT_ID:
			StrataIngestMultixactRecord(lsn, subinfo,
										rec_data, rec_len);
			break;

		case RM_XLOG_ID:
			StrataIngestXlogRecord(lsn, subinfo, rec_data, rec_len);
			break;

		case RM_RELMAP_ID:
			StrataIngestRelmapRecord(lsn, subinfo, rec_data, rec_len);
			break;

		case RM_DBASE_ID:
			StrataIngestDbaseRecord(lsn, subinfo, rec_data, rec_len);
			break;

		case RM_REPLORIGIN_ID:
			StrataIngestReploriginRecord(lsn, subinfo,
										 rec_data, rec_len);
			break;

		/*
		 * [Zhao] RM_TBLSPC_ID: not needed.  Tablespace existence is in
		 * pg_tablespace catalog (captured via per-block WAL pass).  DbDir
		 * already tracks (spc_oid, db_oid) pairs.  Not needed.
		 *
		 * [Zhao] RM_COMMIT_TS_ID: deferred.  pg_commit_ts SLRU stores
		 * xid->(timestamp, nodeid), optional (track_commit_timestamp
		 * GUC), never read by normal queries.  Not needed for Time Travel.
		 *
		 * [Zhao] TODO: Unhandled rmgrs (GIN, GiST, Hash, BRIN, SP-GiST,
		 * etc.) silently skipped.  Page data is captured by the per-block
		 * pass (FPI or raw delta), but delta replay requires redo support
		 * per AM; only heap + btree implemented.
		 */

		default:
			break;
	}
}
