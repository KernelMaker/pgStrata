/*-------------------------------------------------------------------------
 *
 * strata_slru_ingest.c
 *	  SLRU ingest (clog + multixact) for the Strata storage engine.
 *
 *	  Captures CLOG and MultiXact WAL records as custom delta blobs in
 *	  the in-memory layer.  Provides a reconstruction callback to replay
 *	  deltas for test verification.
 *
 *	  All ingest functions accept contiguous data buffers (not XLogRecData
 *	  chains) so they work identically from both the synchronous catch-up
 *	  path and the background ingest worker.  All writes use
 *	  StrataMemTablePut (shmem pool), safe inside critical sections.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_slru_ingest.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <dirent.h>
#include <sys/stat.h>
#include <unistd.h>

#include "access/clog.h"
#include "access/multixact.h"
#include "access/xact.h"
#include "storage/strata/strata_global.h"
#include "storage/strata/strata_key.h"
#include "storage/strata/strata_memtable.h"
#include "storage/strata/strata_filemap.h"
#include "storage/strata/strata_reconstruct.h"
#include "storage/strata/strata_slru_ingest.h"
#include "storage/strata/strata_tslsn.h"
#include "storage/strata/strata_meta_ingest.h"


/* ----------------------------------------------------------------
 *	CLOG ingest
 * ----------------------------------------------------------------
 */

/*
 * StrataIngestClogRecord
 *		Dispatch RM_CLOG_ID WAL records.
 */
void
StrataIngestClogRecord(XLogRecPtr lsn, uint8 info,
					   const char *data, uint32 len)
{
	StrataMemTable   *layer;

	switch (info)
	{
		case CLOG_ZEROPAGE:
		{
			int64		pageno;
			uint32		segno;
			uint32		segoff;
			StrataKey	key;
			char		zerobuf[BLCKSZ];

			if (len < sizeof(int64))
				return;
			memcpy(&pageno, data, sizeof(int64));

			segno = StrataClogPageToSeg(pageno);
			segoff = StrataClogPageToSegOff(pageno);

			key = StrataSlruBlockKey(STRATA_SLRU_CLOG, segno, segoff);

			memset(zerobuf, 0, BLCKSZ);

			layer = StrataGetOpenLayer();
			if (layer == NULL)
				return;
			LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
			if (StrataMemTablePut(layer, &key, lsn, zerobuf, BLCKSZ, true, true) != 0)
				elog(ERROR, "strata ingest: pool exhausted in StrataIngestClogRecord");
			LWLockRelease(&layer->lock);
			break;
		}

		case CLOG_TRUNCATE:
		{
			/*
			 * CLOG truncation: record the truncation point.
			 * We don't need to remove old entries (GC handles that).
			 * Just note: the segment size key could be updated here
			 * if we tracked segment existence, but Phase 3 defers
			 * SLRU directory tracking (see design doc §3.1 tradeoff).
			 */
			break;
		}

		default:
			break;
	}
}

/*
 * StrataIngestClogSetStatus
 *		Write clog bit-change deltas grouped by page.
 *
 * For each unique clog page touched by (xid + subxacts), writes one
 * delta blob containing all xids on that page.
 *
 * Delta format: {tag(1), nxids(4 BE), xids[](4 BE each)}
 *
 * Iterates the virtual [xid, subxacts[0..n-1]] array directly, grouping
 * by CLOG page and writing exactly ONE delta blob per page.  This avoids
 * producing multiple entries at the same (key, lsn), which would be
 * collapsed to a single entry during flush dedup, losing xids.
 *
 * A single XACT_COMMIT can have ~800 subxacts (64KB WAL record limit).
 * Subtransaction xids are sequential, so they usually all land on one
 * CLOG page (~32K xids per page).  If subxacts span multiple pages, the
 * outer loop naturally produces one blob per page with a different key,
 * so no (key, lsn) collision.  Blob is palloc'd since it can exceed the
 * old 256-xid stack buffer limit.
 *
 * [Zhao] BUG (DONE): Truncates at 256 xids; subxacts beyond index 255 are
 * silently dropped.  Their CLOG bits stay as "in-progress" instead of
 * committed/aborted.  Transactions can have ~800 subxacts.
 * [Zhao] Fixed: iterate the full virtual array directly (no chunking).
 * Group all xids by CLOG page, write one blob per page.
 */

/* Helper: get i-th xid from the virtual [xid, subxacts[0..n-1]] array */
static inline TransactionId
clog_get_xid(TransactionId top_xid, TransactionId *subxacts, int idx)
{
	return (idx == 0) ? top_xid : subxacts[idx - 1];
}

void
StrataIngestClogSetStatus(XLogRecPtr lsn,
						  TransactionId xid,
						  int nsubxacts,
						  TransactionId *subxacts,
						  bool committed)
{
	int				total_xids = 1 + nsubxacts;
	int				batch_start = 0;
	StrataMemTable *layer;

	/*
	 * Assert subxacts are in ascending XID order.  PG guarantees this
	 * (childXids stored "in XID order", used with binary search in
	 * TransactionIdIsCurrentTransactionId).  Our page-grouping logic
	 * depends on it: same-page xids must be contiguous so we produce
	 * exactly one blob per page per (key, lsn).
	 */
#ifdef USE_ASSERT_CHECKING
	{
		int		k;

		for (k = 1; k < nsubxacts; k++)
			Assert(subxacts[k] > subxacts[k - 1]);
	}
#endif

	layer = StrataGetOpenLayer();
	if (layer == NULL)
		return;

	LWLockAcquire(&layer->lock, LW_EXCLUSIVE);

	/*
	 * Group xids by CLOG page in a single pass over the full virtual
	 * array.  Xids are sorted (top xid < subxacts, subxacts sequential),
	 * so same-page runs are contiguous.
	 */
	while (batch_start < total_xids)
	{
		TransactionId first_xid = clog_get_xid(xid, subxacts, batch_start);
		int64		cur_page = StrataXidToClogPage(first_xid);
		int			batch_end = batch_start + 1;
		int			page_count;
		uint32		segno, segoff;
		StrataKey	key;
		uint8		tag;
		uint32		nxids_be;
		int			blob_len;
		char	   *blob;
		int			pos;
		int			j;

		/* Find ALL xids on the same page (no 256-xid boundary) */
		while (batch_end < total_xids &&
			   StrataXidToClogPage(clog_get_xid(xid, subxacts, batch_end))
			   == cur_page)
			batch_end++;

		page_count = batch_end - batch_start;

		segno = StrataClogPageToSeg(cur_page);
		segoff = StrataClogPageToSegOff(cur_page);
		key = StrataSlruBlockKey(STRATA_SLRU_CLOG, segno, segoff);

		/* Build delta blob: tag(1) + nxids(4 BE) + xids[](4 BE each) */
		tag = committed ? STRATA_SLRU_TAG_CLOG_SET_COMMITTED
						: STRATA_SLRU_TAG_CLOG_SET_ABORTED;

		blob_len = 1 + 4 + page_count * 4;
		blob = palloc(blob_len);

		pos = 0;
		blob[pos++] = (char) tag;

		nxids_be = pg_hton32((uint32) page_count);
		memcpy(&blob[pos], &nxids_be, 4);
		pos += 4;

		for (j = batch_start; j < batch_end; j++)
		{
			uint32 xid_be = pg_hton32(clog_get_xid(xid, subxacts, j));
			memcpy(&blob[pos], &xid_be, 4);
			pos += 4;
		}

		if (StrataMemTablePut(layer, &key, lsn, blob, blob_len, false, false) != 0)
			elog(ERROR, "strata ingest: pool exhausted in StrataIngestClogSetStatus");
		pfree(blob);

		batch_start = batch_end;
	}

	LWLockRelease(&layer->lock);
}


/* ----------------------------------------------------------------
 *	XACT record dispatch (commit/abort → clog bits + twophase)
 * ----------------------------------------------------------------
 */

void
StrataIngestXactRecord(XLogRecPtr lsn, uint8 info,
					   TransactionId xl_xid,
					   const char *data, uint32 len)
{
	uint8	xact_info = info & XLOG_XACT_OPMASK;

	switch (xact_info)
	{
		case XLOG_XACT_COMMIT:
		case XLOG_XACT_COMMIT_PREPARED:
		{
			xl_xact_parsed_commit parsed;
			TransactionId commit_xid;

			ParseCommitRecord(info, (xl_xact_commit *) data, &parsed);

			/*
			 * For COMMIT_PREPARED, the actual xid is in
			 * parsed.twophase_xid (the original PREPARE xid),
			 * not xl_xid (which is the committer's xid).
			 */
			commit_xid = xl_xid;
			if (xact_info == XLOG_XACT_COMMIT_PREPARED &&
				TransactionIdIsValid(parsed.twophase_xid))
				commit_xid = parsed.twophase_xid;

			/* CLOG: mark xid + subxacts as committed */
			if (TransactionIdIsValid(commit_xid))
				StrataIngestClogSetStatus(lsn, commit_xid,
										  parsed.nsubxacts,
										  parsed.subxacts,
										  true);

			/* Timestamp-to-LSN index: record this commit for Time Travel */
			StrataTsLsnIngest(parsed.xact_time, lsn,
							  commit_xid,
							  parsed.nsubxacts, parsed.subxacts);

			/* Two-phase: remove prepared state on COMMIT_PREPARED */
			if (xact_info == XLOG_XACT_COMMIT_PREPARED &&
				TransactionIdIsValid(parsed.twophase_xid))
				StrataIngestTwoPhaseRemove(lsn, parsed.twophase_xid);

			break;
		}

		case XLOG_XACT_ABORT:
		case XLOG_XACT_ABORT_PREPARED:
		{
			xl_xact_parsed_abort parsed;
			TransactionId abort_xid;

			ParseAbortRecord(info, (xl_xact_abort *) data, &parsed);

			abort_xid = xl_xid;
			if (xact_info == XLOG_XACT_ABORT_PREPARED &&
				TransactionIdIsValid(parsed.twophase_xid))
				abort_xid = parsed.twophase_xid;

			/* CLOG: mark xid + subxacts as aborted */
			if (TransactionIdIsValid(abort_xid))
				StrataIngestClogSetStatus(lsn, abort_xid,
										  parsed.nsubxacts,
										  parsed.subxacts,
										  false);

			/* Two-phase: remove prepared state on ABORT_PREPARED */
			if (xact_info == XLOG_XACT_ABORT_PREPARED &&
				TransactionIdIsValid(parsed.twophase_xid))
				StrataIngestTwoPhaseRemove(lsn, parsed.twophase_xid);

			break;
		}

		case XLOG_XACT_PREPARE:
		{
			/*
			 * Store prepared transaction state file.
			 * The WAL record maindata IS the prepared state file.
			 */
			xl_xact_prepare *xlrec = (xl_xact_prepare *) data;

			if (len >= sizeof(xl_xact_prepare) &&
				TransactionIdIsValid(xlrec->xid))
				StrataIngestTwoPhasePrepare(lsn, xlrec->xid, data, len);
			break;
		}

		default:
			/* XLOG_XACT_ASSIGNMENT, XLOG_XACT_INVALIDATIONS -- no ingest */
			break;
	}
}


/* ----------------------------------------------------------------
 *	Multixact ingest
 * ----------------------------------------------------------------
 */

void
StrataIngestMultixactRecord(XLogRecPtr lsn, uint8 info,
							const char *data, uint32 len)
{
	StrataMemTable   *layer;

	switch (info)
	{
		case XLOG_MULTIXACT_ZERO_OFF_PAGE:
		{
			int64		pageno;
			uint32		segno, segoff;
			StrataKey	key;
			char		zerobuf[BLCKSZ];

			if (len < sizeof(int64))
				return;
			memcpy(&pageno, data, sizeof(int64));

			segno = StrataMxOffPageToSeg(pageno);
			segoff = StrataMxOffPageToSegOff(pageno);
			key = StrataSlruBlockKey(STRATA_SLRU_MULTIXACT_OFFSETS,
									 segno, segoff);

			memset(zerobuf, 0, BLCKSZ);

			layer = StrataGetOpenLayer();
			if (layer == NULL)
				return;
			LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
			if (StrataMemTablePut(layer, &key, lsn, zerobuf, BLCKSZ, true, true) != 0)
				elog(ERROR, "strata ingest: pool exhausted in StrataIngestMultixactRecord");
			LWLockRelease(&layer->lock);
			break;
		}

		case XLOG_MULTIXACT_ZERO_MEM_PAGE:
		{
			int64		pageno;
			uint32		segno, segoff;
			StrataKey	key;
			char		zerobuf[BLCKSZ];

			if (len < sizeof(int64))
				return;
			memcpy(&pageno, data, sizeof(int64));

			segno = StrataMxMemPageToSeg(pageno);
			segoff = StrataMxMemPageToSegOff(pageno);
			key = StrataSlruBlockKey(STRATA_SLRU_MULTIXACT_MEMBERS,
									 segno, segoff);

			memset(zerobuf, 0, BLCKSZ);

			layer = StrataGetOpenLayer();
			if (layer == NULL)
				return;
			LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
			if (StrataMemTablePut(layer, &key, lsn, zerobuf, BLCKSZ, true, true) != 0)
				elog(ERROR, "strata ingest: pool exhausted in StrataIngestMultixactRecord");
			LWLockRelease(&layer->lock);
			break;
		}

		case XLOG_MULTIXACT_CREATE_ID:
		{
			xl_multixact_create *xlrec;
			MultiXactId		mid;
			MultiXactOffset	moff;
			int32			nmembers;
			int64			off_pageno;
			uint32			off_segno, off_segoff;
			StrataKey		key;
			static char		mxmem_blob[9 + STRATA_MX_MEMBERS_PER_PAGE * 8];

			if (len < SizeOfMultiXactCreate)
				return;
			xlrec = (xl_multixact_create *) data;
			mid = xlrec->mid;
			moff = xlrec->moff;
			nmembers = xlrec->nmembers;

			/*
			 * Offset entry: write delta to the offset page.
			 * Delta: {tag(1), mid(4 BE), moff(4 BE)}
			 *
			 * We store only offsets[mid] = moff.  PG also
			 * writes offsets[mid+1] (sentinel for member-count lookup)
			 * via RecordNewMultiXact and offsets[nextMXact] via
			 * TrimMultiXact at startup; neither is WAL-logged.
			 *
			 * For the latest multixact, the checkpoint's nextMultiXid /
			 * nextOffset provides the boundary (PG's GetMultiXactIdMembers
			 * already handles this as "corner case 1").  For older
			 * multixacts, the NEXT CREATE_ID record supplies offsets[mid+1]
			 * as that record's primary entry.
			 */
			off_pageno = StrataMxOffPage(mid);
			off_segno = StrataMxOffPageToSeg(off_pageno);
			off_segoff = StrataMxOffPageToSegOff(off_pageno);
			key = StrataSlruBlockKey(STRATA_SLRU_MULTIXACT_OFFSETS,
									 off_segno, off_segoff);

			{
				char	blob[9];
				uint32	tmp;

				blob[0] = STRATA_SLRU_TAG_MXOFF_CREATE;
				tmp = pg_hton32(mid);
				memcpy(&blob[1], &tmp, 4);
				tmp = pg_hton32(moff);
				memcpy(&blob[5], &tmp, 4);

				layer = StrataGetOpenLayer();
				if (layer == NULL)
					return;
				LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
				if (StrataMemTablePut(layer, &key, lsn, blob, 9, false, false) != 0)
					elog(ERROR, "strata ingest: pool exhausted in StrataIngestMultixactRecord");
			}

			/*
			 * Member entries: write delta to the member page(s).
			 * Delta: {tag(1), moff(4 BE), nmembers(4 BE),
			 *         members[](xid(4 BE) + status(4 BE) each)}
			 *
			 * Members may span pages. Group by page.
			 */
			if (nmembers > 0 &&
				len >= SizeOfMultiXactCreate +
					   nmembers * sizeof(MultiXactMember))
			{
				int		mem_start = 0;

				while (mem_start < nmembers)
				{
					MultiXactOffset	cur_moff = moff + mem_start;
					int64			mem_pageno = StrataMxMemPage(cur_moff);
					int				mem_end = mem_start + 1;
					uint32			mem_segno, mem_segoff;
					StrataKey		mem_key;
					int				blob_len;
					int				pos;
					int				j;
					uint32			tmp;

					/* Find all members on the same page */
					while (mem_end < nmembers &&
						   StrataMxMemPage(moff + mem_end) == mem_pageno)
						mem_end++;

					mem_segno = StrataMxMemPageToSeg(mem_pageno);
					mem_segoff = StrataMxMemPageToSegOff(mem_pageno);
					mem_key = StrataSlruBlockKey(
						STRATA_SLRU_MULTIXACT_MEMBERS,
						mem_segno, mem_segoff);

					pos = 0;
					mxmem_blob[pos++] = STRATA_SLRU_TAG_MXMEM_CREATE;
					tmp = pg_hton32(cur_moff);
					memcpy(&mxmem_blob[pos], &tmp, 4);
					pos += 4;
					tmp = pg_hton32((uint32)(mem_end - mem_start));
					memcpy(&mxmem_blob[pos], &tmp, 4);
					pos += 4;

					for (j = mem_start; j < mem_end; j++)
					{
						MultiXactMember *m = &xlrec->members[j];
						tmp = pg_hton32(m->xid);
						memcpy(&mxmem_blob[pos], &tmp, 4);
						pos += 4;
						tmp = pg_hton32((uint32) m->status);
						memcpy(&mxmem_blob[pos], &tmp, 4);
						pos += 4;
					}
					blob_len = pos;

					if (StrataMemTablePut(layer, &mem_key, lsn,
										mxmem_blob, blob_len, false, false) != 0)
						elog(ERROR, "strata ingest: pool exhausted in StrataIngestMultixactRecord");

					mem_start = mem_end;
				}
			}

			LWLockRelease(&layer->lock);
			break;
		}

		case XLOG_MULTIXACT_TRUNCATE_ID:
		{
			/*
			 * Multixact truncation: similar to CLOG truncation.
			 * Phase 3 doesn't track SLRU directories, so nothing to do
			 * beyond acknowledging the record. GC handles cleanup.
			 */
			break;
		}

		default:
			break;
	}
}


/* ----------------------------------------------------------------
 *	SLRU reconstruction callback
 * ----------------------------------------------------------------
 */

/*
 * StrataSlruRedoApply
 *		Apply a single SLRU delta blob to a page buffer.
 *
 * Dispatches based on the tag byte to apply the appropriate changes.
 * Returns 0 on success, -1 on error.
 *
 * [Zhao] TODO (DONE): Phase 4 added SLRU read hooks in strata_timetravel.c.
 * This function is now called at runtime for TT-mode CLOG/multixact reads.
 * Originally: only called from startup seeding check and test extension.
 */
int
StrataSlruRedoApply(char *page,
					const char *data, uint32 len,
					XLogRecPtr lsn,
					void *arg)
{
	uint8	tag;

	if (len < 1)
		return -1;

	tag = (uint8) data[0];

	switch (tag)
	{
		case STRATA_SLRU_TAG_CLOG_SET_COMMITTED:
		case STRATA_SLRU_TAG_CLOG_SET_ABORTED:
		{
			uint32	nxids;
			int		i;
			uint8	status;

			if (len < 5)
				return -1;

			memcpy(&nxids, &data[1], 4);
			nxids = pg_ntoh32(nxids);

			if (len < 5 + nxids * 4)
				return -1;

			status = (tag == STRATA_SLRU_TAG_CLOG_SET_COMMITTED)
				? TRANSACTION_STATUS_COMMITTED
				: TRANSACTION_STATUS_ABORTED;

			for (i = 0; i < (int) nxids; i++)
			{
				TransactionId	xid;
				int				byteno, bshift;
				char		   *byteptr;

				memcpy(&xid, &data[5 + i * 4], 4);
				xid = pg_ntoh32(xid);

				byteno = StrataXidToClogByte(xid);
				bshift = StrataXidToClogBIndex(xid) *
						 STRATA_CLOG_BITS_PER_XACT;

				byteptr = page + byteno;
				*byteptr = (*byteptr & ~(((1 << STRATA_CLOG_BITS_PER_XACT) - 1)
										 << bshift))
						   | (status << bshift);
			}
			return 0;
		}

		case STRATA_SLRU_TAG_MXOFF_CREATE:
		{
			MultiXactId		mid;
			MultiXactOffset	moff;
			int				entryno;
			MultiXactOffset *page_offsets;

			if (len < 9)
				return -1;

			memcpy(&mid, &data[1], 4);
			mid = pg_ntoh32(mid);
			memcpy(&moff, &data[5], 4);
			moff = pg_ntoh32(moff);

			entryno = StrataMxOffEntry(mid);
			page_offsets = (MultiXactOffset *) page;
			page_offsets[entryno] = moff;
			return 0;
		}

		case STRATA_SLRU_TAG_MXMEM_CREATE:
		{
			MultiXactOffset	moff;
			uint32			nmembers;
			int				i;

			if (len < 9)
				return -1;

			memcpy(&moff, &data[1], 4);
			moff = pg_ntoh32(moff);
			memcpy(&nmembers, &data[5], 4);
			nmembers = pg_ntoh32(nmembers);

			if (len < 9 + nmembers * 8)
				return -1;

			/*
			 * Write member entries at computed positions within page.
			 *
			 * Members SLRU layout (from multixact.c):
			 * Groups of 4 members. Each group = 4 flag bytes + 4 xids.
			 * Group size = 4 + 4*4 = 20 bytes.
			 */
			for (i = 0; i < (int) nmembers; i++)
			{
				MultiXactOffset	cur_moff = moff + i;
				int				group_idx = (cur_moff % STRATA_MX_MEMBERS_PER_PAGE) /
										   STRATA_MX_MEMBERS_PER_GROUP;
				int				member_in_group = (cur_moff % STRATA_MX_MEMBERS_PER_PAGE) %
												 STRATA_MX_MEMBERS_PER_GROUP;
				int				group_offset = group_idx * STRATA_MX_MEMBER_GROUP_SIZE;
				char		   *flag_base = page + group_offset;
				TransactionId  *xid_base;
				TransactionId	member_xid;
				uint32			member_status;

				memcpy(&member_xid, &data[9 + i * 8], 4);
				member_xid = pg_ntoh32(member_xid);
				memcpy(&member_status, &data[9 + i * 8 + 4], 4);
				member_status = pg_ntoh32(member_status);

				/* Set flag byte for this member within the group */
				flag_base[member_in_group] = (char)(member_status & 0xFF);

				/* Set xid */
				xid_base = (TransactionId *)(flag_base + 4);
				xid_base[member_in_group] = member_xid;
			}
			return 0;
		}

		default:
			return -1;
	}
}


/* ----------------------------------------------------------------
 *	SLRU runtime read from layers (Time Travel)
 * ----------------------------------------------------------------
 */

#include "access/slru.h"
#include "storage/strata/strata_timetravel.h"

/*
 * StrataSlruReadPage
 *		Read an SLRU page from strata layers at the Time Travel target LSN.
 *
 * Maps ctl->Dir to the strata SLRU kind, builds the key, and
 * reconstructs the page using StrataSlruRedoApply.
 */
bool
StrataSlruReadPage(SlruCtl ctl, int64 pageno, char *buffer)
{
	int			slruKind;
	int64		segno;
	BlockNumber	blkno;
	StrataKey	key;
	XLogRecPtr	lsn;

	if (StrataGetOpenLayer() == NULL)
		return false;

	/* Identify SLRU type from directory name */
	if (strcmp(ctl->Dir, "pg_xact") == 0)
		slruKind = STRATA_SLRU_CLOG;
	else if (strcmp(ctl->Dir, "pg_multixact/offsets") == 0)
		slruKind = STRATA_SLRU_MULTIXACT_OFFSETS;
	else if (strcmp(ctl->Dir, "pg_multixact/members") == 0)
		slruKind = STRATA_SLRU_MULTIXACT_MEMBERS;
	else
		return false;		/* unknown SLRU type, fall through */

	segno = pageno / STRATA_SLRU_PAGES_PER_SEGMENT;
	blkno = (BlockNumber)(pageno % STRATA_SLRU_PAGES_PER_SEGMENT);
	key = StrataSlruBlockKey(slruKind, (uint32) segno, blkno);

	lsn = StrataTimeTravelLsn();

	return StrataReconstructPage(&key, lsn, buffer,
								  StrataSlruRedoApply, NULL);
}
