/*-------------------------------------------------------------------------
 *
 * strata_redo.c
 *	  WAL redo engine for the Strata storage engine.
 *
 *	  Decodes stored WAL record bytes and applies changes directly to
 *	  page buffers.  This is a pure-function redo engine: no buffer
 *	  manager, no InRecovery, no shared state.  All operations use
 *	  standard Page/Item functions that work on raw char[BLCKSZ] buffers.
 *
 *	  Supported resource managers:
 *	    RM_HEAP_ID:  insert, delete, update, hot_update, lock, confirm, inplace
 *	    RM_HEAP2_ID: multi_insert, visible, prune, freeze_page, lock_updated
 *	    RM_BTREE_ID: insert (leaf/upper/meta/post), split_l/r, dedup, vacuum,
 *	                 delete, mark_page_halfdead, unlink_page, newroot,
 *	                 reuse_page, meta_cleanup
 *	    RM_SEQ_ID:   seq_log (sequence page reinit)
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_redo.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/genam.h"
#include "access/heapam.h"
#include "access/heapam_xlog.h"
#include "access/itup.h"
#include "access/htup_details.h"
#include "access/nbtree.h"
#include "access/nbtxlog.h"
#include "access/transam.h"
#include "commands/sequence.h"
#include "access/xlog.h"
#include "access/xlog_internal.h"
#include "access/xlogreader.h"
#include "access/xlogrecord.h"
#include "miscadmin.h"
#include "storage/bufpage.h"
#include "storage/itemid.h"
#include "storage/off.h"
#include "storage/strata/strata_key.h"
#include "storage/strata/strata_reconstruct.h"
#include "storage/strata/strata_redo.h"
#include "utils/memutils.h"

/*
 * Sequence page constants (from commands/sequence.c, private definitions).
 * Needed for RM_SEQ_ID redo to initialize the special area correctly.
 */
#define STRATA_SEQ_MAGIC	0x1717

typedef struct StrataSequenceMagic
{
	uint32		magic;
} StrataSequenceMagic;

/* Forward declaration */
static void strata_redo_ensure_init(void);

/* Per-backend XLogReaderState for WAL record decoding */
static XLogReaderState *redo_reader = NULL;

/* Scratch space for decoded records (sized for large records) */
#define REDO_DECODE_BUFSIZE		(256 * 1024)
static char *redo_decode_buf = NULL;

/* Dummy segment_close callback required by XLogReaderAllocate */
static void
strata_redo_segment_close(XLogReaderState *reader)
{
	/* no-op; we never open WAL segments */
}


/* ================================================================
 * fix_infomask_from_infobits - copied from heapam_xlog.c
 *
 * Given an "infobits" field from an XLog record, set the correct bits
 * in the given infomask and infomask2.
 * ================================================================
 */
static void
strata_fix_infomask_from_infobits(uint8 infobits,
								  uint16 *infomask, uint16 *infomask2)
{
	*infomask &= ~(HEAP_XMAX_IS_MULTI | HEAP_XMAX_LOCK_ONLY |
				   HEAP_XMAX_KEYSHR_LOCK | HEAP_XMAX_EXCL_LOCK);
	*infomask2 &= ~HEAP_KEYS_UPDATED;

	if (infobits & XLHL_XMAX_IS_MULTI)
		*infomask |= HEAP_XMAX_IS_MULTI;
	if (infobits & XLHL_XMAX_LOCK_ONLY)
		*infomask |= HEAP_XMAX_LOCK_ONLY;
	if (infobits & XLHL_XMAX_EXCL_LOCK)
		*infomask |= HEAP_XMAX_EXCL_LOCK;
	if (infobits & XLHL_XMAX_KEYSHR_LOCK)
		*infomask |= HEAP_XMAX_KEYSHR_LOCK;
	if (infobits & XLHL_KEYS_UPDATED)
		*infomask2 |= HEAP_KEYS_UPDATED;
}


/* ================================================================
 * Heap redo handlers
 * ================================================================
 */

static int
strata_heap_redo_insert(char *page, XLogReaderState *reader,
						int block_id, XLogRecPtr lsn)
{
	xl_heap_insert *xlrec;
	DecodedBkpBlock *blk;
	char	   *data;
	Size		datalen;
	xl_heap_header xlhdr;
	HeapTupleHeader htup;
	Size		newlen;
	union
	{
		HeapTupleHeaderData hdr;
		char		data[MaxHeapTupleSize];
	}			tbuf;

	xlrec = (xl_heap_insert *) XLogRecGetData(reader);
	blk = &reader->record->blocks[block_id];

	if (!blk->has_data)
		return -1;

	data = blk->data;
	datalen = blk->data_len;

	if (datalen < SizeOfHeapHeader)
		return -1;

	memcpy(&xlhdr, data, SizeOfHeapHeader);
	data += SizeOfHeapHeader;
	datalen -= SizeOfHeapHeader;

	htup = &tbuf.hdr;
	MemSet((char *) htup, 0, SizeofHeapTupleHeader);
	htup->t_infomask2 = xlhdr.t_infomask2;
	htup->t_infomask = xlhdr.t_infomask;
	htup->t_hoff = xlhdr.t_hoff;
	HeapTupleHeaderSetXmin(htup, reader->record->header.xl_xid);
	HeapTupleHeaderSetCmin(htup, FirstCommandId);
	ItemPointerSetBlockNumber(&htup->t_ctid, blk->blkno);
	ItemPointerSetOffsetNumber(&htup->t_ctid, xlrec->offnum);

	newlen = SizeofHeapTupleHeader + datalen;
	if (newlen > MaxHeapTupleSize)
		return -1;

	memcpy((char *) htup + SizeofHeapTupleHeader, data, datalen);

	if (PageAddItemExtended(page, (Item) htup, newlen, xlrec->offnum,
							PAI_OVERWRITE | PAI_IS_HEAP) == InvalidOffsetNumber)
		return -1;

	PageSetLSN(page, lsn);
	return 0;
}

static int
strata_heap_redo_delete(char *page, XLogReaderState *reader,
						int block_id, XLogRecPtr lsn)
{
	xl_heap_delete *xlrec;
	ItemId		lp;
	HeapTupleHeader htup;
	ItemPointerData target_tid;

	xlrec = (xl_heap_delete *) XLogRecGetData(reader);

	if (xlrec->offnum > PageGetMaxOffsetNumber(page))
		return -1;

	lp = PageGetItemId(page, xlrec->offnum);
	if (!ItemIdIsNormal(lp))
		return -1;

	htup = (HeapTupleHeader) PageGetItem(page, lp);

	htup->t_infomask &= ~(HEAP_XMAX_BITS | HEAP_MOVED);
	htup->t_infomask2 &= ~HEAP_KEYS_UPDATED;
	HeapTupleHeaderClearHotUpdated(htup);
	strata_fix_infomask_from_infobits(xlrec->infobits_set,
									  &htup->t_infomask, &htup->t_infomask2);

	if (!(xlrec->flags & XLH_DELETE_IS_SUPER))
		HeapTupleHeaderSetXmax(htup, xlrec->xmax);
	else
		HeapTupleHeaderSetXmin(htup, InvalidTransactionId);

	HeapTupleHeaderSetCmax(htup, FirstCommandId, false);

	/* Mark the page as a candidate for pruning */
	PageSetPrunable(page, reader->record->header.xl_xid);

	if (xlrec->flags & XLH_DELETE_ALL_VISIBLE_CLEARED)
		PageClearAllVisible(page);

	/* Make sure t_ctid is set correctly */
	if (xlrec->flags & XLH_DELETE_IS_PARTITION_MOVE)
		HeapTupleHeaderSetMovedPartitions(htup);
	else
	{
		ItemPointerSetBlockNumber(&target_tid,
								  reader->record->blocks[block_id].blkno);
		ItemPointerSetOffsetNumber(&target_tid, xlrec->offnum);
		htup->t_ctid = target_tid;
	}

	PageSetLSN(page, lsn);
	return 0;
}

static int
strata_heap_redo_update(char *page, XLogReaderState *reader,
						int block_id, XLogRecPtr lsn,
						bool hot_update, void *redo_arg)
{
	xl_heap_update *xlrec;
	DecodedBkpBlock *blk;
	DecodedBkpBlock *target_blk;
	bool		is_old_page;

	xlrec = (xl_heap_update *) XLogRecGetData(reader);
	target_blk = &reader->record->blocks[block_id];

	/*
	 * Determine if we're applying to the old page or the new page.
	 * In the WAL record: block 0 = new page, block 1 = old page (if different).
	 * If old and new are the same block, only block 0 exists.
	 */
	if (reader->record->max_block_id >= 1 &&
		reader->record->blocks[1].in_use &&
		target_blk->blkno == reader->record->blocks[1].blkno &&
		RelFileLocatorEquals(target_blk->rlocator,
							reader->record->blocks[1].rlocator))
	{
		is_old_page = true;
	}
	else
	{
		is_old_page = (block_id == 1);
	}

	/*
	 * For same-page updates (HOT or when old==new block), we need to
	 * apply BOTH old-page and new-page operations in a single call.
	 * Detect same-page case: only one block in the record (max_block_id==0)
	 * or block 1 is not in use.
	 */
	{
		bool same_page = (reader->record->max_block_id == 0) ||
						 !reader->record->blocks[1].in_use;

		if (is_old_page || same_page)
		{
			/* Update old tuple: set xmax, ctid forward link */
			ItemId			lp;
			HeapTupleHeader htup;
			BlockNumber		new_blkno;

			if (xlrec->old_offnum > PageGetMaxOffsetNumber(page))
				return -1;

			lp = PageGetItemId(page, xlrec->old_offnum);
			if (!ItemIdIsNormal(lp))
				return -1;

			htup = (HeapTupleHeader) PageGetItem(page, lp);

			htup->t_infomask &= ~(HEAP_XMAX_BITS | HEAP_MOVED);
			htup->t_infomask2 &= ~HEAP_KEYS_UPDATED;

			if (hot_update)
				HeapTupleHeaderSetHotUpdated(htup);
			else
				HeapTupleHeaderClearHotUpdated(htup);

			strata_fix_infomask_from_infobits(xlrec->old_infobits_set,
											  &htup->t_infomask,
											  &htup->t_infomask2);

			HeapTupleHeaderSetXmax(htup, xlrec->old_xmax);
			HeapTupleHeaderSetCmax(htup, FirstCommandId, false);

			/* Set forward link to new tuple */
			new_blkno = reader->record->blocks[0].blkno;
			ItemPointerSetBlockNumber(&htup->t_ctid, new_blkno);
			ItemPointerSetOffsetNumber(&htup->t_ctid, xlrec->new_offnum);

			/* Mark the page as a candidate for pruning */
			PageSetPrunable(page, reader->record->header.xl_xid);

			if (xlrec->flags & XLH_UPDATE_OLD_ALL_VISIBLE_CLEARED)
				PageClearAllVisible(page);

			/* For cross-page updates where this is only the old page, done */
			if (is_old_page && !same_page)
			{
				PageSetLSN(page, lsn);
				return 0;
			}

			/* Same page: fall through to also insert the new tuple */
		}
	}

	/* NEW PAGE (or same-page continuation): insert the new tuple */
	{
		char	   *recdata;
		Size		recdatalen;
		uint16		prefixlen = 0;
		uint16		suffixlen = 0;
		xl_heap_header xlhdr;
		HeapTupleHeader htup;
		Size		newlen;
		/*
		 * [Zhao] ~8KB stack buffer.  This function can recurse via
		 * cross-page prefix/suffix → StrataReconstructPage →
		 * StrataRedoApply → redo_update, stacking another 8KB per
		 * level.  Depth is practically 1 but not structurally bounded.
		 * Consider palloc or a per-backend reusable buffer if this
		 * becomes a concern.
		 */
		union
		{
			HeapTupleHeaderData hdr;
			char		data[MaxHeapTupleSize];
		}			tbuf;

		blk = &reader->record->blocks[block_id];
		if (!blk->has_data)
			return -1;

		recdata = blk->data;
		recdatalen = blk->data_len;

		if (xlrec->flags & XLH_UPDATE_PREFIX_FROM_OLD)
		{
			if (recdatalen < sizeof(uint16))
				return -1;
			memcpy(&prefixlen, recdata, sizeof(uint16));
			recdata += sizeof(uint16);
			recdatalen -= sizeof(uint16);
		}
		if (xlrec->flags & XLH_UPDATE_SUFFIX_FROM_OLD)
		{
			if (recdatalen < sizeof(uint16))
				return -1;
			memcpy(&suffixlen, recdata, sizeof(uint16));
			recdata += sizeof(uint16);
			recdatalen -= sizeof(uint16);
		}

		if (recdatalen < SizeOfHeapHeader)
			return -1;

		memcpy(&xlhdr, recdata, SizeOfHeapHeader);
		recdata += SizeOfHeapHeader;
		recdatalen -= SizeOfHeapHeader;

		htup = &tbuf.hdr;
		MemSet((char *) htup, 0, SizeofHeapTupleHeader);
		htup->t_infomask2 = xlhdr.t_infomask2;
		htup->t_infomask = xlhdr.t_infomask;
		htup->t_hoff = xlhdr.t_hoff;
		HeapTupleHeaderSetXmin(htup, reader->record->header.xl_xid);
		HeapTupleHeaderSetCmin(htup, FirstCommandId);
		HeapTupleHeaderSetXmax(htup, xlrec->new_xmax);
		ItemPointerSetBlockNumber(&htup->t_ctid, target_blk->blkno);
		ItemPointerSetOffsetNumber(&htup->t_ctid, xlrec->new_offnum);

		if (prefixlen > 0 || suffixlen > 0)
		{
			/*
			 * Need prefix/suffix from the old tuple.
			 *
			 * For same-page updates (HOT), the old tuple is already on
			 * the current page buffer; we're applying records oldest
			 * to newest, so the old tuple hasn't been overwritten yet.
			 *
			 * For cross-page updates, reconstruct the old page.
			 */
			HeapTupleHeader old_htup;
			ItemId		old_lp;
			char	   *old_tup_data;
			uint32		old_tup_datalen;
			bool		same_page;
			char	   *old_page_ptr;

			same_page = (reader->record->max_block_id == 0) ||
						!reader->record->blocks[1].in_use;

			if (same_page)
			{
				/* Same page: old tuple is on the current page buffer */
				old_page_ptr = page;
			}
			else
			{
				/*
				 * Cross-page: reconstruct the old page.
				 *
				 * [Zhao] Reentrancy note: the recursive StrataRedoApply
				 * calls inside StrataReconstructPage overwrite the shared
				 * redo_decode_buf.  This is safe because all pages in a
				 * multi-block WAL record share the same raw record bytes
				 * on their delta chains.  The old page's newest entry at
				 * request_lsn is always this UPDATE's own block-1 delta
				 * — the same raw bytes.  Since reconstruction processes
				 * entries oldest-first, the final inner redo re-decodes
				 * this same record, restoring redo_decode_buf identically.
				 * The xlrec and recdata pointers remain valid after return.
				 *
				 * This extends to deeper recursion (3+ levels): if the
				 * old page's chain contains an earlier cross-page UPDATE
				 * with prefix/suffix, that redo triggers another level.
				 * At each level the last entry is the caller's own WAL
				 * record, so redo_decode_buf unwinds correctly on every
				 * return.  The invariant relies on two properties:
				 *   (a) reconstruction processes entries oldest-first,
				 *   (b) WAL LSNs are unique, so the caller's block-1
				 *       entry at request_lsn is always the newest.
				 */
				char		   *old_page_buf;
				StrataKey		old_key;
				StrataRedoContext old_ctx;
				DecodedBkpBlock *old_blk = &reader->record->blocks[1];

				old_page_buf = palloc(BLCKSZ);

				old_key = StrataRelBlockKey(old_blk->rlocator.spcOid,
										   old_blk->rlocator.dbOid,
										   old_blk->rlocator.relNumber,
										   old_blk->forknum,
										   old_blk->blkno);
				old_ctx.spcOid = old_blk->rlocator.spcOid;
				old_ctx.dbOid = old_blk->rlocator.dbOid;
				old_ctx.relNumber = old_blk->rlocator.relNumber;
				old_ctx.forknum = old_blk->forknum;
				old_ctx.blkno = old_blk->blkno;
				old_ctx.request_lsn = lsn;

				if (!StrataReconstructPage(&old_key, lsn,
										   old_page_buf, StrataRedoApply, &old_ctx))
				{
					elog(WARNING, "strata redo: failed to reconstruct old page for UPDATE prefix/suffix");
					pfree(old_page_buf);
					return -1;
				}
				old_page_ptr = old_page_buf;
			}

			/* Read old tuple from the page */
			if (xlrec->old_offnum > PageGetMaxOffsetNumber(old_page_ptr))
			{
				if (!same_page)
					pfree(old_page_ptr);
				return -1;
			}

			old_lp = PageGetItemId(old_page_ptr, xlrec->old_offnum);
			if (!ItemIdIsNormal(old_lp))
			{
				if (!same_page)
					pfree(old_page_ptr);
				return -1;
			}

			old_htup = (HeapTupleHeader) PageGetItem((Page) old_page_ptr, old_lp);
			old_tup_data = (char *) old_htup + old_htup->t_hoff;
			old_tup_datalen = ItemIdGetLength(old_lp) - old_htup->t_hoff;

			/*
			 * Assemble the new tuple matching PG's heap_xlog_update:
			 * bitmap/padding from WAL, prefix from old, WAL data, suffix from old.
			 * newlen = SizeofHeapTupleHeader + recdatalen + prefixlen + suffixlen
			 */
			newlen = SizeofHeapTupleHeader + recdatalen + prefixlen + suffixlen;
			if (newlen > MaxHeapTupleSize)
				return -1;

			{
				char	   *dest = (char *) htup + SizeofHeapTupleHeader;
				int			bitmaplen;

				/*
				 * First: copy bitmap [+ padding] from WAL record
				 * (bytes from SizeofHeapTupleHeader to t_hoff).
				 */
				bitmaplen = xlhdr.t_hoff - SizeofHeapTupleHeader;
				if (bitmaplen > 0 && bitmaplen <= (int) recdatalen)
				{
					memcpy(dest, recdata, bitmaplen);
					dest += bitmaplen;
					recdata += bitmaplen;
					recdatalen -= bitmaplen;
				}

				/* Then: prefix from old tuple */
				if (prefixlen > 0)
				{
					if (prefixlen > old_tup_datalen)
					{
						if (!same_page)
							pfree(old_page_ptr);
						return -1;
					}
					memcpy(dest, old_tup_data, prefixlen);
					dest += prefixlen;
				}

				/* Then: remaining WAL data (actual new tuple data) */
				memcpy(dest, recdata, recdatalen);
				dest += recdatalen;

				/* Then: suffix from old tuple */
				if (suffixlen > 0)
				{
					if (suffixlen > old_tup_datalen)
					{
						if (!same_page)
							pfree(old_page_ptr);
						return -1;
					}
					memcpy(dest, old_tup_data + old_tup_datalen - suffixlen,
						   suffixlen);
				}
			}

			if (!same_page)
				pfree(old_page_ptr);
		}
		else
		{
			/* No prefix/suffix: full new tuple data in WAL */
			newlen = SizeofHeapTupleHeader + recdatalen;
			if (newlen > MaxHeapTupleSize)
				return -1;
			memcpy((char *) htup + SizeofHeapTupleHeader, recdata, recdatalen);
		}

		if (PageAddItemExtended(page, (Item) htup, newlen, xlrec->new_offnum,
							PAI_OVERWRITE | PAI_IS_HEAP) == InvalidOffsetNumber)
			return -1;

		if (xlrec->flags & XLH_UPDATE_NEW_ALL_VISIBLE_CLEARED)
			PageClearAllVisible(page);

		PageSetLSN(page, lsn);
		return 0;
	}
}

static int
strata_heap_redo_multi_insert(char *page, XLogReaderState *reader,
							  int block_id, XLogRecPtr lsn)
{
	xl_heap_multi_insert *xlrec;
	DecodedBkpBlock *blk;
	char	   *tupdata;
	char	   *endptr;
	int			i;

	xlrec = (xl_heap_multi_insert *) XLogRecGetData(reader);
	blk = &reader->record->blocks[block_id];

	if (!blk->has_data)
		return -1;

	tupdata = blk->data;
	endptr = tupdata + blk->data_len;

	for (i = 0; i < xlrec->ntuples; i++)
	{
		xl_multi_insert_tuple *xlhdr;
		HeapTupleHeader htup;
		OffsetNumber offnum;
		Size		newlen;
		union
		{
			HeapTupleHeaderData hdr;
			char		data[MaxHeapTupleSize];
		}			tbuf;

		if (tupdata + SizeOfMultiInsertTuple > endptr)
			return -1;

		xlhdr = (xl_multi_insert_tuple *) SHORTALIGN(tupdata);

		htup = &tbuf.hdr;
		MemSet((char *) htup, 0, SizeofHeapTupleHeader);
		htup->t_infomask2 = xlhdr->t_infomask2;
		htup->t_infomask = xlhdr->t_infomask;
		htup->t_hoff = xlhdr->t_hoff;
		HeapTupleHeaderSetXmin(htup, reader->record->header.xl_xid);
		HeapTupleHeaderSetCmin(htup, FirstCommandId);

		newlen = xlhdr->datalen + SizeofHeapTupleHeader;
		if (newlen > MaxHeapTupleSize)
			return -1;

		memcpy((char *) htup + SizeofHeapTupleHeader,
			   (char *) xlhdr + SizeOfMultiInsertTuple,
			   xlhdr->datalen);

		/* Determine offset number */
		if (reader->record->header.xl_info & XLOG_HEAP_INIT_PAGE)
			offnum = FirstOffsetNumber + i;
		else
			offnum = xlrec->offsets[i];

		ItemPointerSetBlockNumber(&htup->t_ctid, blk->blkno);
		ItemPointerSetOffsetNumber(&htup->t_ctid, offnum);

		if (PageAddItemExtended(page, (Item) htup, newlen, offnum,
								PAI_OVERWRITE | PAI_IS_HEAP) == InvalidOffsetNumber)
			return -1;

		tupdata = (char *) xlhdr + SizeOfMultiInsertTuple + xlhdr->datalen;
	}

	if (tupdata != endptr)
		return -1;

	if (xlrec->flags & XLH_INSERT_ALL_VISIBLE_CLEARED)
		PageClearAllVisible(page);

	/* XLH_INSERT_ALL_FROZEN_SET implies that all tuples are visible */
	if (xlrec->flags & XLH_INSERT_ALL_FROZEN_SET)
		PageSetAllVisible(page);

	PageSetLSN(page, lsn);
	return 0;
}

static int
strata_heap_redo_lock(char *page, XLogReaderState *reader,
					  int block_id, XLogRecPtr lsn)
{
	xl_heap_lock *xlrec;
	ItemId		lp;
	HeapTupleHeader htup;

	xlrec = (xl_heap_lock *) XLogRecGetData(reader);

	if (xlrec->offnum > PageGetMaxOffsetNumber(page))
		return -1;

	lp = PageGetItemId(page, xlrec->offnum);
	if (!ItemIdIsNormal(lp))
		return -1;

	htup = (HeapTupleHeader) PageGetItem(page, lp);

	htup->t_infomask &= ~(HEAP_XMAX_BITS | HEAP_MOVED);
	htup->t_infomask2 &= ~HEAP_KEYS_UPDATED;
	strata_fix_infomask_from_infobits(xlrec->infobits_set,
									  &htup->t_infomask, &htup->t_infomask2);

	if (HEAP_XMAX_IS_LOCKED_ONLY(htup->t_infomask))
	{
		HeapTupleHeaderClearHotUpdated(htup);
		ItemPointerSetBlockNumber(&htup->t_ctid,
								 reader->record->blocks[block_id].blkno);
		ItemPointerSetOffsetNumber(&htup->t_ctid, xlrec->offnum);
	}

	HeapTupleHeaderSetXmax(htup, xlrec->xmax);
	HeapTupleHeaderSetCmax(htup, FirstCommandId, false);

	PageSetLSN(page, lsn);
	return 0;
}

static int
strata_heap_redo_lock_updated(char *page, XLogReaderState *reader,
							  int block_id, XLogRecPtr lsn)
{
	xl_heap_lock_updated *xlrec;
	ItemId		lp;
	HeapTupleHeader htup;

	xlrec = (xl_heap_lock_updated *) XLogRecGetData(reader);

	if (xlrec->offnum > PageGetMaxOffsetNumber(page))
		return -1;

	lp = PageGetItemId(page, xlrec->offnum);
	if (!ItemIdIsNormal(lp))
		return -1;

	htup = (HeapTupleHeader) PageGetItem(page, lp);

	htup->t_infomask &= ~(HEAP_XMAX_BITS | HEAP_MOVED);
	htup->t_infomask2 &= ~HEAP_KEYS_UPDATED;
	strata_fix_infomask_from_infobits(xlrec->infobits_set,
									  &htup->t_infomask, &htup->t_infomask2);

	HeapTupleHeaderSetXmax(htup, xlrec->xmax);

	PageSetLSN(page, lsn);
	return 0;
}

static int
strata_heap_redo_confirm(char *page, XLogReaderState *reader,
						 int block_id, XLogRecPtr lsn)
{
	xl_heap_confirm *xlrec;
	ItemId		lp;
	HeapTupleHeader htup;

	xlrec = (xl_heap_confirm *) XLogRecGetData(reader);

	if (xlrec->offnum > PageGetMaxOffsetNumber(page))
		return -1;

	lp = PageGetItemId(page, xlrec->offnum);
	if (!ItemIdIsNormal(lp))
		return -1;

	htup = (HeapTupleHeader) PageGetItem(page, lp);

	/* Match PG's heap_xlog_confirm: only fix the self-pointer */
	ItemPointerSet(&htup->t_ctid,
				   reader->record->blocks[block_id].blkno,
				   xlrec->offnum);

	PageSetLSN(page, lsn);
	return 0;
}

static int
strata_heap_redo_inplace(char *page, XLogReaderState *reader,
						 int block_id, XLogRecPtr lsn)
{
	xl_heap_inplace *xlrec;
	DecodedBkpBlock *blk;
	ItemId		lp;
	HeapTupleHeader htup;
	uint32		oldlen;
	Size		newlen;

	xlrec = (xl_heap_inplace *) XLogRecGetData(reader);
	blk = &reader->record->blocks[block_id];

	if (xlrec->offnum > PageGetMaxOffsetNumber(page))
		return -1;

	lp = PageGetItemId(page, xlrec->offnum);
	if (!ItemIdIsNormal(lp))
		return -1;

	htup = (HeapTupleHeader) PageGetItem(page, lp);
	oldlen = ItemIdGetLength(lp) - htup->t_hoff;

	if (!blk->has_data)
		return -1;

	newlen = blk->data_len;
	if (newlen != oldlen)
		return -1;

	memcpy((char *) htup + htup->t_hoff, blk->data, newlen);

	PageSetLSN(page, lsn);
	return 0;
}

static int
strata_heap_redo_visible(char *page, XLogReaderState *reader,
						 int block_id, XLogRecPtr lsn)
{
	/*
	 * Block 0 = visibility map page, Block 1 = heap page.
	 * We can only apply the heap page part here (set PD_ALL_VISIBLE).
	 * The VM page requires relation infrastructure; skip it.
	 */
	if (block_id == 1 ||
		(reader->record->max_block_id == 0 && block_id == 0))
	{
		/* This is the heap page: just set the flag */
		PageSetAllVisible(page);
		PageSetLSN(page, lsn);
		return 0;
	}

	/* VM page: set LSN only (the actual VM bits would need relcache) */
	PageSetLSN(page, lsn);
	return 0;
}


/*
 * strata_heap_redo_prune_freeze - apply HEAP2 PRUNE/VACUUM/FREEZE redo.
 *
 * Handles XLOG_HEAP2_PRUNE_ON_ACCESS, XLOG_HEAP2_PRUNE_VACUUM_SCAN, and
 * XLOG_HEAP2_PRUNE_VACUUM_CLEANUP.  All three variants share identical
 * record format and redo logic (they differ only in the "reason" field).
 *
 * Replicates the page-level operations of heap_page_prune_execute()
 * (line pointer redirections, dead/unused marking, page defragmentation)
 * and heap_execute_freeze_tuple() (tuple freezing), but operates on a
 * raw page buffer without requiring the buffer manager.
 *
 * Reference: heap_xlog_prune_freeze() in heapam_xlog.c,
 *            heap_page_prune_execute() in pruneheap.c.
 */
static int
strata_heap_redo_prune_freeze(char *page, XLogReaderState *reader,
							  int block_id, XLogRecPtr lsn)
{
	xl_heap_prune xlrec;
	DecodedBkpBlock *blk;
	char	   *dataptr;
	Size		datalen;
	uint8		flags;
	bool		lp_truncate_only;
	OffsetNumber *redirected;
	OffsetNumber *nowdead;
	OffsetNumber *nowunused;
	int			nredirected;
	int			ndead;
	int			nunused;
	int			nplans;
	xlhp_freeze_plan *plans;
	OffsetNumber *frz_offsets;

	memcpy(&xlrec, XLogRecGetData(reader), SizeOfHeapPrune);
	flags = xlrec.flags;

	/* Get block data containing the prune/freeze sub-records */
	blk = &reader->record->blocks[block_id];
	dataptr = blk->data;
	datalen = blk->data_len;

	if (dataptr == NULL || datalen == 0)
	{
		/* No sub-records; nothing to change on the page */
		PageSetLSN(page, lsn);
		return 0;
	}

	/* Deserialize freeze plans, redirections, dead items, unused items */
	heap_xlog_deserialize_prune_and_freeze(dataptr, flags,
										   &nplans, &plans, &frz_offsets,
										   &nredirected, &redirected,
										   &ndead, &nowdead,
										   &nunused, &nowunused);

	/*
	 * Apply line pointer changes: replicate heap_page_prune_execute().
	 *
	 * lp_truncate_only is set when the caller didn't hold a cleanup lock
	 * (VACUUM's second pass: just converting LP_DEAD to LP_UNUSED).
	 */
	lp_truncate_only = (flags & XLHP_CLEANUP_LOCK) == 0;

	if (nredirected > 0 || ndead > 0 || nunused > 0)
	{
		OffsetNumber *offnum;

		/* Redirect line pointers (HOT chain root → heap-only successor) */
		offnum = redirected;
		for (int i = 0; i < nredirected; i++)
		{
			OffsetNumber fromoff = *offnum++;
			OffsetNumber tooff = *offnum++;
			ItemId		fromlp = PageGetItemId(page, fromoff);

			ItemIdSetRedirect(fromlp, tooff);
		}

		/* Mark line pointers as dead (still referenced by indexes) */
		offnum = nowdead;
		for (int i = 0; i < ndead; i++)
		{
			OffsetNumber off = *offnum++;
			ItemId		lp = PageGetItemId(page, off);

			ItemIdSetDead(lp);
		}

		/* Mark line pointers as unused (space fully reclaimable) */
		offnum = nowunused;
		for (int i = 0; i < nunused; i++)
		{
			OffsetNumber off = *offnum++;
			ItemId		lp = PageGetItemId(page, off);

			ItemIdSetUnused(lp);
		}

		/* Compact the page or truncate trailing unused line pointers */
		if (lp_truncate_only)
			PageTruncateLinePointerArray(page);
		else
			PageRepairFragmentation(page);
	}

	/* Apply freeze plans to individual tuples */
	for (int p = 0; p < nplans; p++)
	{
		HeapTupleFreeze frz;

		frz.xmax = plans[p].xmax;
		frz.t_infomask2 = plans[p].t_infomask2;
		frz.t_infomask = plans[p].t_infomask;
		frz.frzflags = plans[p].frzflags;
		frz.offset = InvalidOffsetNumber;

		for (int i = 0; i < plans[p].ntuples; i++)
		{
			OffsetNumber offset = *(frz_offsets++);
			ItemId		lp;
			HeapTupleHeader tuple;

			lp = PageGetItemId(page, offset);
			tuple = (HeapTupleHeader) PageGetItem(page, lp);
			heap_execute_freeze_tuple(tuple, &frz);
		}
	}

	PageSetLSN(page, lsn);
	return 0;
}


/* ================================================================
 * Heap rmgr dispatcher
 * ================================================================
 */

static int
strata_heap_redo(char *page, XLogReaderState *reader,
				 int block_id, XLogRecPtr lsn, void *redo_arg)
{
	uint8		info = reader->record->header.xl_info & ~XLR_INFO_MASK;
	uint8		op = info & XLOG_HEAP_OPMASK;

	/*
	 * Note: XLOG_HEAP_INIT_PAGE in the record header is NOT applied
	 * here.  The per-block BKPBLOCK_WILL_INIT flag (handled in the
	 * caller, StrataRedoApply) correctly initializes only the block
	 * that needs it.  Applying XLOG_HEAP_INIT_PAGE here would wrongly
	 * PageInit the old page of cross-page UPDATEs.
	 */

	switch (op)
	{
		case XLOG_HEAP_INSERT:
			return strata_heap_redo_insert(page, reader, block_id, lsn);
		case XLOG_HEAP_DELETE:
			return strata_heap_redo_delete(page, reader, block_id, lsn);
		case XLOG_HEAP_UPDATE:
			return strata_heap_redo_update(page, reader, block_id, lsn,
										   false, redo_arg);
		case XLOG_HEAP_HOT_UPDATE:
			return strata_heap_redo_update(page, reader, block_id, lsn,
										   true, redo_arg);
		case XLOG_HEAP_LOCK:
			return strata_heap_redo_lock(page, reader, block_id, lsn);
		case XLOG_HEAP_CONFIRM:
			return strata_heap_redo_confirm(page, reader, block_id, lsn);
		case XLOG_HEAP_INPLACE:
			return strata_heap_redo_inplace(page, reader, block_id, lsn);
		default:
			elog(WARNING, "strata redo: unsupported heap op 0x%02X", op);
			return -1;
	}
}

static int
strata_heap2_redo(char *page, XLogReaderState *reader,
				  int block_id, XLogRecPtr lsn, void *redo_arg)
{
	uint8		info = reader->record->header.xl_info & ~XLR_INFO_MASK;

	/* Handle INIT flag for multi_insert */
	if (info == XLOG_HEAP2_MULTI_INSERT &&
		(reader->record->header.xl_info & XLOG_HEAP_INIT_PAGE))
		PageInit(page, BLCKSZ, 0);

	switch (info)
	{
		case XLOG_HEAP2_MULTI_INSERT:
		case XLOG_HEAP2_MULTI_INSERT | XLOG_HEAP_INIT_PAGE:
			return strata_heap_redo_multi_insert(page, reader, block_id, lsn);
		case XLOG_HEAP2_VISIBLE:
			return strata_heap_redo_visible(page, reader, block_id, lsn);
		case XLOG_HEAP2_LOCK_UPDATED:
			return strata_heap_redo_lock_updated(page, reader, block_id, lsn);
		case XLOG_HEAP2_NEW_CID:
			/* No page modifications; combo CID mapping only */
			return 0;
		case XLOG_HEAP2_PRUNE_ON_ACCESS:
		case XLOG_HEAP2_PRUNE_VACUUM_SCAN:
		case XLOG_HEAP2_PRUNE_VACUUM_CLEANUP:
			return strata_heap_redo_prune_freeze(page, reader, block_id, lsn);
		default:
			elog(WARNING, "strata redo: unsupported heap2 op 0x%02X", info);
			return -1;
	}
}


/* ================================================================
 * Btree redo helpers
 *
 * Local equivalents of static functions in nbtxlog.c, adapted for
 * our raw-page-buffer model (no buffer manager, no shared state).
 * ================================================================
 */

/*
 * Re-enter all index tuples on a page.
 * Tuples are stored highest-item-number first; we scan forward to
 * find boundaries, then add in reverse to restore original order.
 * (Mirrors _bt_restore_page in nbtxlog.c.)
 */
static void
strata_bt_restore_page(Page page, char *from, int len)
{
	IndexTupleData itupdata;
	Size		itemsz;
	char	   *end = from + len;
	Item		items[MaxIndexTuplesPerPage];
	uint16		itemsizes[MaxIndexTuplesPerPage];
	int			i;
	int			nitems;

	i = 0;
	while (from < end)
	{
		if (i >= MaxIndexTuplesPerPage)
			elog(ERROR, "strata_bt_restore_page: too many items (%d) in WAL data",
				 i);

		memcpy(&itupdata, from, sizeof(IndexTupleData));
		itemsz = IndexTupleSize(&itupdata);
		itemsz = MAXALIGN(itemsz);

		items[i] = (Item) from;
		itemsizes[i] = itemsz;
		i++;

		from += itemsz;
	}
	nitems = i;

	for (i = nitems - 1; i >= 0; i--)
	{
		if (PageAddItem(page, items[i], itemsizes[i], nitems - i,
						false, false) == InvalidOffsetNumber)
			elog(PANIC, "strata_bt_restore_page: cannot add item to page");
	}
}

/*
 * Restore a btree meta page from WAL record block data.
 * (Mirrors _bt_restore_meta in nbtxlog.c.)
 */
static int
strata_bt_restore_meta(char *page, XLogReaderState *reader,
					   int block_id, XLogRecPtr lsn)
{
	xl_btree_metadata *xlrec;
	BTMetaPageData *md;
	BTPageOpaque pageop;
	char	   *ptr;
	Size		len;

	ptr = reader->record->blocks[block_id].data;
	len = reader->record->blocks[block_id].data_len;

	if (!ptr || len != sizeof(xl_btree_metadata))
		return -1;

	xlrec = (xl_btree_metadata *) ptr;

	_bt_pageinit(page, BLCKSZ);

	md = BTPageGetMeta(page);
	md->btm_magic = BTREE_MAGIC;
	md->btm_version = xlrec->version;
	md->btm_root = xlrec->root;
	md->btm_level = xlrec->level;
	md->btm_fastroot = xlrec->fastroot;
	md->btm_fastlevel = xlrec->fastlevel;
	md->btm_last_cleanup_num_delpages = xlrec->last_cleanup_num_delpages;
	md->btm_last_cleanup_num_heap_tuples = -1.0;
	md->btm_allequalimage = xlrec->allequalimage;

	pageop = BTPageGetOpaque(page);
	pageop->btpo_flags = BTP_META;

	/*
	 * Set pd_lower just past the end of the metadata.  This is essential,
	 * because without doing so, metadata will be lost if xlog.c compresses
	 * the page.
	 */
	((PageHeader) page)->pd_lower =
		((char *) md + sizeof(BTMetaPageData)) - (char *) page;

	PageSetLSN(page, lsn);
	return 0;
}

/*
 * Apply posting list updates for VACUUM and DELETE operations.
 * (Mirrors btree_xlog_updates in nbtxlog.c.)
 */
static void
strata_btree_xlog_updates(Page page, OffsetNumber *updatedoffsets,
						  xl_btree_update *updates, int nupdated)
{
	BTVacuumPosting vacposting;
	IndexTuple	origtuple;
	ItemId		itemid;
	Size		itemsz;

	for (int i = 0; i < nupdated; i++)
	{
		itemid = PageGetItemId(page, updatedoffsets[i]);
		origtuple = (IndexTuple) PageGetItem(page, itemid);

		vacposting = palloc(offsetof(BTVacuumPostingData, deletetids) +
							updates->ndeletedtids * sizeof(uint16));
		vacposting->updatedoffset = updatedoffsets[i];
		vacposting->itup = origtuple;
		vacposting->ndeletedtids = updates->ndeletedtids;
		memcpy(vacposting->deletetids,
			   (char *) updates + SizeOfBtreeUpdate,
			   updates->ndeletedtids * sizeof(uint16));

		_bt_update_posting(vacposting);

		/* Overwrite updated version of tuple */
		itemsz = MAXALIGN(IndexTupleSize(vacposting->itup));
		if (!PageIndexTupleOverwrite(page, updatedoffsets[i],
									 (Item) vacposting->itup, itemsz))
			elog(PANIC, "strata btree redo: failed to update posting list item");

		pfree(vacposting->itup);
		pfree(vacposting);

		/* advance to next xl_btree_update */
		updates = (xl_btree_update *)
			((char *) updates + SizeOfBtreeUpdate +
			 updates->ndeletedtids * sizeof(uint16));
	}
}


/* ================================================================
 * Btree redo: INSERT (leaf, upper, meta, posting)
 * ================================================================
 */
static int
strata_btree_redo_insert(char *page, XLogReaderState *reader,
						 int block_id, XLogRecPtr lsn)
{
	uint8		info = reader->record->header.xl_info & ~XLR_INFO_MASK;
	bool		isleaf = (info == XLOG_BTREE_INSERT_LEAF ||
						  info == XLOG_BTREE_INSERT_POST);
	bool		ismeta = (info == XLOG_BTREE_INSERT_META);
	bool		posting = (info == XLOG_BTREE_INSERT_POST);

	/*
	 * Block 1 (non-leaf only): child page, clear INCOMPLETE_SPLIT.
	 * Inserting a downlink into an internal page completes a pending split.
	 */
	if (!isleaf && block_id == 1)
	{
		BTPageOpaque pageop = BTPageGetOpaque(page);

		pageop->btpo_flags &= ~BTP_INCOMPLETE_SPLIT;
		PageSetLSN(page, lsn);
		return 0;
	}

	/* Block 2 (INSERT_META only): restore the metapage */
	if (ismeta && block_id == 2)
		return strata_bt_restore_meta(page, reader, block_id, lsn);

	/* Block 0: the page receiving the new index tuple */
	{
		xl_btree_insert *xlrec = (xl_btree_insert *) XLogRecGetData(reader);
		DecodedBkpBlock *blk = &reader->record->blocks[block_id];

		if (!blk->has_data)
			return -1;

		if (!posting)
		{
			/* Simple retail insertion */
			if (PageAddItem(page, (Item) blk->data, blk->data_len,
							xlrec->offnum, false, false) == InvalidOffsetNumber)
				return -1;
		}
		else
		{
			/*
			 * Posting list split: split an existing posting tuple, then
			 * insert the new item.  Mirrors btree_xlog_insert with
			 * posting=true in nbtxlog.c.
			 */
			char	   *datapos = blk->data;
			Size		datalen = blk->data_len;
			uint16		postingoff;
			ItemId		itemid;
			IndexTuple	oposting,
						newitem,
						nposting;

			postingoff = *((uint16 *) datapos);
			datapos += sizeof(uint16);
			datalen -= sizeof(uint16);

			itemid = PageGetItemId(page, OffsetNumberPrev(xlrec->offnum));
			oposting = (IndexTuple) PageGetItem(page, itemid);

			/* Use mutable, aligned copy in _bt_swap_posting() */
			newitem = CopyIndexTuple((IndexTuple) datapos);
			nposting = _bt_swap_posting(newitem, oposting, postingoff);

			/* Replace existing posting list with post-split version */
			memcpy(oposting, nposting, MAXALIGN(IndexTupleSize(nposting)));

			/* Insert "final" new item */
			Assert(IndexTupleSize(newitem) == datalen);
			if (PageAddItem(page, (Item) newitem, datalen, xlrec->offnum,
							false, false) == InvalidOffsetNumber)
				return -1;
		}

		PageSetLSN(page, lsn);
		return 0;
	}
}


/* ================================================================
 * Btree redo: SPLIT (left/right)
 *
 * Block 0 = original (left) page: rebuild keeping left-side items
 * Block 1 = new right page: init from scratch, restore items
 * Block 2 = right sibling: update btpo_prev (optional)
 * Block 3 = child page: clear INCOMPLETE_SPLIT (internal splits)
 * ================================================================
 */
static int
strata_btree_redo_split(char *page, XLogReaderState *reader,
						int block_id, XLogRecPtr lsn)
{
	xl_btree_split *xlrec = (xl_btree_split *) XLogRecGetData(reader);
	bool		newitemonleft;
	bool		isleaf = (xlrec->level == 0);
	BlockNumber origpagenumber;
	BlockNumber rightpagenumber;
	BlockNumber spagenumber;

	newitemonleft =
		((reader->record->header.xl_info & ~XLR_INFO_MASK) == XLOG_BTREE_SPLIT_L);

	origpagenumber = reader->record->blocks[0].blkno;
	rightpagenumber = reader->record->blocks[1].blkno;
	spagenumber = P_NONE;
	if (reader->record->max_block_id >= 2 &&
		reader->record->blocks[2].in_use)
		spagenumber = reader->record->blocks[2].blkno;

	/* Block 3: child page, clear INCOMPLETE_SPLIT (internal splits) */
	if (!isleaf && block_id == 3)
	{
		BTPageOpaque pageop = BTPageGetOpaque(page);

		pageop->btpo_flags &= ~BTP_INCOMPLETE_SPLIT;
		PageSetLSN(page, lsn);
		return 0;
	}

	/* Block 1: right (new) sibling page, reconstruct from scratch */
	if (block_id == 1)
	{
		BTPageOpaque ropaque;
		char	   *datapos;
		Size		datalen;

		datapos = reader->record->blocks[1].data;
		datalen = reader->record->blocks[1].data_len;
		if (!datapos)
			return -1;

		_bt_pageinit(page, BLCKSZ);
		ropaque = BTPageGetOpaque(page);

		ropaque->btpo_prev = origpagenumber;
		ropaque->btpo_next = spagenumber;
		ropaque->btpo_level = xlrec->level;
		ropaque->btpo_flags = isleaf ? BTP_LEAF : 0;
		ropaque->btpo_cycleid = 0;

		strata_bt_restore_page(page, datapos, datalen);

		PageSetLSN(page, lsn);
		return 0;
	}

	/* Block 2: old right sibling, update left-link */
	if (block_id == 2)
	{
		BTPageOpaque spageop = BTPageGetOpaque(page);

		spageop->btpo_prev = rightpagenumber;
		PageSetLSN(page, lsn);
		return 0;
	}

	/* Block 0: original (left) page, rebuild from scratch */
	if (block_id == 0)
	{
		BTPageOpaque oopaque = BTPageGetOpaque(page);
		OffsetNumber off;
		IndexTuple	newitem = NULL,
					left_hikey = NULL,
					nposting = NULL;
		Size		newitemsz = 0,
					left_hikeysz = 0;
		Page		leftpage;
		OffsetNumber leftoff,
					replacepostingoff = InvalidOffsetNumber;
		char	   *datapos;
		Size		datalen;

		datapos = reader->record->blocks[0].data;
		datalen = reader->record->blocks[0].data_len;

		if (newitemonleft || xlrec->postingoff != 0)
		{
			newitem = (IndexTuple) datapos;
			newitemsz = MAXALIGN(IndexTupleSize(newitem));
			datapos += newitemsz;
			datalen -= newitemsz;

			if (xlrec->postingoff != 0)
			{
				ItemId		itemid;
				IndexTuple	oposting;

				/* Posting list must be at offset before new item's */
				replacepostingoff = OffsetNumberPrev(xlrec->newitemoff);

				/* Use mutable, aligned copy in _bt_swap_posting() */
				newitem = CopyIndexTuple(newitem);
				itemid = PageGetItemId(page, replacepostingoff);
				oposting = (IndexTuple) PageGetItem(page, itemid);
				nposting = _bt_swap_posting(newitem, oposting,
											xlrec->postingoff);
			}
		}

		/*
		 * Extract left hikey and its size.  16-bit alignment is enough
		 * to apply IndexTupleSize (fetching from a uint16 field).
		 */
		left_hikey = (IndexTuple) datapos;
		left_hikeysz = MAXALIGN(IndexTupleSize(left_hikey));
		datapos += left_hikeysz;
		datalen -= left_hikeysz;

		Assert(datalen == 0);

		leftpage = PageGetTempPageCopySpecial(page);

		/* Add high key tuple to temp page */
		leftoff = P_HIKEY;
		if (PageAddItem(leftpage, (Item) left_hikey, left_hikeysz, P_HIKEY,
						false, false) == InvalidOffsetNumber)
		{
			pfree(leftpage);
			return -1;
		}
		leftoff = OffsetNumberNext(leftoff);

		for (off = P_FIRSTDATAKEY(oopaque); off < xlrec->firstrightoff; off++)
		{
			ItemId		itemid;
			Size		itemsz;
			IndexTuple	item;

			/* Add replacement posting list when required */
			if (off == replacepostingoff)
			{
				Assert(newitemonleft ||
					   xlrec->firstrightoff == xlrec->newitemoff);
				if (PageAddItem(leftpage, (Item) nposting,
								MAXALIGN(IndexTupleSize(nposting)), leftoff,
								false, false) == InvalidOffsetNumber)
				{
					pfree(leftpage);
					return -1;
				}
				leftoff = OffsetNumberNext(leftoff);
				continue;		/* don't insert oposting */
			}

			/* add the new item if it was inserted on left page */
			if (newitemonleft && off == xlrec->newitemoff)
			{
				if (PageAddItem(leftpage, (Item) newitem, newitemsz, leftoff,
								false, false) == InvalidOffsetNumber)
				{
					pfree(leftpage);
					return -1;
				}
				leftoff = OffsetNumberNext(leftoff);
			}

			itemid = PageGetItemId(page, off);
			itemsz = ItemIdGetLength(itemid);
			item = (IndexTuple) PageGetItem(page, itemid);
			if (PageAddItem(leftpage, (Item) item, itemsz, leftoff,
							false, false) == InvalidOffsetNumber)
			{
				pfree(leftpage);
				return -1;
			}
			leftoff = OffsetNumberNext(leftoff);
		}

		/* cope with possibility that newitem goes at the end */
		if (newitemonleft && off == xlrec->newitemoff)
		{
			if (PageAddItem(leftpage, (Item) newitem, newitemsz, leftoff,
							false, false) == InvalidOffsetNumber)
			{
				pfree(leftpage);
				return -1;
			}
			leftoff = OffsetNumberNext(leftoff);
		}

		PageRestoreTempPage(leftpage, page);

		/* Fix opaque fields */
		oopaque = BTPageGetOpaque(page);
		oopaque->btpo_flags = BTP_INCOMPLETE_SPLIT;
		if (isleaf)
			oopaque->btpo_flags |= BTP_LEAF;
		oopaque->btpo_next = rightpagenumber;
		oopaque->btpo_cycleid = 0;

		PageSetLSN(page, lsn);
		return 0;
	}

	/* Unknown block_id: just set LSN */
	PageSetLSN(page, lsn);
	return 0;
}


/* ================================================================
 * Btree redo: DEDUP
 *
 * Rebuilds a leaf page with deduplicated posting list tuples.
 * Uses _bt_dedup_* functions from nbtdedup.c.
 * ================================================================
 */
static int
strata_btree_redo_dedup(char *page, XLogReaderState *reader,
						int block_id, XLogRecPtr lsn)
{
	xl_btree_dedup *xlrec = (xl_btree_dedup *) XLogRecGetData(reader);
	BTPageOpaque opaque = BTPageGetOpaque(page);
	char	   *ptr;
	OffsetNumber offnum,
				minoff,
				maxoff;
	BTDedupState state;
	BTDedupInterval *intervals;
	Page		newpage;

	ptr = reader->record->blocks[block_id].data;
	if (!ptr)
		return -1;

	state = (BTDedupState) palloc(sizeof(BTDedupStateData));
	state->deduplicate = true;	/* unused */
	state->nmaxitems = 0;		/* unused */
	/* Conservatively use larger maxpostingsize than primary */
	state->maxpostingsize = BTMaxItemSize;
	state->base = NULL;
	state->baseoff = InvalidOffsetNumber;
	state->basetupsize = 0;
	state->htids = palloc(state->maxpostingsize);
	state->nhtids = 0;
	state->nitems = 0;
	state->phystupsize = 0;
	state->nintervals = 0;

	minoff = P_FIRSTDATAKEY(opaque);
	maxoff = PageGetMaxOffsetNumber(page);
	newpage = PageGetTempPageCopySpecial(page);

	if (!P_RIGHTMOST(opaque))
	{
		ItemId		itemid = PageGetItemId(page, P_HIKEY);
		Size		itemsz = ItemIdGetLength(itemid);
		IndexTuple	item = (IndexTuple) PageGetItem(page, itemid);

		if (PageAddItem(newpage, (Item) item, itemsz, P_HIKEY,
						false, false) == InvalidOffsetNumber)
			elog(ERROR, "strata btree dedup: failed to add highkey");
	}

	intervals = (BTDedupInterval *) ptr;
	for (offnum = minoff;
		 offnum <= maxoff;
		 offnum = OffsetNumberNext(offnum))
	{
		ItemId		itemid = PageGetItemId(page, offnum);
		IndexTuple	itup = (IndexTuple) PageGetItem(page, itemid);

		if (offnum == minoff)
			_bt_dedup_start_pending(state, itup, offnum);
		else if (state->nintervals < xlrec->nintervals &&
				 state->baseoff == intervals[state->nintervals].baseoff &&
				 state->nitems < intervals[state->nintervals].nitems)
		{
			if (!_bt_dedup_save_htid(state, itup))
				elog(ERROR, "strata btree dedup: failed to add htid");
		}
		else
		{
			_bt_dedup_finish_pending(newpage, state);
			_bt_dedup_start_pending(state, itup, offnum);
		}
	}

	_bt_dedup_finish_pending(newpage, state);
	Assert(state->nintervals == xlrec->nintervals);
	Assert(memcmp(state->intervals, intervals,
				  state->nintervals * sizeof(BTDedupInterval)) == 0);

	if (P_HAS_GARBAGE(opaque))
	{
		BTPageOpaque nopaque = BTPageGetOpaque(newpage);

		nopaque->btpo_flags &= ~BTP_HAS_GARBAGE;
	}

	PageRestoreTempPage(newpage, page);

	pfree(state->htids);
	pfree(state);

	PageSetLSN(page, lsn);
	return 0;
}


/* ================================================================
 * Btree redo: VACUUM
 *
 * Removes dead index entries and updates posting lists.
 * Block 0 = leaf page being vacuumed.
 * ================================================================
 */
static int
strata_btree_redo_vacuum(char *page, XLogReaderState *reader,
						 int block_id, XLogRecPtr lsn)
{
	xl_btree_vacuum *xlrec = (xl_btree_vacuum *) XLogRecGetData(reader);
	BTPageOpaque opaque;
	char	   *ptr;

	ptr = reader->record->blocks[block_id].data;

	if (xlrec->nupdated > 0)
	{
		OffsetNumber *updatedoffsets;
		xl_btree_update *updates;

		updatedoffsets = (OffsetNumber *)
			(ptr + xlrec->ndeleted * sizeof(OffsetNumber));
		updates = (xl_btree_update *) ((char *) updatedoffsets +
									   xlrec->nupdated *
									   sizeof(OffsetNumber));

		strata_btree_xlog_updates(page, updatedoffsets, updates,
								  xlrec->nupdated);
	}

	if (xlrec->ndeleted > 0)
		PageIndexMultiDelete(page, (OffsetNumber *) ptr, xlrec->ndeleted);

	/*
	 * Clear the vacuum cycle ID, and mark the page as not containing any
	 * LP_DEAD items.
	 */
	opaque = BTPageGetOpaque(page);
	opaque->btpo_cycleid = 0;
	opaque->btpo_flags &= ~BTP_HAS_GARBAGE;

	PageSetLSN(page, lsn);
	return 0;
}


/* ================================================================
 * Btree redo: DELETE
 *
 * Removes index entries for dead heap tuples.
 * Block 0 = leaf page with entries to delete.
 * ================================================================
 */
static int
strata_btree_redo_delete(char *page, XLogReaderState *reader,
						 int block_id, XLogRecPtr lsn)
{
	xl_btree_delete *xlrec = (xl_btree_delete *) XLogRecGetData(reader);
	BTPageOpaque opaque;
	char	   *ptr;

	ptr = reader->record->blocks[block_id].data;

	if (xlrec->nupdated > 0)
	{
		OffsetNumber *updatedoffsets;
		xl_btree_update *updates;

		updatedoffsets = (OffsetNumber *)
			(ptr + xlrec->ndeleted * sizeof(OffsetNumber));
		updates = (xl_btree_update *) ((char *) updatedoffsets +
									   xlrec->nupdated *
									   sizeof(OffsetNumber));

		strata_btree_xlog_updates(page, updatedoffsets, updates,
								  xlrec->nupdated);
	}

	if (xlrec->ndeleted > 0)
		PageIndexMultiDelete(page, (OffsetNumber *) ptr, xlrec->ndeleted);

	/*
	 * Do *not* clear the vacuum cycle ID, but do mark the page as not
	 * containing any LP_DEAD items.
	 */
	opaque = BTPageGetOpaque(page);
	opaque->btpo_flags &= ~BTP_HAS_GARBAGE;

	PageSetLSN(page, lsn);
	return 0;
}


/* ================================================================
 * Btree redo: MARK_PAGE_HALFDEAD
 *
 * Block 0 = leaf page: rewrite as halfdead
 * Block 1 = parent page: remove downlink to deleted subtree
 * ================================================================
 */
static int
strata_btree_redo_mark_page_halfdead(char *page, XLogReaderState *reader,
									 int block_id, XLogRecPtr lsn)
{
	xl_btree_mark_page_halfdead *xlrec =
		(xl_btree_mark_page_halfdead *) XLogRecGetData(reader);

	/* Block 1: parent page, remove downlink */
	if (block_id == 1)
	{
		OffsetNumber poffset;
		OffsetNumber nextoffset;
		ItemId		itemid;
		IndexTuple	itup;
		BlockNumber rightsib;

		poffset = xlrec->poffset;

		nextoffset = OffsetNumberNext(poffset);
		itemid = PageGetItemId(page, nextoffset);
		itup = (IndexTuple) PageGetItem(page, itemid);
		rightsib = BTreeTupleGetDownLink(itup);

		itemid = PageGetItemId(page, poffset);
		itup = (IndexTuple) PageGetItem(page, itemid);
		BTreeTupleSetDownLink(itup, rightsib);
		nextoffset = OffsetNumberNext(poffset);
		PageIndexTupleDelete(page, nextoffset);

		PageSetLSN(page, lsn);
		return 0;
	}

	/* Block 0: leaf page, rewrite as halfdead */
	if (block_id == 0)
	{
		BTPageOpaque pageop;
		IndexTupleData trunctuple;

		_bt_pageinit(page, BLCKSZ);
		pageop = BTPageGetOpaque(page);

		pageop->btpo_prev = xlrec->leftblk;
		pageop->btpo_next = xlrec->rightblk;
		pageop->btpo_level = 0;
		pageop->btpo_flags = BTP_HALF_DEAD | BTP_LEAF;
		pageop->btpo_cycleid = 0;

		/*
		 * Construct a dummy high key item that points to top parent page
		 * (InvalidBlockNumber when the top parent is the leaf itself).
		 */
		MemSet(&trunctuple, 0, sizeof(IndexTupleData));
		trunctuple.t_info = sizeof(IndexTupleData);
		BTreeTupleSetTopParent(&trunctuple, xlrec->topparent);

		if (PageAddItem(page, (Item) &trunctuple, sizeof(IndexTupleData),
						P_HIKEY, false, false) == InvalidOffsetNumber)
			return -1;

		PageSetLSN(page, lsn);
		return 0;
	}

	PageSetLSN(page, lsn);
	return 0;
}


/* ================================================================
 * Btree redo: UNLINK_PAGE / UNLINK_PAGE_META
 *
 * Block 0 = target page: rewrite as empty deleted page
 * Block 1 = left sibling: fix right-link
 * Block 2 = right sibling: fix left-link
 * Block 3 = leaf page (when deleting internal): update halfdead
 * Block 4 = meta page (UNLINK_PAGE_META only)
 * ================================================================
 */
static int
strata_btree_redo_unlink_page(char *page, XLogReaderState *reader,
							  int block_id, XLogRecPtr lsn)
{
	uint8		info = reader->record->header.xl_info & ~XLR_INFO_MASK;
	xl_btree_unlink_page *xlrec =
		(xl_btree_unlink_page *) XLogRecGetData(reader);
	BlockNumber leftsib = xlrec->leftsib;
	BlockNumber rightsib = xlrec->rightsib;
	uint32		level = xlrec->level;
	bool		isleaf = (level == 0);

	/* Block 1: left sibling, fix right-link */
	if (block_id == 1)
	{
		BTPageOpaque pageop = BTPageGetOpaque(page);

		pageop->btpo_next = rightsib;
		PageSetLSN(page, lsn);
		return 0;
	}

	/* Block 0: target page, rewrite as empty deleted page */
	if (block_id == 0)
	{
		BTPageOpaque pageop;

		_bt_pageinit(page, BLCKSZ);
		pageop = BTPageGetOpaque(page);

		pageop->btpo_prev = leftsib;
		pageop->btpo_next = rightsib;
		pageop->btpo_level = level;
		BTPageSetDeleted(page, xlrec->safexid);
		if (isleaf)
			pageop->btpo_flags |= BTP_LEAF;
		pageop->btpo_cycleid = 0;

		PageSetLSN(page, lsn);
		return 0;
	}

	/* Block 2: right sibling, fix left-link */
	if (block_id == 2)
	{
		BTPageOpaque pageop = BTPageGetOpaque(page);

		pageop->btpo_prev = leftsib;
		PageSetLSN(page, lsn);
		return 0;
	}

	/*
	 * Block 3: leaf page, when deleting an internal page, the leaf
	 * half-dead page needs to be updated with the next child down.
	 */
	if (block_id == 3)
	{
		BTPageOpaque pageop;
		IndexTupleData trunctuple;

		Assert(!isleaf);

		_bt_pageinit(page, BLCKSZ);
		pageop = BTPageGetOpaque(page);

		pageop->btpo_flags = BTP_HALF_DEAD | BTP_LEAF;
		pageop->btpo_prev = xlrec->leafleftsib;
		pageop->btpo_next = xlrec->leafrightsib;
		pageop->btpo_level = 0;
		pageop->btpo_cycleid = 0;

		/* Add a dummy hikey */
		MemSet(&trunctuple, 0, sizeof(IndexTupleData));
		trunctuple.t_info = sizeof(IndexTupleData);
		BTreeTupleSetTopParent(&trunctuple, xlrec->leaftopparent);

		if (PageAddItem(page, (Item) &trunctuple, sizeof(IndexTupleData),
						P_HIKEY, false, false) == InvalidOffsetNumber)
			return -1;

		PageSetLSN(page, lsn);
		return 0;
	}

	/* Block 4: meta page (UNLINK_PAGE_META variant) */
	if (block_id == 4 && info == XLOG_BTREE_UNLINK_PAGE_META)
		return strata_bt_restore_meta(page, reader, block_id, lsn);

	PageSetLSN(page, lsn);
	return 0;
}


/* ================================================================
 * Btree redo: NEWROOT
 *
 * Block 0 = new root page: init and restore items
 * Block 1 = left child: clear INCOMPLETE_SPLIT (non-leaf)
 * Block 2 = meta page: restore
 * ================================================================
 */
static int
strata_btree_redo_newroot(char *page, XLogReaderState *reader,
						  int block_id, XLogRecPtr lsn)
{
	xl_btree_newroot *xlrec = (xl_btree_newroot *) XLogRecGetData(reader);

	/* Block 0: new root page */
	if (block_id == 0)
	{
		BTPageOpaque pageop;

		_bt_pageinit(page, BLCKSZ);
		pageop = BTPageGetOpaque(page);

		pageop->btpo_flags = BTP_ROOT;
		pageop->btpo_prev = pageop->btpo_next = P_NONE;
		pageop->btpo_level = xlrec->level;
		if (xlrec->level == 0)
			pageop->btpo_flags |= BTP_LEAF;
		pageop->btpo_cycleid = 0;

		if (xlrec->level > 0)
		{
			char   *ptr = reader->record->blocks[0].data;
			Size	len = reader->record->blocks[0].data_len;

			if (ptr && len > 0)
				strata_bt_restore_page(page, ptr, len);
		}

		PageSetLSN(page, lsn);
		return 0;
	}

	/* Block 1: left child, clear INCOMPLETE_SPLIT */
	if (block_id == 1)
	{
		BTPageOpaque pageop = BTPageGetOpaque(page);

		pageop->btpo_flags &= ~BTP_INCOMPLETE_SPLIT;
		PageSetLSN(page, lsn);
		return 0;
	}

	/* Block 2: meta page */
	if (block_id == 2)
		return strata_bt_restore_meta(page, reader, block_id, lsn);

	PageSetLSN(page, lsn);
	return 0;
}


/* ================================================================
 * Btree redo dispatcher
 * ================================================================
 */

static int
strata_btree_redo(char *page, XLogReaderState *reader,
				  int block_id, XLogRecPtr lsn)
{
	uint8		info = reader->record->header.xl_info & ~XLR_INFO_MASK;

	switch (info)
	{
		case XLOG_BTREE_INSERT_LEAF:
		case XLOG_BTREE_INSERT_UPPER:
		case XLOG_BTREE_INSERT_META:
		case XLOG_BTREE_INSERT_POST:
			return strata_btree_redo_insert(page, reader, block_id, lsn);

		case XLOG_BTREE_SPLIT_L:
		case XLOG_BTREE_SPLIT_R:
			return strata_btree_redo_split(page, reader, block_id, lsn);

		case XLOG_BTREE_DEDUP:
			return strata_btree_redo_dedup(page, reader, block_id, lsn);

		case XLOG_BTREE_VACUUM:
			return strata_btree_redo_vacuum(page, reader, block_id, lsn);

		case XLOG_BTREE_DELETE:
			return strata_btree_redo_delete(page, reader, block_id, lsn);

		case XLOG_BTREE_MARK_PAGE_HALFDEAD:
			return strata_btree_redo_mark_page_halfdead(page, reader,
														block_id, lsn);

		case XLOG_BTREE_UNLINK_PAGE:
		case XLOG_BTREE_UNLINK_PAGE_META:
			return strata_btree_redo_unlink_page(page, reader,
												 block_id, lsn);

		case XLOG_BTREE_NEWROOT:
			return strata_btree_redo_newroot(page, reader, block_id, lsn);

		case XLOG_BTREE_REUSE_PAGE:
			/* No page modifications; standby conflict resolution only */
			return 0;

		case XLOG_BTREE_META_CLEANUP:
			return strata_bt_restore_meta(page, reader, block_id, lsn);

		default:
			elog(WARNING, "strata redo: unsupported btree op 0x%02X", info);
			return -1;
	}
}


/* ================================================================
 * Core: decode + dispatch
 * ================================================================
 */

/*
 * Find which block_id in the decoded record matches our target block.
 * Returns the block_id (0..max_block_id), or -1 if not found.
 */
static int
strata_find_target_block(DecodedXLogRecord *decoded, StrataRedoContext *ctx)
{
	int		i;

	for (i = 0; i <= decoded->max_block_id; i++)
	{
		DecodedBkpBlock *blk = &decoded->blocks[i];

		if (!blk->in_use)
			continue;

		if (blk->rlocator.spcOid == ctx->spcOid &&
			blk->rlocator.dbOid == ctx->dbOid &&
			blk->rlocator.relNumber == ctx->relNumber &&
			blk->forknum == ctx->forknum &&
			blk->blkno == ctx->blkno)
			return i;
	}

	return -1;
}

int
StrataRedoApply(char *page,
				const char *record_data, uint32 record_len,
				XLogRecPtr lsn, void *arg)
{
	StrataRedoContext  *ctx = (StrataRedoContext *) arg;
	XLogRecord		   *record;
	DecodedXLogRecord  *decoded;
	size_t				required;
	char			   *errmsg = NULL;
	int					block_id;
	uint8				rmid;

	if (ctx == NULL)
		return -1;

	/* Lazy initialization on first use */
	strata_redo_ensure_init();

	record = (XLogRecord *) record_data;

	if (record_len < SizeOfXLogRecord || record->xl_tot_len > record_len)
		return -1;

	/* Decode the WAL record */
	required = DecodeXLogRecordRequiredSpace(record->xl_tot_len);
	if (required > REDO_DECODE_BUFSIZE)
	{
		/* Large record; use palloc */
		decoded = (DecodedXLogRecord *) palloc0(required);
	}
	else
	{
		decoded = (DecodedXLogRecord *) redo_decode_buf;
		memset(decoded, 0, required);
	}

	if (!DecodeXLogRecord(redo_reader, decoded, record, lsn, &errmsg))
	{
		elog(WARNING, "strata redo: decode failed: %s", errmsg ? errmsg : "unknown");
		if ((char *) decoded != redo_decode_buf)
			pfree(decoded);
		return -1;
	}

	/* Point the reader at the decoded record so accessor macros work */
	redo_reader->record = decoded;
	redo_reader->ReadRecPtr = decoded->lsn;
	redo_reader->EndRecPtr = decoded->next_lsn;

	/* Find the target block in the record */
	block_id = strata_find_target_block(decoded, ctx);
	if (block_id < 0)
	{
		/* Target block not in this record; shouldn't happen */
		elog(WARNING, "strata redo: target block %u/%u/%u fork %d blk %u not in record",
			 ctx->spcOid, ctx->dbOid, ctx->relNumber,
			 ctx->forknum, ctx->blkno);
		if ((char *) decoded != redo_decode_buf)
			pfree(decoded);
		return -1;
	}

	/* Check for full page image first */
	if (decoded->blocks[block_id].has_image &&
		decoded->blocks[block_id].apply_image)
	{
		if (!RestoreBlockImage(redo_reader, block_id, page))
		{
			elog(WARNING, "strata redo: RestoreBlockImage failed");
			if ((char *) decoded != redo_decode_buf)
				pfree(decoded);
			return -1;
		}
		if ((char *) decoded != redo_decode_buf)
			pfree(decoded);
		return 0;
	}

	/* Dispatch rmgr id, needed before WILL_INIT check */
	rmid = record->xl_rmid;

	/* Initialize the page for WILL_INIT records with the correct
	 * special-area size per access method. */
	if (decoded->blocks[block_id].flags & BKPBLOCK_WILL_INIT)
	{
		Size	special_size;

		switch (rmid)
		{
			case RM_HEAP_ID:
			case RM_HEAP2_ID:
				special_size = 0;
				break;
			case RM_BTREE_ID:
				special_size = sizeof(BTPageOpaqueData);
				break;
			case RM_SEQ_ID:
				special_size = sizeof(StrataSequenceMagic);
				break;
			default:
				elog(WARNING, "strata: cannot replay WAL for resource manager \"%s\" (rmgr %u) -- "
					 "page init for rel %u/%u/%u fork %d blk %u; "
					 "this resource manager is not yet supported by the strata redo engine "
					 "and will be supported in a future release",
					 RmgrTable[rmid].rm_name ? RmgrTable[rmid].rm_name : "unknown",
					 rmid, ctx->spcOid, ctx->dbOid, ctx->relNumber,
					 ctx->forknum, ctx->blkno);
				if ((char *) decoded != redo_decode_buf)
					pfree(decoded);
				return -1;
		}

		PageInit(page, BLCKSZ, special_size);
	}

	{
		int		rc;

		switch (rmid)
		{
			case RM_HEAP_ID:
				rc = strata_heap_redo(page, redo_reader, block_id, lsn, arg);
				break;
			case RM_HEAP2_ID:
				rc = strata_heap2_redo(page, redo_reader, block_id, lsn, arg);
				break;
			case RM_BTREE_ID:
				rc = strata_btree_redo(page, redo_reader, block_id, lsn);
				break;
			case RM_SEQ_ID:
				{
					/*
					 * Sequence redo: reinitialize page with sequence magic
					 * and add the tuple data.  Mirrors seq_redo() in
					 * commands/sequence.c.
					 */
					StrataSequenceMagic *sm;
					char	   *item;
					Size		itemsz;
					xl_seq_rec *xlrec;

					xlrec = (xl_seq_rec *) XLogRecGetData(redo_reader);
					item = (char *) xlrec + sizeof(xl_seq_rec);
					itemsz = XLogRecGetDataLen(redo_reader) - sizeof(xl_seq_rec);

					PageInit(page, BLCKSZ, sizeof(StrataSequenceMagic));
					sm = (StrataSequenceMagic *) PageGetSpecialPointer(page);
					sm->magic = STRATA_SEQ_MAGIC;

					if (PageAddItem(page, (Item) item, itemsz,
									FirstOffsetNumber, false, false) == InvalidOffsetNumber)
					{
						elog(WARNING, "strata redo: seq_redo failed to add item");
						rc = -1;
					}
					else
					{
						PageSetLSN(page, lsn);
						rc = 0;
					}
				}
				break;
			default:
				/*
				 * Unsupported rmgr delta: cannot apply.  FPIs are handled
				 * earlier in StrataReconstructPage and never reach here,
				 * so this is a genuine delta we cannot replay.  Return -1
				 * so StrataReconstructPage reports failure (raises ERROR
				 * in Time Travel mode).
				 */
				elog(WARNING, "strata: cannot replay WAL for resource manager \"%s\" (rmgr %u) -- "
					 "delta for rel %u/%u/%u fork %d blk %u; "
					 "this resource manager is not yet supported by the strata redo engine "
					 "and will be supported in a future release",
					 RmgrTable[rmid].rm_name ? RmgrTable[rmid].rm_name : "unknown",
					 rmid, ctx->spcOid, ctx->dbOid, ctx->relNumber,
					 ctx->forknum, ctx->blkno);
				rc = -1;
				break;
		}

		if ((char *) decoded != redo_decode_buf)
			pfree(decoded);
		return rc;
	}
}


/* ================================================================
 * Init / Shutdown
 * ================================================================
 */

/*
 * Lazy initialization: called on first redo request.
 * We can't initialize during strata_init() because some PG subsystems
 * (memory contexts, wal_segment_size GUC) may not be ready yet.
 */
static void
strata_redo_ensure_init(void)
{
	MemoryContext oldcxt;

	if (redo_reader != NULL)
		return;

	/*
	 * The reader lives for the whole backend, but the first reconstruction
	 * can happen inside query execution (e.g. read verification), where
	 * CurrentMemoryContext is per-query.  Allocate in TopMemoryContext so
	 * the reader and its internal buffers (errormsg_buf, readRecordBuf)
	 * do not become dangling when that query's context is destroyed.
	 */
	oldcxt = MemoryContextSwitchTo(TopMemoryContext);
	redo_reader = XLogReaderAllocate(wal_segment_size, NULL,
									XL_ROUTINE(.segment_close = strata_redo_segment_close),
									NULL);
	MemoryContextSwitchTo(oldcxt);
	if (redo_reader == NULL)
		elog(ERROR, "strata redo: failed to allocate XLogReaderState");

	redo_decode_buf = MemoryContextAllocZero(TopMemoryContext,
											 REDO_DECODE_BUFSIZE);
}

void
StrataRedoInit(void)
{
	/*
	 * Reset stale pointers inherited from the postmaster via fork.
	 *
	 * The redo engine may have been initialized in the postmaster during
	 * DBASE_COPY reconstruction at startup.  After fork, the child backend
	 * inherits the static pointers but the underlying palloc'd memory is
	 * from the postmaster's context and may be invalid.  Reset to NULL so
	 * strata_redo_ensure_init() re-allocates in the backend's own context.
	 */
	redo_reader = NULL;
	redo_decode_buf = NULL;
}

void
StrataRedoShutdown(void)
{
	if (redo_reader != NULL)
	{
		XLogReaderFree(redo_reader);
		redo_reader = NULL;
	}
	if (redo_decode_buf != NULL)
	{
		pfree(redo_decode_buf);
		redo_decode_buf = NULL;
	}
}
