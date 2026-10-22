/*-------------------------------------------------------------------------
 *
 * strata_verify.c
 *	  Read verification: cross-check md.c pages against strata layer
 *	  reconstruction.
 *
 *	  A page read from md is compared against the same page
 *	  reconstructed from strata layers at the page's own pd_lsn -- the
 *	  LSN of its last WAL-logged change, which the layer store must be
 *	  able to reproduce exactly.  Fields that are legitimately modified
 *	  without WAL (hint bits, prune hints, index kill bits, checksums)
 *	  are masked out of both copies before comparing.
 *
 *	  Verification is a checking facility: pages that cannot be
 *	  verified (not yet ingested, unsupported resource manager, no
 *	  layer data) are skipped and counted, never failed.  A mismatch on
 *	  a page that DID reconstruct is a redo-engine or ingest bug and is
 *	  reported at the level selected by strata_verify_reads.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_verify.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/bufmask.h"
#include "access/gist.h"
#include "access/hash.h"
#include "access/heapam_xlog.h"
#include "access/htup_details.h"
#include "access/nbtree.h"
#include "access/nbtxlog.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "common/pg_prng.h"
#include "miscadmin.h"
#include "storage/bufmgr.h"
#include "storage/bufpage.h"
#include "storage/smgr.h"
#include "storage/strata/strata_global.h"
#include "storage/strata/strata_key.h"
#include "storage/strata/strata_reconstruct.h"
#include "storage/strata/strata_redo.h"
#include "storage/strata/strata_timetravel.h"
#include "storage/strata/strata_verify.h"

/* GUC variables */
int			strata_verify_reads = STRATA_VERIFY_OFF;
double		strata_verify_sample = 1.0;

/* Skip/mismatch counters (per backend; diagnostics) */
static uint64 verify_pages_checked = 0;
static uint64 verify_pages_skipped = 0;
static uint64 verify_pages_mismatched = 0;

#ifdef USE_ASSERT_CHECKING
/*
 * Debug flag: when true, flip one byte of the reconstructed page before
 * the comparison so the mismatch path can be exercised by tests.  The
 * inject clears the flag so it fires exactly once.  Per-process BSS
 * flag, same scoping rules as strata_debug_fail_version_alloc.
 */
bool		strata_debug_verify_corrupt = false;
#endif

/*
 * strata_verify_normalize -- mask non-WAL-reproducible fields in place.
 *
 * The md copy of a page can legitimately differ from its
 * WAL-reproducible state: hint bits set without WAL, command ids that
 * redo replaces with FirstCommandId, hole-compressed full-page images
 * restoring the pd_lower..pd_upper gap as zeros, kill bits on index
 * items, PD_ALL_VISIBLE set without advancing the page LSN, and stale
 * checksums.  This is exactly the problem wal_consistency_checking
 * solves with the per-resource-manager mask functions, so reuse them.
 *
 * The page's resource manager is inferred from the special-space
 * size: heap pages have none (pd_special == BLCKSZ) and nbtree pages
 * carry a BTPageOpaqueData.  StrataVerifyPage admits only those two
 * layouts, so any other size here means the layout bounds check above
 * passed on a page that is not ours to judge; mask conservatively.
 */
static void
strata_verify_normalize(Page page, BlockNumber blkno)
{
	PageHeader	hdr = (PageHeader) page;

	/* Sanity-bound the layout before the mask functions walk it */
	if (hdr->pd_lower < SizeOfPageHeaderData || hdr->pd_lower > BLCKSZ ||
		hdr->pd_upper > BLCKSZ || hdr->pd_special > BLCKSZ ||
		hdr->pd_lower > hdr->pd_upper || hdr->pd_upper > hdr->pd_special)
	{
		hdr->pd_checksum = 0;
		return;
	}

	if (hdr->pd_special == BLCKSZ)
		heap_mask((char *) page, blkno);
	else if (hdr->pd_special == BLCKSZ - MAXALIGN(sizeof(BTPageOpaqueData)))
		btree_mask((char *) page, blkno);
	else
	{
		mask_page_hint_bits(page);
		mask_unused_space(page);
	}

	/* mask functions leave pd_checksum alone; it is never reproducible */
	hdr->pd_checksum = 0;
}

/*
 * StrataVerifyPage -- verify one md-served page against reconstruction.
 */
bool
StrataVerifyPage(RelFileLocator rlocator, ForkNumber forknum,
				 BlockNumber blkno, const char *page)
{
	XLogRecPtr	page_lsn;
	StrataKey	key;
	StrataRedoContext ctx;
	char	   *md_copy;
	char	   *rebuilt;
	bool		match;

	/* New (all-zero) pages have nothing WAL-reproducible to check */
	if (PageIsNew((Page) page))
	{
		verify_pages_skipped++;
		return true;
	}

	page_lsn = PageGetLSN((Page) page);

	/*
	 * Skip pages without an LSN and pages whose last change has not
	 * been ingested yet: reconstruction at the page's LSN needs every
	 * entry up to it.
	 */
	if (XLogRecPtrIsInvalid(page_lsn) ||
		page_lsn > StrataGlobal->ingested_lsn)
	{
		verify_pages_skipped++;
		return true;
	}

	/*
	 * Only page layouts whose non-WAL changes the masking understands
	 * can be verified: heap (no special space) and nbtree.  Other AMs
	 * may reconstruct "successfully" from full-page images alone, yet
	 * set hint-style bits without WAL in layouts the masking here does
	 * not understand, producing false mismatches.  Hash and GiST pages
	 * share nbtree's special-space size and are told apart by the page
	 * id stamped in the last two bytes.
	 *
	 * Sequence pages are excluded on purpose: nextval logs the values
	 * it will hand out next but writes the current ones to the page,
	 * so the page never equals its own WAL record.  Their 8-byte
	 * special space is also the size GIN, BRIN and SP-GiST use.
	 */
	{
		uint16		special = ((PageHeader) page)->pd_special;

		if (special != BLCKSZ &&
			special != BLCKSZ - MAXALIGN(sizeof(BTPageOpaqueData)))
		{
			verify_pages_skipped++;
			return true;
		}

		if (special == BLCKSZ - MAXALIGN(sizeof(BTPageOpaqueData)))
		{
			uint16		page_id =
				*((const uint16 *) (page + BLCKSZ - sizeof(uint16)));

			if (page_id == HASHO_PAGE_ID || page_id == GIST_PAGE_ID)
			{
				verify_pages_skipped++;
				return true;
			}
		}
	}

	md_copy = palloc(BLCKSZ);
	rebuilt = palloc(BLCKSZ);
	memcpy(md_copy, page, BLCKSZ);

	key = StrataRelFileLocatorBlockKey(rlocator, forknum, blkno);

	ctx.spcOid = rlocator.spcOid;
	ctx.dbOid = rlocator.dbOid;
	ctx.relNumber = rlocator.relNumber;
	ctx.forknum = forknum;
	ctx.blkno = blkno;
	ctx.request_lsn = page_lsn;

	if (!StrataReconstructPage(&key, page_lsn, rebuilt,
							   StrataRedoApply, &ctx))
	{
		/*
		 * No layer data at this LSN, or the page's resource manager is
		 * not supported by the redo engine yet.  Both are coverage
		 * gaps, not divergence: count and skip.  (When unsupported
		 * index AMs are rejected at CREATE time, the redo-failed case
		 * can be promoted to a reported failure.)
		 */
		verify_pages_skipped++;
		pfree(md_copy);
		pfree(rebuilt);
		return true;
	}

#ifdef USE_ASSERT_CHECKING
	if (strata_debug_verify_corrupt)
	{
		rebuilt[BLCKSZ / 2] ^= 0xFF;
		strata_debug_verify_corrupt = false;
	}
#endif

	strata_verify_normalize((Page) md_copy, blkno);
	strata_verify_normalize((Page) rebuilt, blkno);

	match = (memcmp(md_copy, rebuilt, BLCKSZ) == 0);
	verify_pages_checked++;

	if (!match)
	{
		int			first_diff = -1;
		int			last_diff = -1;
		int			ndiff = 0;
		PageHeader	mh = (PageHeader) md_copy;
		PageHeader	rh = (PageHeader) rebuilt;

		for (int i = 0; i < BLCKSZ; i++)
		{
			if (md_copy[i] != rebuilt[i])
			{
				if (first_diff < 0)
					first_diff = i;
				last_diff = i;
				ndiff++;
			}
		}

		verify_pages_mismatched++;

		ereport(strata_verify_reads == STRATA_VERIFY_ERROR ? ERROR : WARNING,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("strata verify: reconstruction mismatch on page %u/%u/%u fork %d blk %u at LSN %X/%X",
						rlocator.spcOid, rlocator.dbOid, rlocator.relNumber,
						forknum, blkno, LSN_FORMAT_ARGS(page_lsn)),
				 errdetail("%d byte(s) differ in offsets [%d, %d] (first: md 0x%02x vs reconstructed 0x%02x); "
						   "md lower/upper/special %u/%u/%u, reconstructed %u/%u/%u.",
						   ndiff, first_diff, last_diff,
						   (unsigned char) md_copy[first_diff],
						   (unsigned char) rebuilt[first_diff],
						   mh->pd_lower, mh->pd_upper, mh->pd_special,
						   rh->pd_lower, rh->pd_upper, rh->pd_special),
				 errhint("The strata redo engine or WAL ingest produced a page that "
						 "does not match the authoritative md copy.")));
	}

	pfree(md_copy);
	pfree(rebuilt);
	return match;
}

/*
 * StrataVerifyReadBuffers -- verify the pages read by an operation.
 *
 * Called at the end of WaitReadBuffers, when every buffer of the
 * operation is valid and pinned by the caller.  Each page is copied
 * out under a share content lock so a concurrent writer cannot modify
 * it between reading pd_lsn and comparing.
 */
void
StrataVerifyReadBuffers(ReadBuffersOperation *operation)
{
	RelFileLocator rlocator;

	if (strata_verify_reads == STRATA_VERIFY_OFF)
		return;
	if (!strata_enabled || StrataGlobal == NULL || StrataWorkBufs == NULL)
		return;

	/* Only WAL-logged relation data can be reproduced from layers */
	if (operation->persistence != RELPERSISTENCE_PERMANENT)
		return;

	/*
	 * The FSM fork is not WAL-logged.  The VM fork is WAL-logged but
	 * bit-clearing operations are side effects of heap records with no
	 * delta keyed to the VM page yet, so VM pages are not reproducible
	 * until those deltas are synthesized at ingest.
	 */
	if (operation->forknum != MAIN_FORKNUM)
		return;

	/* Time Travel reads ARE reconstructions; nothing to cross-check */
	if (StrataTimeTravelActive())
		return;

	/*
	 * During recovery, redo modifies pages ahead of strata ingest;
	 * comparing here would race the two pipelines.
	 */
	if (RecoveryInProgress())
		return;

	/* Not usable outside a transaction (reconstruction pallocs) */
	if (!IsTransactionState())
		return;

	if (strata_verify_sample < 1.0 &&
		pg_prng_double(&pg_global_prng_state) >= strata_verify_sample)
		return;

	rlocator = operation->smgr->smgr_rlocator.locator;

	for (int i = 0; i < operation->nblocks; i++)
	{
		Buffer		buf = operation->buffers[i];
		Page		page;

		if (!BufferIsValid(buf) || BufferIsLocal(buf))
			continue;

		/*
		 * Copy the page under a share content lock so pd_lsn and the
		 * contents are consistent, then verify the copy unlocked.
		 */
		LockBuffer(buf, BUFFER_LOCK_SHARE);
		page = BufferGetPage(buf);
		memcpy(StrataWorkBufs->reconstruct_page, page, BLCKSZ);
		LockBuffer(buf, BUFFER_LOCK_UNLOCK);

		StrataVerifyPage(rlocator, operation->forknum,
						 operation->blocknum + i,
						 StrataWorkBufs->reconstruct_page);
	}
}
