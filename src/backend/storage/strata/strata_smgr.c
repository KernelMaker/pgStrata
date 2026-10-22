/*-------------------------------------------------------------------------
 *
 * strata_smgr.c
 *	  Strata storage manager -- implements the f_smgr function table.
 *
 *	  Strata runs as a complete parallel storage engine alongside md.c.
 *	  md.c remains the safe default for all main-timeline I/O.  Strata
 *	  captures everything via WAL ingest and smgr ops, maintaining full
 *	  self-sufficiency: it tracks relation sizes, serves reads from
 *	  layers (in-memory and on-disk), and handles extends/truncates.
 *
 *	  Relation size metadata is stored as StrataRelSizeKey entries
 *	  (field6=0xFFFFFFFF) with 4-byte big-endian nblocks blob values.
 *	  Written by smgr ops (create/extend/truncate) and reinforced by
 *	  the WAL ingest callback.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_smgr.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/transam.h"
#include "access/xlog.h"
#include "access/xlogdefs.h"
#include "access/xlogrecovery.h"
#include "miscadmin.h"
#include "storage/bufpage.h"
#include "storage/checksum.h"
#include "storage/lwlock.h"
#include "storage/md.h"
#include "storage/smgr.h"
#include "storage/strata/strata_delta_layer.h"
#include "storage/strata/strata_global.h"
#include "storage/strata/strata_memtable.h"
#include "storage/strata/strata_key.h"
#include "storage/strata/strata_filemap.h"
#include "storage/strata/strata_reconstruct.h"
#include "storage/strata/strata_redo.h"
#include "storage/strata/strata_relsize.h"
#include "storage/strata/strata_smgr.h"
#include "storage/strata/strata_timetravel.h"

/* ----------------------------------------------------------------
 *	Helper: get the current WAL LSN for capturing writes
 *
 *	During normal operation use GetInsertRecPtr().  During recovery
 *	use GetXLogReplayRecPtr().  Before any WAL exists, return 1 as
 *	a sentinel so entries still sort correctly.
 * ----------------------------------------------------------------
 */
static XLogRecPtr
strata_get_current_lsn(void)
{
	XLogRecPtr	lsn;

	if (RecoveryInProgress())
	{
		lsn = GetXLogReplayRecPtr(NULL);
		if (lsn == InvalidXLogRecPtr)
			lsn = 1;
	}
	else
	{
		lsn = GetInsertRecPtr();
		if (lsn == InvalidXLogRecPtr)
			lsn = 1;
	}

	return lsn;
}

/* ----------------------------------------------------------------
 *	Helper: get the request LSN for layer lookups
 *
 *	In Time Travel mode, use the target LSN.
 *	Otherwise, use the current WAL LSN.
 * ----------------------------------------------------------------
 */
static XLogRecPtr
strata_get_request_lsn(void)
{
	if (StrataTimeTravelActive())
		return StrataTimeTravelLsn();
	return strata_get_current_lsn();
}


/* ----------------------------------------------------------------
 *	strata_init -- Per-backend initialization
 * ----------------------------------------------------------------
 */
void
strata_init(void)
{
	/* Initialize md.c first -- needed for fallback reads */
	mdinit();

	/* Per-backend strata initialization */
	StrataGlobalBackendInit();

	/* Initialize WAL redo engine for page reconstruction */
	StrataRedoInit();
}


/* ----------------------------------------------------------------
 *	strata_open -- Initialize SMgrRelation for strata use.
 *
 *	In normal mode, forward to mdopen() which initializes
 *	md_num_open_segs.  In Time Travel mode the underlying file
 *	may have been dropped after the target LSN, so we must not
 *	touch md.c; instead we zero-initialize the md bookkeeping
 *	fields ourselves so that a later mdclose() (called via
 *	strata_close during SMgrRelation teardown) is a safe no-op.
 *
 *	Without this initialization, the fields retain whatever garbage
 *	the hash table allocator left in the reused entry, and mdclose()
 *	would iterate a bogus md_num_open_segs count.
 * ----------------------------------------------------------------
 */
void
strata_open(SMgrRelation reln)
{
	if (StrataTimeTravelActive())
	{
		for (int forknum = 0; forknum <= MAX_FORKNUM; forknum++)
			reln->md_num_open_segs[forknum] = 0;
		return;
	}

	mdopen(reln);
}


/* ----------------------------------------------------------------
 *	strata_close -- No-op for strata
 *
 *	Forward to md.c to release file descriptors.
 * ----------------------------------------------------------------
 */
void
strata_close(SMgrRelation reln, ForkNumber forknum)
{
	mdclose(reln, forknum);
}


/* ----------------------------------------------------------------
 *	strata_create -- Create a new relation fork
 *
 *	Forward to md.c.  Relation size tracking is handled by WAL
 *	ingest: the XLOG_SMGR_CREATE record triggers the record-level
 *	hook which writes StrataRelSizeKey(nblocks=0) to the layer.
 * ----------------------------------------------------------------
 */
void
strata_create(SMgrRelation reln, ForkNumber forknum, bool isRedo)
{
	RelFileLocator	rlocator = reln->smgr_rlocator.locator;

	if (StrataTimeTravelActive())
		ereport(ERROR,
				(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),
				 errmsg("cannot modify data in Time Travel mode")));

	mdcreate(reln, forknum, isRedo);

	/*
	 * No layer write here.  With async WAL ingest, layer entries are
	 * created exclusively by the WAL reader: StrataIngestSmgrCreate
	 * writes relsize=0 at the XLOG_SMGR_CREATE record's EndRecPtr.
	 *
	 * Previously this function wrote relsize=0 using GetInsertRecPtr()
	 * as the LSN.  That created phantom entries at LSNs preceding the
	 * actual WAL record; strata_exists at a historical LSN would
	 * wrongly report the relation as existing before it was created.
	 *
	 * FSM/VM forks created during redo without WAL logging get their
	 * relsize entries from per-block WAL ingest when data pages are
	 * first written to those forks.
	 */

	/*
	 * During redo, skip cache update.  PG's redo calls smgrcreate
	 * defensively for every fork it touches, including existing
	 * relations.  Creating a cache entry with nblocks=1 would
	 * corrupt the cache.
	 */
	if (!isRedo)
		StrataRelSizeCacheSet(rlocator.spcOid, rlocator.dbOid,
							  rlocator.relNumber, forknum, 0);
}


/* ----------------------------------------------------------------
 *	strata_exists -- Does the relation fork exist?
 *
 *	Normal mode: md.c is authoritative for current state.
 *	Time Travel: search layers for the relsize key at the target
 *	LSN; a relation dropped after that LSN exists in layers but
 *	not in md.c, so md must not be consulted.
 *
 *	[Zhao] TODO (DONE): Inconsistent fallback: strata_nblocks does
 *	cache → layer search → 0, but strata_exists does cache → md.c,
 *	skipping layers entirely.  Harmless now (md.c always has the
 *	files), but Phase 4 Time Travel needs layer search here too:
 *	a relation dropped after the target LSN won't be in md.c but
 *	will be in layers.  Add StrataReconstructPage fallback like
 *	strata_nblocks step 2.
 *	FIXED: Added layer search (step 2) matching strata_nblocks
 *	pattern.  Time Travel mode skips md.c fallback.
 *	Updated again with md-first routing: normal mode now asks md.c
 *	directly (the shmem cache and layer keys lag async ingest and
 *	are only correct for the Time Travel path).
 * ----------------------------------------------------------------
 */
bool
strata_exists(SMgrRelation reln, ForkNumber forknum)
{
	RelFileLocator	rlocator = reln->smgr_rlocator.locator;

	if (!StrataTimeTravelActive())
		return mdexists(reln, forknum);

	/* Time Travel: search layers for the relsize key at the target LSN */
	if (StrataGetOpenLayer() != NULL && StrataWorkBufs != NULL)
	{
		StrataKey			key;
		XLogRecPtr			lsn;
		StrataRedoContext	ctx;

		key = StrataRelSizeKey(rlocator.spcOid, rlocator.dbOid,
							   rlocator.relNumber, forknum);
		lsn = strata_get_request_lsn();

		ctx.spcOid = rlocator.spcOid;
		ctx.dbOid = rlocator.dbOid;
		ctx.relNumber = rlocator.relNumber;
		ctx.forknum = forknum;
		ctx.blkno = STRATA_REL_SIZE_SENTINEL;
		ctx.request_lsn = lsn;

		if (StrataReconstructPage(&key, lsn,
								   StrataWorkBufs->reconstruct_page,
								   StrataRedoApply, &ctx))
			return true;	/* fork exists (even if nblocks==0) */

		if (StrataReconstructRedoFailed)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("strata: cannot reconstruct relsize for %u/%u/%u fork %d",
							rlocator.spcOid, rlocator.dbOid,
							rlocator.relNumber, forknum),
					 errdetail("Page reconstruction failed because the WAL resource manager "
							   "for this page is not yet supported by the strata redo engine. "
							   "See preceding WARNING for details."),
					 errhint("This will be supported in a future release.")));
	}

	return false;			/* not in layers at the target LSN */
}


/* ----------------------------------------------------------------
 *	strata_unlink -- Remove a relation fork
 *
 *	Forward to md.c.  WAL-level handling of relation drops
 *	is deferred to the WAL ingest record-level hook.
 * ----------------------------------------------------------------
 */
void
strata_unlink(RelFileLocatorBackend rlocator, ForkNumber forknum, bool isRedo)
{
	mdunlink(rlocator, forknum, isRedo);

	StrataRelSizeCacheRemove(rlocator.locator.spcOid,
							  rlocator.locator.dbOid,
							  rlocator.locator.relNumber,
							  forknum);
}


/* ----------------------------------------------------------------
 *	strata_extend -- Add a block to a relation fork
 *
 *	Forward to md.c.  Relation size and page data are tracked by
 *	WAL ingest (sole writer to layers).
 * ----------------------------------------------------------------
 */
void
strata_extend(SMgrRelation reln, ForkNumber forknum,
			  BlockNumber blocknum, const void *buffer, bool skipFsync)
{
	RelFileLocator	rlocator = reln->smgr_rlocator.locator;

	if (StrataTimeTravelActive())
		ereport(ERROR,
				(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),
				 errmsg("cannot modify data in Time Travel mode")));

	mdextend(reln, forknum, blocknum, buffer, skipFsync);

	StrataRelSizeCacheUpdate(rlocator.spcOid, rlocator.dbOid,
							  rlocator.relNumber, forknum, blocknum);
}


/* ----------------------------------------------------------------
 *	strata_zeroextend -- Add multiple zero-filled blocks
 *
 *	Forward to md.c.  Size tracking handled by WAL ingest.
 * ----------------------------------------------------------------
 */
void
strata_zeroextend(SMgrRelation reln, ForkNumber forknum,
				  BlockNumber blocknum, int nblocks, bool skipFsync)
{
	RelFileLocator	rlocator = reln->smgr_rlocator.locator;

	if (StrataTimeTravelActive())
		ereport(ERROR,
				(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),
				 errmsg("cannot modify data in Time Travel mode")));

	mdzeroextend(reln, forknum, blocknum, nblocks, skipFsync);

	StrataRelSizeCacheSet(rlocator.spcOid, rlocator.dbOid,
						   rlocator.relNumber, forknum,
						   blocknum + (BlockNumber) nblocks);
}


/* ----------------------------------------------------------------
 *	strata_prefetch -- Initiate asynchronous read
 *
 *	Normal-mode reads come from md.c, so the prefetch goes there too.
 *	Time Travel reads are layer reconstructions, which prefetch cannot
 *	help; report success without doing anything.
 * ----------------------------------------------------------------
 */
bool
strata_prefetch(SMgrRelation reln, ForkNumber forknum,
				BlockNumber blocknum, int nblocks)
{
	if (!StrataTimeTravelActive())
		return mdprefetch(reln, forknum, blocknum, nblocks);
	return true;
}


/* ----------------------------------------------------------------
 *	strata_maxcombine -- Max blocks combinable in one I/O
 *
 *	Normal mode: reads are served by md.c, so delegate and keep
 *	read combining fully effective.  Time Travel: return 1, since
 *	each block is reconstructed individually through the layer
 *	stack.
 * ----------------------------------------------------------------
 */
uint32
strata_maxcombine(SMgrRelation reln, ForkNumber forknum,
				  BlockNumber blocknum)
{
	if (StrataTimeTravelActive())
		return 1;

	return mdmaxcombine(reln, forknum, blocknum);
}


/* ----------------------------------------------------------------
 *	strata_readv -- Read blocks
 *
 *	Normal mode: serve from md.c, which holds the authoritative
 *	current copy of every page; layers are the history engine.
 *	(Buffered reads normally arrive via strata_startreadv/AIO, but
 *	any direct smgrreadv caller gets the same md data here.)
 *
 *	Time Travel: reconstruct each block at the target LSN from
 *	strata layers (in-memory + on-disk) using the WAL redo engine.
 *	No md.c fallback: md only has the current state, so a page that
 *	cannot be reconstructed is an error, never a silent fallback.
 *
 *	[Zhao] TODO (DONE): md.c fallback should be eliminated once all
 *	bootstrap data is seeded into layers (initdb hook or full
 *	relation page seeding).  Phase 4 Time Travel can't fall back
 *	to md.c (which only has the current state).
 *	FIXED: Time Travel mode errors instead of md.c fallback.
 *	Normal mode is served by md.c outright; reconstruction
 *	correctness is checked explicitly by read verification instead
 *	of implicitly by serving reconstructed pages.
 * ----------------------------------------------------------------
 */
void
strata_readv(SMgrRelation reln, ForkNumber forknum,
			 BlockNumber blocknum,
			 void **buffers, BlockNumber nblocks)
{
	RelFileLocator		rlocator = reln->smgr_rlocator.locator;
	XLogRecPtr			lsn;
	BlockNumber			i;

	if (!StrataTimeTravelActive())
	{
		mdreadv(reln, forknum, blocknum, buffers, nblocks);
		return;
	}

	/* Time Travel: all reads come from layer reconstruction */
	if (StrataGetOpenLayer() == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("strata: Time Travel read but strata layer not active")));

	lsn = strata_get_request_lsn();

	for (i = 0; i < nblocks; i++)
	{
		StrataKey			key;
		StrataRedoContext	ctx;

		/* Skip NULL buffers (already-read optimization) */
		if (buffers[i] == NULL)
			continue;

		key = StrataRelFileLocatorBlockKey(rlocator, forknum, blocknum + i);

		/* Set up redo context for reconstruction */
		ctx.spcOid = rlocator.spcOid;
		ctx.dbOid = rlocator.dbOid;
		ctx.relNumber = rlocator.relNumber;
		ctx.forknum = forknum;
		ctx.blkno = blocknum + i;
		ctx.request_lsn = lsn;

		/* Try full reconstruction from strata layers */
		if (StrataReconstructPage(&key, lsn,
								   (char *) buffers[i],
								   StrataRedoApply, &ctx))
		{
			/*
			 * Set correct page checksum.  The reconstructed page has
			 * a stale checksum from the FPI capture; PG expects the
			 * checksum to match when verifying pages from smgr reads.
			 */
			if (!PageIsNew((Page) buffers[i]))
				PageSetChecksumInplace((Page) buffers[i], blocknum + i);

			continue;
		}

		/*
		 * Reconstruction failed.  Distinguish "no data for this key at
		 * the target LSN" from "data exists but redo failed"; both are
		 * errors -- md.c only has current state and must never serve a
		 * historical read.
		 */
		if (StrataReconstructRedoFailed)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("strata: cannot reconstruct page %u/%u/%u fork %d blk %u at LSN %X/%X",
							rlocator.spcOid, rlocator.dbOid,
							rlocator.relNumber, forknum,
							blocknum + i,
							LSN_FORMAT_ARGS(lsn)),
					 errdetail("Page reconstruction failed because the WAL resource manager "
							   "for this page is not yet supported by the strata redo engine. "
							   "See preceding WARNING for details."),
					 errhint("This will be supported in a future release.")));

		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("strata: time travel cannot read page %u/%u/%u fork %d blk %u at historical LSN %X/%X",
						rlocator.spcOid, rlocator.dbOid,
						rlocator.relNumber, forknum,
						blocknum + i,
						LSN_FORMAT_ARGS(lsn)),
				 errdetail("The page has no data in strata layers at the target LSN.")));
	}
}


/* ----------------------------------------------------------------
 *	strata_startreadv -- Asynchronous read initiation
 *
 *	Delegate to md.c's async read.  This works because:
 *	- initdb data is in md.c files (fallback reads)
 *	- WAL-ingested data is also captured by strata_writev
 *	  which keeps md.c files in sync
 *
 *	[Zhao] TODO (DONE): This is the PRIMARY read path in PG18 (async I/O).
 *	It completely bypasses strata layers; all reads go to md.c.
 *	Phase 4 Time Travel must serve reads from layers at a historical
 *	LSN.  Need to implement layer-based async read or intercept
 *	and serve synchronously + complete AIO.  This is a critical
 *	gap for Time Travel.
 *	FIXED: bufmgr.c AsyncReadBuffers checks smgr_force_sync_reads
 *	flag (set by StrataTimeTravelSet).  When active, reads bypass
 *	AIO and go through smgrreadv → strata_readv → layer
 *	reconstruction.  Strata page reconstruction is multi-step
 *	(layer search + B-tree lookup + WAL redo) and cannot be
 *	expressed as a single preadv().
 * ----------------------------------------------------------------
 */
void
strata_startreadv(PgAioHandle *ioh,
				  SMgrRelation reln, ForkNumber forknum,
				  BlockNumber blocknum,
				  void **buffers, BlockNumber nblocks)
{
	/*
	 * Async reads go to md.c, which only has current data.  In Time
	 * Travel mode all reads must go through strata_readv (sync path)
	 * for layer reconstruction.  smgr_force_sync_reads is set by the
	 * TT GUC to ensure this; if we somehow get here, it's a bug.
	 */
	Assert(!StrataTimeTravelActive());
	if (StrataTimeTravelActive())
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("strata: async read path reached in Time Travel mode"),
				 errhint("Verify that smgr_force_sync_reads is enabled.")));

	mdstartreadv(ioh, reln, forknum, blocknum, buffers, nblocks);
}


/* ----------------------------------------------------------------
 *	strata_writev -- Write blocks via md.c
 *
 *	WAL ingest (at XLogInsert time) is the sole data capture path
 *	into strata layers.  WAL re-ingestion at startup handles the
 *	recovery case.  This function only forwards to md.c.
 * ----------------------------------------------------------------
 */
void
strata_writev(SMgrRelation reln, ForkNumber forknum,
			  BlockNumber blocknum,
			  const void **buffers, BlockNumber nblocks,
			  bool skipFsync)
{
	if (StrataTimeTravelActive())
		ereport(ERROR,
				(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),
				 errmsg("cannot modify data in Time Travel mode")));

	mdwritev(reln, forknum, blocknum, buffers, nblocks, skipFsync);
}


/* ----------------------------------------------------------------
 *	strata_writeback -- Advise kernel to write back a range
 *
 *	Pages are written through md.c, so the hint goes there.  A
 *	time-traveling session never dirties shared buffers and the
 *	checkpointer and bgwriter never time travel, so no TT process
 *	reaches this.
 * ----------------------------------------------------------------
 */
void
strata_writeback(SMgrRelation reln, ForkNumber forknum,
				 BlockNumber blocknum, BlockNumber nblocks)
{
	if (!StrataTimeTravelActive())
		mdwriteback(reln, forknum, blocknum, nblocks);
}


/* ----------------------------------------------------------------
 *	strata_nblocks -- Get number of blocks in a relation fork
 *
 *	Normal mode answers from md.c.  Time Travel uses
 *	StrataReconstructPage to search all layers (in-memory and
 *	on-disk) for the latest StrataRelSizeKey at the target LSN.
 * ----------------------------------------------------------------
 */
BlockNumber
strata_nblocks(SMgrRelation reln, ForkNumber forknum)
{
	RelFileLocator	rlocator = reln->smgr_rlocator.locator;

	BlockNumber		result;

	/*
	 * Normal mode: md.c is authoritative for current relation sizes.
	 * The shmem relsize cache and the layer relsize keys are maintained
	 * for Time Travel; they are fed by async WAL ingest and can lag the
	 * relation's true size, so they must not answer current-state
	 * queries.
	 *
	 * mdnblocks() also opens segment files via _mdfd_getseg() as a side
	 * effect, which mdtruncate() later relies on: strata_truncate runs
	 * inside a critical section (no palloc) and PG always calls
	 * smgrnblocks before truncating, so segments are open by then.
	 */
	if (!StrataTimeTravelActive())
		return mdnblocks(reln, forknum);

	/* Time Travel: search layers for the size key at the target LSN */
	if (StrataGetOpenLayer() != NULL && StrataWorkBufs != NULL)
	{
		StrataKey		key;
		XLogRecPtr		lsn;
		StrataRedoContext ctx;

		key = StrataRelSizeKey(rlocator.spcOid, rlocator.dbOid,
							   rlocator.relNumber, forknum);
		lsn = strata_get_request_lsn();

		ctx.spcOid = rlocator.spcOid;
		ctx.dbOid = rlocator.dbOid;
		ctx.relNumber = rlocator.relNumber;
		ctx.forknum = forknum;
		ctx.blkno = STRATA_REL_SIZE_SENTINEL;
		ctx.request_lsn = lsn;

		if (StrataReconstructPage(&key, lsn,
								   StrataWorkBufs->reconstruct_page,
								   StrataRedoApply, &ctx))
		{
			result = StrataDecodeNblocks(StrataWorkBufs->reconstruct_page);
			return result;
		}
	}

	/* Not in layers at the target LSN */
	if (StrataReconstructRedoFailed)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("strata: cannot reconstruct relsize for %u/%u/%u fork %d",
						rlocator.spcOid, rlocator.dbOid,
						rlocator.relNumber, forknum),
				 errdetail("Page reconstruction failed because the WAL resource manager "
						   "for this page is not yet supported by the strata redo engine. "
						   "See preceding WARNING for details."),
				 errhint("This will be supported in a future release.")));

	if (forknum == MAIN_FORKNUM)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("strata: relsize key %u/%u/%u fork %d not found in layers at LSN %X/%X",
						rlocator.spcOid, rlocator.dbOid,
						rlocator.relNumber, forknum,
						LSN_FORMAT_ARGS(strata_get_request_lsn()))));

	/*
	 * [Zhao] TODO: FSM/VM/INIT forks are created lazily by VACUUM,
	 * so their relsize keys may legitimately not exist at a
	 * historical LSN.  This WARNING is noisy during
	 * pg_database_size() scans.  Consider demoting to DEBUG1 or
	 * suppressing for non-MAIN forks once we confirm all MAIN fork
	 * relsize keys are reliably seeded.
	 */
	elog(WARNING, "strata: relsize key %u/%u/%u fork %d not found in layers at LSN %X/%X, returning 0",
		 rlocator.spcOid, rlocator.dbOid,
		 rlocator.relNumber, forknum,
		 LSN_FORMAT_ARGS(strata_get_request_lsn()));

	return 0;
}


/* ----------------------------------------------------------------
 *	strata_truncate -- Truncate a relation fork to nblocks
 *
 *	Forward to md.c.  The XLOG_SMGR_TRUNCATE record triggers
 *	the WAL ingest record-level hook which updates the size key.
 *
 *	Note: this runs inside a critical section (RelationTruncate
 *	holds START_CRIT_SECTION).  Cannot palloc here.  md.c segment
 *	files must already be open; strata_nblocks() ensures this
 *	by calling mdnblocks() as a side effect whenever segments
 *	are not yet open.  See the comment in strata_nblocks().
 * ----------------------------------------------------------------
 */
void
strata_truncate(SMgrRelation reln, ForkNumber forknum,
				BlockNumber old_nblocks, BlockNumber nblocks)
{
	RelFileLocator	rlocator = reln->smgr_rlocator.locator;

	if (StrataTimeTravelActive())
		ereport(ERROR,
				(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),
				 errmsg("cannot modify data in Time Travel mode")));

	mdtruncate(reln, forknum, old_nblocks, nblocks);

	StrataRelSizeCacheSet(rlocator.spcOid, rlocator.dbOid,
						   rlocator.relNumber, forknum, nblocks);
}


/* ----------------------------------------------------------------
 *	strata_immedsync -- Immediately sync a fork to disk
 *
 *	No-op for strata layer data.  Forward to md.c for its files.
 * ----------------------------------------------------------------
 */
void
strata_immedsync(SMgrRelation reln, ForkNumber forknum)
{
	mdimmedsync(reln, forknum);
}


/* ----------------------------------------------------------------
 *	strata_registersync -- Register for sync at next checkpoint
 *
 *	No-op for strata.  Forward to md.c for its sync tracking.
 * ----------------------------------------------------------------
 */
void
strata_registersync(SMgrRelation reln, ForkNumber forknum)
{
	mdregistersync(reln, forknum);
}


/* ----------------------------------------------------------------
 *	strata_fd -- Return a raw file descriptor
 *
 *	Normal mode: delegate to md.c.  This is what AIO worker
 *	processes use to reopen the relation before executing a staged
 *	read (smgr_aio_reopen), so it must work for every io_method.
 *
 *	Time Travel: not supported.  TT reads are multi-step layer
 *	reconstructions and bypass AIO entirely via
 *	smgr_force_sync_reads, so no TT read should ever need an fd.
 * ----------------------------------------------------------------
 */
int
strata_fd(SMgrRelation reln, ForkNumber forknum,
		  BlockNumber blocknum, uint32 *off)
{
	if (!StrataTimeTravelActive())
		return mdfd(reln, forknum, blocknum, off);

	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("strata storage does not support raw file descriptor access in Time Travel mode"),
			 errdetail("Time Travel reads are served from versioned layers via "
					   "synchronous reconstruction, not via direct file I/O."),
			 errhint("Verify that the session has smgr_force_sync_reads enabled "
					 "(set automatically by strata.travel_time).")));
	return -1;					/* keep compiler quiet */
}
