/*-------------------------------------------------------------------------
 *
 * strata_meta_ingest.c
 *	  Metadata ingest for the Strata storage engine.
 *
 *	  Captures checkpoint, relmapper, database directory, relation
 *	  directory, two-phase commit, and replication origin WAL records
 *	  into versioned layers.
 *
 *	  All ingest functions accept contiguous data buffers and use
 *	  StrataMemTablePut, safe inside critical sections.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_meta_ingest.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <dirent.h>
#include <sys/stat.h>
#include <unistd.h>

#include "access/xlog.h"
#include "catalog/pg_control.h"
#include "catalog/pg_tablespace.h"
#include "commands/dbcommands_xlog.h"
#include "common/relpath.h"
#include "replication/origin.h"
#include "utils/relmapper.h"
#include "port/pg_bswap.h"
#include "storage/bufpage.h"
#include "storage/strata/strata_flush.h"
#include "storage/strata/strata_global.h"
#include "storage/strata/strata_key.h"
#include "storage/strata/strata_memtable.h"
#include "storage/strata/strata_filemap.h"
#include "storage/strata/strata_reconstruct.h"
#include "storage/strata/strata_redo.h"
#include "storage/strata/strata_relsize.h"
#include "storage/strata/strata_meta_ingest.h"
#include "storage/strata/strata_slru_ingest.h"

/*
 * strata_count_rel_blocks --- count total blocks across all segment files
 *
 * PG splits relations into 1GB segment files: "12345", "12345.1", "12345.2",
 * etc.  stat() on the base file only returns the first segment's size.
 * This function sums sizes across all segments to get the true total.
 *
 * 'base_path' is the path to the base segment file (e.g., "base/1/12345").
 */
static BlockNumber
strata_count_rel_blocks(const char *base_path)
{
	struct stat		st;
	BlockNumber		nblocks;
	int				segno;
	char			seg_path[MAXPGPATH];

	if (stat(base_path, &st) != 0)
		return 0;
	nblocks = (BlockNumber) (st.st_size / BLCKSZ);

	for (segno = 1; ; segno++)
	{
		snprintf(seg_path, MAXPGPATH, "%s.%d", base_path, segno);
		if (stat(seg_path, &st) != 0)
			break;
		nblocks += (BlockNumber) (st.st_size / BLCKSZ);
	}

	return nblocks;
}

/*
 * strata_read_rel_page --- read one page from the correct segment file
 *
 * Returns BLCKSZ on success, or -1 on failure.
 * 'base_path' is the path to the base segment file.
 *
 * Caches the open fd across calls: *cached_fd / *cached_segno track the
 * currently open segment.  Caller must initialize *cached_fd = -1 before
 * the first call and close *cached_fd after the loop.
 */
static int
strata_read_rel_page(const char *base_path, BlockNumber blkno, char *buf,
					 int *cached_fd, int *cached_segno)
{
	int				segno = blkno / RELSEG_SIZE;
	BlockNumber		seg_blkno = blkno % RELSEG_SIZE;

	/* Open new segment if needed */
	if (*cached_fd < 0 || *cached_segno != segno)
	{
		char	seg_path[MAXPGPATH];

		if (*cached_fd >= 0)
			close(*cached_fd);

		if (segno == 0)
			strlcpy(seg_path, base_path, MAXPGPATH);
		else
			snprintf(seg_path, MAXPGPATH, "%s.%d", base_path, segno);

		*cached_fd = open(seg_path, O_RDONLY | PG_BINARY, 0);
		if (*cached_fd < 0)
			return -1;

		*cached_segno = segno;
	}

	return pg_pread(*cached_fd, buf, BLCKSZ, (off_t) seg_blkno * BLCKSZ);
}


/*
 * [Zhao] TODO (DONE): Phase 4 added TT read paths in strata_timetravel.c
 * for checkpoint, relmaps, SLRU (CLOG/multixact), and catalog access.
 * Originally: no runtime read path for any metadata type.
 */

/* ----------------------------------------------------------------
 *	Checkpoint / XLOG records
 * ----------------------------------------------------------------
 */

void
StrataIngestXlogRecord(XLogRecPtr lsn, uint8 info,
					   const char *data, uint32 len)
{
	StrataMemTable *layer;

	switch (info)
	{
		case XLOG_CHECKPOINT_ONLINE:
		case XLOG_CHECKPOINT_SHUTDOWN:
		{
			/*
			 * Store full CheckPoint struct as image at StrataCheckpointKey.
			 * The WAL record maindata is the CheckPoint struct.
			 */
			if (len < sizeof(CheckPoint))
				return;

			layer = StrataGetOpenLayer();
			if (layer == NULL)
				return;

			LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
			if (StrataMemTablePut(layer, &StrataCheckpointKey, lsn,
								data, sizeof(CheckPoint), true, false) != 0)
				elog(ERROR, "strata ingest: pool exhausted in StrataIngestXlogRecord");
			LWLockRelease(&layer->lock);
			break;
		}

		default:
			/* XLOG_NEXTOID, XLOG_PARAMETER_CHANGE etc -- deferred to async ingest */
			break;
	}
}


/* ----------------------------------------------------------------
 *	Relmapper
 * ----------------------------------------------------------------
 */

void
StrataIngestRelmapRecord(XLogRecPtr lsn, uint8 info,
						 const char *data, uint32 len)
{
	xl_relmap_update   *xlrec;
	StrataKey			key;
	StrataMemTable   *layer;

	if (info != XLOG_RELMAP_UPDATE)
		return;

	if (len < MinSizeOfRelmapUpdate)
		return;

	xlrec = (xl_relmap_update *) data;

	key = StrataRelMapKey(xlrec->tsid, xlrec->dbid);

	/* Store the full relmap file data as image */
	if (xlrec->nbytes <= 0 ||
		len < MinSizeOfRelmapUpdate + xlrec->nbytes)
		return;

	layer = StrataGetOpenLayer();
	if (layer == NULL)
		return;

	LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
	if (StrataMemTablePut(layer, &key, lsn,
						xlrec->data, xlrec->nbytes, true, false) != 0)
		elog(ERROR, "strata ingest: pool exhausted in StrataIngestRelmapRecord");
	LWLockRelease(&layer->lock);

}


/* ----------------------------------------------------------------
 *	Database directory
 * ----------------------------------------------------------------
 */

/*
 * Parse a relation filename into relfilenode and forknum.
 * Returns true on success.  Handles: "12345", "12345.1", "12345_fsm", etc.
 */
static bool
parse_rel_filename(const char *fname, Oid *relNode, ForkNumber *forkNum)
{
	char	   *endp;
	unsigned long num;

	num = strtoul(fname, &endp, 10);
	if (endp == fname || num == 0)
		return false;

	*relNode = (Oid) num;

	if (*endp == '\0' || *endp == '.')
	{
		/* Main fork: "12345" or "12345.1" */
		*forkNum = MAIN_FORKNUM;
		return true;
	}

	if (*endp == '_')
	{
		endp++;
		if (strcmp(endp, "fsm") == 0)
			*forkNum = FSM_FORKNUM;
		else if (strcmp(endp, "vm") == 0)
			*forkNum = VISIBILITYMAP_FORKNUM;
		else if (strcmp(endp, "init") == 0)
			*forkNum = INIT_FORKNUM;
		else
			return false;
		return true;
	}

	return false;
}

/*
 * strata_prepare_rel_entry --- filter a dirent and prepare relation metadata
 *
 * Shared logic for directory scanning used by both StrataIngestDbaseCopy
 * and strata_seed_rel_dir.  Returns true if 'de' is a valid base
 * relation file (not a dot entry, not a special file, not a segment
 * file).  On success, fills in relNode, forkNum, filepath, and nblocks.
 */
static bool
strata_prepare_rel_entry(const char *dirpath, struct dirent *de,
						 Oid *relNode, ForkNumber *forkNum,
						 char *filepath, BlockNumber *nblocks)
{
	/* Skip dot entries */
	if (de->d_name[0] == '.')
		return false;

	/* Skip non-relation files */
	if (strcmp(de->d_name, "pg_filenode.map") == 0 ||
		strcmp(de->d_name, "pg_internal.init") == 0 ||
		strcmp(de->d_name, "PG_VERSION") == 0)
		return false;

	if (!parse_rel_filename(de->d_name, relNode, forkNum))
		return false;

	/* Skip segment files (12345.1, 12345.2); base file covers them */
	{
		const char *dot = strchr(de->d_name, '.');

		if (dot != NULL && dot != de->d_name && *(dot + 1) != '\0')
		{
			char *endp;

			strtoul(dot + 1, &endp, 10);
			if (*endp == '\0')
				return false;
		}
	}

	/* Build filepath for the base segment */
	if (*forkNum == FSM_FORKNUM)
		snprintf(filepath, MAXPGPATH, "%s/%u_fsm", dirpath, *relNode);
	else if (*forkNum == VISIBILITYMAP_FORKNUM)
		snprintf(filepath, MAXPGPATH, "%s/%u_vm", dirpath, *relNode);
	else if (*forkNum == INIT_FORKNUM)
		snprintf(filepath, MAXPGPATH, "%s/%u_init", dirpath, *relNode);
	else
		snprintf(filepath, MAXPGPATH, "%s/%u", dirpath, *relNode);

	*nblocks = strata_count_rel_blocks(filepath);
	return true;
}

/*
 * Check pool usage and flush if near full.
 * Must be called without any layer locks held.
 *
 * flush_lsn is a mutable pointer: the dbase copy writes all entries
 * at the DBASE_CREATE LSN, so multiple flushes would try the same
 * freeze_lsn.  We increment it on each flush to guarantee
 * start_lsn < freeze_lsn.
 */
static void
strata_dbase_copy_check_flush(XLogRecPtr *flush_lsn)
{
	StrataMemPool *pool = StrataGetActivePool();

	if (pool != NULL && pool->used > StrataGlobal->pool_target_size)
	{
		(*flush_lsn)++;
		elog(LOG, "strata: dbase copy pool rotation, flushing at %X/%X",
			 LSN_FORMAT_ARGS(*flush_lsn));
		StrataFlushLayerAtLsn(*flush_lsn);
	}
}

/*
 * StrataIngestDbaseCopy
 *		Handle DBASE_CREATE_FILE_COPY by copying all relation data
 *		from the source database to the target database.
 *
 * Enumerate source database relations, reconstruct each page from
 * layers, and store as images in the target database.  Also copies relsize entries and the relmap.
 *
 * This runs during WAL catch-up (postmaster startup, single-threaded).
 */
static void
StrataIngestDbaseCopy(XLogRecPtr lsn,
					  Oid src_spc, Oid src_db,
					  Oid dst_spc, Oid dst_db)
{
	char			src_path[MAXPGPATH];
	DIR			   *dir;
	struct dirent  *de;
	XLogRecPtr		flush_lsn = lsn;
	int				nrels = 0;
	int				npages = 0;

	/*
	 * Build source database directory path.
	 * Default tablespace: base/<dbOid>/
	 * Named tablespace: pg_tblspc/<spcOid>/PG_18_202506281/<dbOid>/
	 */
	if (src_spc == DEFAULTTABLESPACE_OID)
		snprintf(src_path, MAXPGPATH, "base/%u", src_db);
	else
		snprintf(src_path, MAXPGPATH, "pg_tblspc/%u/%s/%u",
				 src_spc, TABLESPACE_VERSION_DIRECTORY, src_db);

	dir = opendir(src_path);
	if (dir == NULL)
	{
		elog(WARNING, "strata: dbase copy cannot open source dir %s", src_path);
		return;
	}

	while ((de = readdir(dir)) != NULL)
	{
		Oid				relNode;
		ForkNumber		forkNum;
		char			filepath[MAXPGPATH];
		BlockNumber		file_nblocks;
		BlockNumber		blkno;

		if (!strata_prepare_rel_entry(src_path, de, &relNode, &forkNum,
									  filepath, &file_nblocks))
			continue;

		/* Write relsize entry for target database (even if 0 blocks) */
		{
			StrataKey			size_key;
			char				nbuf[STRATA_NBLOCKS_LEN];
			StrataMemTable   *layer;

			size_key = StrataRelSizeKey(dst_spc, dst_db, relNode, forkNum);
			StrataEncodeNblocks(file_nblocks, nbuf);

			layer = StrataGetOpenLayer();
			if (layer == NULL)
				goto done;
			LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
			if (StrataMemTablePut(layer, &size_key, lsn,
								nbuf, STRATA_NBLOCKS_LEN, true, false) != 0)
				elog(ERROR, "strata ingest: pool exhausted in StrataIngestDbaseCopy");
			LWLockRelease(&layer->lock);
		}

		/* Write RelDir ADD delta for target database */
		{
			StrataMemTable *layer = StrataGetOpenLayer();
			if (layer == NULL)
				goto done;
			LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
			StrataIngestRelDirDelta(layer, lsn,
									dst_spc, dst_db, relNode,
									forkNum, STRATA_DIR_TAG_ADD);
			LWLockRelease(&layer->lock);
		}

		/*
		 * Copy each page from source to target via layer reconstruction.
		 *
		 * WAL is processed sequentially, so all source database pages
		 * have been ingested before we reach the DBASE_CREATE record.
		 * Reconstruct each source page from strata layers and write
		 * the result to the target database.
		 *
		 * Bootstrap catalog pages (created during initdb before WAL is
		 * active) have no layer entries.  For those, we seed from the
		 * source database's on-disk files, same approach as
		 * StrataIngestSeedSlruFromDisk for SLRU pages.  This runs
		 * during WAL catch-up (outside critical sections), so disk
		 * I/O is safe.
		 */
		{
			int		seed_fd = -1;
			int		seed_segno = -1;

			for (blkno = 0; blkno < file_nblocks; blkno++)
			{
				StrataKey			src_key;
				StrataKey			dst_key;
				char				page_buf[BLCKSZ];
				StrataMemTable   *layer;

				/* Check pool before each page write */
				strata_dbase_copy_check_flush(&flush_lsn);

				src_key = StrataRelBlockKey(src_spc, src_db, relNode,
											forkNum, blkno);

				{
					StrataRedoContext src_ctx;

					src_ctx.spcOid = src_spc;
					src_ctx.dbOid = src_db;
					src_ctx.relNumber = relNode;
					src_ctx.forknum = forkNum;
					src_ctx.blkno = blkno;
					src_ctx.request_lsn = lsn;

				if (!StrataReconstructPage(&src_key,
										   lsn, page_buf, StrataRedoApply,
										   &src_ctx))
				{
					/*
					 * Page not in layers.  This is expected ONLY for bootstrap
					 * catalog pages (relfilenode < FirstNormalObjectId) which
					 * have no WAL coverage.  Any other missing page is a bug.
					 */
					int		nread;

					Assert(relNode < FirstNormalObjectId);

					nread = strata_read_rel_page(filepath, blkno, page_buf,
												 &seed_fd, &seed_segno);
					if (nread != BLCKSZ)
					{
						elog(WARNING, "strata: dbase copy cannot read %s blk %u (%d bytes)", filepath, blkno, nread);
						continue;
					}
				}
				}	/* end StrataRedoContext scope */

				dst_key = StrataRelBlockKey(dst_spc, dst_db, relNode,
											forkNum, blkno);

				layer = StrataGetOpenLayer();
				if (layer == NULL)
				{
					if (seed_fd >= 0)
						close(seed_fd);
					goto done;
				}
				LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
				if (StrataMemTablePut(layer, &dst_key, lsn,
									page_buf, BLCKSZ, true, true) != 0)
					elog(ERROR, "strata ingest: pool exhausted in StrataIngestDbaseCopy");
				LWLockRelease(&layer->lock);
				npages++;
			}

			if (seed_fd >= 0)
				close(seed_fd);
		}
		nrels++;
	}

done:
	closedir(dir);

	/*
	 * Copy relmap from source to target via layer reconstruction.
	 * Relmaps are WAL-logged, so the source relmap is in layers.
	 */
	{
		StrataKey		src_key = StrataRelMapKey(src_spc, src_db);
		StrataKey		dst_key = StrataRelMapKey(dst_spc, dst_db);
		char			rbuf[BLCKSZ];
		StrataMemTable *layer;

		if (StrataReconstructPage(&src_key,
								   lsn, rbuf, NULL, NULL))
		{
			layer = StrataGetOpenLayer();
			if (layer != NULL)
			{
				LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
				if (StrataMemTablePut(layer, &dst_key, lsn,
									rbuf, BLCKSZ, true, false) != 0)
					elog(ERROR, "strata ingest: pool exhausted in StrataIngestDbaseCopy");
				LWLockRelease(&layer->lock);
			}
		}
	}

	elog(LOG, "strata: dbase copy %u/%u → %u/%u: %d relations, %d pages",
		 src_spc, src_db, dst_spc, dst_db, nrels, npages);
}

/*
 * [Zhao] DbDirKey has unbounded delta chain (same issue as RelDirKey).
 * In practice, databases are created/dropped rarely so not a concern.
 * Phase 5 compaction will add periodic image snapshots.
 */
void
StrataIngestDbaseRecord(XLogRecPtr lsn, uint8 info,
						const char *data, uint32 len)
{
	StrataMemTable   *layer;

	switch (info)
	{
		case XLOG_DBASE_CREATE_WAL_LOG:
		{
			xl_dbase_create_wal_log_rec *xlrec;
			char	blob[9];
			uint32	tmp;

			if (len < sizeof(xl_dbase_create_wal_log_rec))
				return;

			xlrec = (xl_dbase_create_wal_log_rec *) data;

			/* DbDir delta: {tag=ADD, spc(4 BE), db(4 BE)} */
			blob[0] = STRATA_DIR_TAG_ADD;
			tmp = pg_hton32(xlrec->tablespace_id);
			memcpy(&blob[1], &tmp, 4);
			tmp = pg_hton32(xlrec->db_id);
			memcpy(&blob[5], &tmp, 4);

			layer = StrataGetOpenLayer();
			if (layer == NULL)
				return;
			LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
			if (StrataMemTablePut(layer, &StrataDbDirKey, lsn,
								blob, 9, false, false) != 0)
				elog(ERROR, "strata ingest: pool exhausted in StrataIngestDbaseRecord");
			LWLockRelease(&layer->lock);
			break;
		}

		case XLOG_DBASE_CREATE_FILE_COPY:
		{
			xl_dbase_create_file_copy_rec *xlrec;
			char	blob[9];
			uint32	tmp;

			if (len < sizeof(xl_dbase_create_file_copy_rec))
				return;

			xlrec = (xl_dbase_create_file_copy_rec *) data;

			/* DbDir delta: {tag=ADD, spc(4 BE), db(4 BE)} */
			blob[0] = STRATA_DIR_TAG_ADD;
			tmp = pg_hton32(xlrec->tablespace_id);
			memcpy(&blob[1], &tmp, 4);
			tmp = pg_hton32(xlrec->db_id);
			memcpy(&blob[5], &tmp, 4);

			layer = StrataGetOpenLayer();
			if (layer == NULL)
				return;
			LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
			if (StrataMemTablePut(layer, &StrataDbDirKey, lsn,
								blob, 9, false, false) != 0)
				elog(ERROR, "strata ingest: pool exhausted in StrataIngestDbaseRecord");
			LWLockRelease(&layer->lock);

			/*
			 * Copy all relation data (relsize + pages + reldir + relmap)
			 * from the source database to the target database.
			 * The file-level copy
			 * doesn't generate per-page WAL, so strata must replicate
			 * the source database's layer entries.
			 */
			StrataIngestDbaseCopy(lsn,
								  xlrec->src_tablespace_id,
								  xlrec->src_db_id,
								  xlrec->tablespace_id,
								  xlrec->db_id);
			break;
		}

		case XLOG_DBASE_DROP:
		{
			xl_dbase_drop_rec *xlrec;
			int		i;

			if (len < MinSizeOfDbaseDropRec)
				return;

			xlrec = (xl_dbase_drop_rec *) data;

			layer = StrataGetOpenLayer();
			if (layer == NULL)
				return;

			LWLockAcquire(&layer->lock, LW_EXCLUSIVE);

			/*
			 * Write one REMOVE delta per tablespace.
			 * Usually just one, but DROP DATABASE can span tablespaces.
			 */
			for (i = 0; i < xlrec->ntablespaces; i++)
			{
				char	blob[9];
				uint32	tmp;

				blob[0] = STRATA_DIR_TAG_REMOVE;
				tmp = pg_hton32(xlrec->tablespace_ids[i]);
				memcpy(&blob[1], &tmp, 4);
				tmp = pg_hton32(xlrec->db_id);
				memcpy(&blob[5], &tmp, 4);

				if (StrataMemTablePut(layer, &StrataDbDirKey, lsn,
									blob, 9, false, false) != 0)
					elog(ERROR, "strata ingest: pool exhausted in StrataIngestDbaseRecord");
			}

			LWLockRelease(&layer->lock);
			break;
		}

		default:
			break;
	}
}


/* ----------------------------------------------------------------
 *	Relation directory
 * ----------------------------------------------------------------
 */

/*
 * [Zhao] Delta chain grows without bound (no will_init base image).
 * For databases with heavy schema churn (temp tables, partitions),
 * this could become expensive to reconstruct.  Phase 5 compaction
 * will materialize periodic image snapshots to bound the chain.
 * Same issue applies to StrataDbDirKey and StrataTwoPhaseDirKey.
 */
void
StrataIngestRelDirDelta(StrataMemTable *layer,
						XLogRecPtr lsn,
						Oid spc, Oid db, Oid rel,
						ForkNumber forknum,
						uint8 tag)
{
	StrataKey	key;
	char		blob[6];
	uint32		tmp;

	key = StrataRelDirKey(spc, db);

	/* Delta: {tag(1), relNode(4 BE), forkNum(1)} */
	blob[0] = (char) tag;
	tmp = pg_hton32(rel);
	memcpy(&blob[1], &tmp, 4);
	blob[5] = (char) forknum;

	if (StrataMemTablePut(layer, &key, lsn, blob, 6, false, false) != 0)
		elog(ERROR, "strata ingest: pool exhausted in StrataIngestRelDirDelta");
}


/* ----------------------------------------------------------------
 *	Two-phase commit
 *
 *	[Zhao] TwoPhaseDirKey has unbounded delta chain (same issue as
 *	RelDirKey/DbDirKey). Rarely a concern; prepared transactions
 *	are short-lived. Phase 5 compaction will add image snapshots.
 * ----------------------------------------------------------------
 */

void
StrataIngestTwoPhasePrepare(XLogRecPtr lsn,
							TransactionId xid,
							const char *data, uint32 len)
{
	StrataKey			file_key;
	StrataMemTable   *layer;
	char				dir_blob[5];
	uint32				tmp;

	file_key = StrataTwoPhaseFileKey(xid);

	layer = StrataGetOpenLayer();
	if (layer == NULL)
		return;

	LWLockAcquire(&layer->lock, LW_EXCLUSIVE);

	/* Store full prepared state as image */
	if (StrataMemTablePut(layer, &file_key, lsn, data, len, true, false) != 0)
		elog(ERROR, "strata ingest: pool exhausted in StrataIngestTwoPhasePrepare");

	/* TwoPhaseDir delta: {tag=ADD, xid(4 BE)} */
	dir_blob[0] = STRATA_DIR_TAG_ADD;
	tmp = pg_hton32(xid);
	memcpy(&dir_blob[1], &tmp, 4);
	if (StrataMemTablePut(layer, &StrataTwoPhaseDirKey, lsn,
						dir_blob, 5, false, false) != 0)
		elog(ERROR, "strata ingest: pool exhausted in StrataIngestTwoPhasePrepare");

	LWLockRelease(&layer->lock);
}

void
StrataIngestTwoPhaseRemove(XLogRecPtr lsn,
						   TransactionId xid)
{
	StrataMemTable   *layer;
	char				dir_blob[5];
	uint32				tmp;

	layer = StrataGetOpenLayer();
	if (layer == NULL)
		return;

	/* TwoPhaseDir delta: {tag=REMOVE, xid(4 BE)} */
	dir_blob[0] = STRATA_DIR_TAG_REMOVE;
	tmp = pg_hton32(xid);
	memcpy(&dir_blob[1], &tmp, 4);

	LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
	if (StrataMemTablePut(layer, &StrataTwoPhaseDirKey, lsn,
						dir_blob, 5, false, false) != 0)
		elog(ERROR, "strata ingest: pool exhausted in StrataIngestTwoPhaseRemove");
	LWLockRelease(&layer->lock);
}


/* ----------------------------------------------------------------
 *	Replication origins
 * ----------------------------------------------------------------
 */

void
StrataIngestReploriginRecord(XLogRecPtr lsn, uint8 info,
							 const char *data, uint32 len)
{
	StrataMemTable *layer;

	switch (info)
	{
		case XLOG_REPLORIGIN_SET:
		{
			xl_replorigin_set  *xlrec;
			StrataKey			key;
			char				lsn_buf[8];
			uint64				remote_lsn_be;

			if (len < sizeof(xl_replorigin_set))
				return;

			xlrec = (xl_replorigin_set *) data;
			key = StrataReplOriginKey((uint32) xlrec->node_id);

			/* Store 8-byte remote_lsn as image */
			remote_lsn_be = pg_hton64(xlrec->remote_lsn);
			memcpy(lsn_buf, &remote_lsn_be, 8);

			layer = StrataGetOpenLayer();
			if (layer == NULL)
				return;
			LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
			if (StrataMemTablePut(layer, &key, lsn, lsn_buf, 8, true, false) != 0)
				elog(ERROR, "strata ingest: pool exhausted in StrataIngestReploriginRecord");
			LWLockRelease(&layer->lock);
			break;
		}

		case XLOG_REPLORIGIN_DROP:
		{
			xl_replorigin_drop *xlrec;
			StrataKey			key;

			if (len < sizeof(xl_replorigin_drop))
				return;

			xlrec = (xl_replorigin_drop *) data;
			key = StrataReplOriginKey((uint32) xlrec->node_id);

			/* Zero-length image = key removed */
			layer = StrataGetOpenLayer();
			if (layer == NULL)
				return;
			LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
			if (StrataMemTablePut(layer, &key, lsn, NULL, 0, true, false) != 0)
				elog(ERROR, "strata ingest: pool exhausted in StrataIngestReploriginRecord");
			LWLockRelease(&layer->lock);
			break;
		}

		default:
			break;
	}
}


/* ----------------------------------------------------------------
 *	First-startup disk seeding (relmaps + SLRU)
 *
 *	Bootstrap writes relmaps and SLRU zero pages without WAL
 *	(XLogInsert is not functional during bootstrap mode).
 *	Seed from PG's on-disk files on first startup, then rely
 *	on WAL for all subsequent updates.
 * ----------------------------------------------------------------
 */

/*
 * strata_seed_relmap_file
 *		Load a pg_filenode.map file into strata as a relmap image.
 */
static bool
strata_seed_relmap_file(const char *mappath, Oid spc, Oid db,
						XLogRecPtr seed_lsn)
{
	int				fd;
	char			buf[BLCKSZ];
	int				nread;
	StrataKey		key;
	StrataMemTable *layer;

	key = StrataRelMapKey(spc, db);

	fd = open(mappath, O_RDONLY | PG_BINARY, 0);
	if (fd < 0)
		return false;

	memset(buf, 0, sizeof(buf));
	nread = pg_pread(fd, buf, sizeof(buf), 0);
	close(fd);

	if (nread <= 0)
		return false;

	layer = StrataGetOpenLayer();
	if (layer == NULL)
		return false;

	LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
	if (StrataMemTablePut(layer, &key, seed_lsn, buf, nread, true, false) != 0)
		elog(ERROR, "strata ingest: pool exhausted in strata_seed_relmap_file");
	LWLockRelease(&layer->lock);

	return true;
}

/*
 * strata_seed_slru_dir
 *		Scan a PG SLRU directory and load all existing pages as base
 *		images.
 */
static int
strata_seed_slru_dir(int slru_kind, const char *dirpath,
					 XLogRecPtr seed_lsn)
{
	DIR			   *dir;
	struct dirent  *de;
	int				npages = 0;
	StrataMemTable *layer;

	dir = opendir(dirpath);
	if (dir == NULL)
		return 0;

	while ((de = readdir(dir)) != NULL)
	{
		unsigned int	segno;
		char			path[MAXPGPATH];
		int				fd;
		struct stat		st;
		int				npages_in_seg;
		int				page_idx;

		/* SLRU segment files are named as 4-hex-digit numbers */
		if (strlen(de->d_name) != 4)
			continue;
		if (sscanf(de->d_name, "%04X", &segno) != 1)
			continue;

		snprintf(path, sizeof(path), "%s/%s", dirpath, de->d_name);

		fd = open(path, O_RDONLY | PG_BINARY, 0);
		if (fd < 0)
			continue;

		if (fstat(fd, &st) != 0)
		{
			close(fd);
			continue;
		}

		npages_in_seg = st.st_size / BLCKSZ;

		for (page_idx = 0; page_idx < npages_in_seg; page_idx++)
		{
			StrataKey	key;
			char		page[BLCKSZ];
			int			nread;

			key = StrataSlruBlockKey(slru_kind, segno, page_idx);

			nread = pg_pread(fd, page, BLCKSZ, (off_t) page_idx * BLCKSZ);
			if (nread != BLCKSZ)
				continue;

			layer = StrataGetOpenLayer();
			if (layer == NULL)
			{
				close(fd);
				closedir(dir);
				return npages;
			}

			LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
			if (StrataMemTablePut(layer, &key, seed_lsn, page, BLCKSZ, true, true) != 0)
				elog(ERROR, "strata ingest: pool exhausted in strata_seed_slru_dir");
			LWLockRelease(&layer->lock);
			npages++;
		}

		close(fd);
	}

	closedir(dir);
	return npages;
}

/*
 * strata_seed_check_flush
 *		Check pool usage and flush if near full during seeding.
 *
 * Seeding runs BEFORE WAL catch-up, so the layer's start_lsn is 0
 * (or seed_lsn from a previous seed flush).  Flushing at seed_lsn+N
 * is always safe.
 */
static void
strata_seed_check_flush(XLogRecPtr *flush_lsn)
{
	StrataMemPool *pool = StrataGetActivePool();

	if (pool != NULL && pool->used > StrataGlobal->pool_target_size)
	{
		(*flush_lsn)++;
		elog(LOG, "strata: seed pool rotation, flushing at %X/%X",
			 LSN_FORMAT_ARGS(*flush_lsn));
		StrataFlushLayerAtLsn(*flush_lsn);
	}
}

/*
 * strata_seed_rel_dir
 *		Scan a database directory and seed all relation pages.
 *
 * Bootstrap catalog pages (created during initdb stage 1) have no WAL
 * coverage.  Seeding runs BEFORE WAL catch-up, so we unconditionally
 * seed every page from disk.  WAL FPIs at higher LSNs will override
 * the seed entries during reconstruction.  Also adds relsize entries.
 */
static int
strata_seed_rel_dir(const char *dirpath, Oid spc, Oid db,
					XLogRecPtr seed_lsn, XLogRecPtr *flush_lsn)
{
	DIR			   *dir;
	struct dirent  *de;
	int				npages = 0;

	dir = opendir(dirpath);
	if (dir == NULL)
		return 0;

	while ((de = readdir(dir)) != NULL)
	{
		Oid				relNode;
		ForkNumber		forkNum;
		char			filepath[MAXPGPATH];
		BlockNumber		file_nblocks;
		BlockNumber		blkno;

		if (!strata_prepare_rel_entry(dirpath, de, &relNode, &forkNum,
								  filepath, &file_nblocks))
			continue;

		{
			int		seed_fd = -1;
			int		seed_segno = -1;

			for (blkno = 0; blkno < file_nblocks; blkno++)
			{
				StrataKey			key;
				char				page_buf[BLCKSZ];
				int					nread;
				StrataMemTable   *layer;

				key = StrataRelBlockKey(spc, db, relNode, forkNum, blkno);

				strata_seed_check_flush(flush_lsn);

				nread = strata_read_rel_page(filepath, blkno, page_buf,
											 &seed_fd, &seed_segno);
				if (nread != BLCKSZ)
					continue;

				layer = StrataGetOpenLayer();
				if (layer == NULL)
				{
					if (seed_fd >= 0)
						close(seed_fd);
					goto done;
				}

				LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
				if (StrataMemTablePut(layer, &key, seed_lsn,
									page_buf, BLCKSZ, true, true) != 0)
					elog(ERROR, "strata ingest: pool exhausted in strata_seed_rel_dir");
				LWLockRelease(&layer->lock);
				npages++;
			}

			if (seed_fd >= 0)
				close(seed_fd);
		}

		/* Always seed relsize for every relation we encounter */
		{
			StrataKey			size_key;
			char				nbuf[STRATA_NBLOCKS_LEN];
			StrataMemTable   *layer;

			size_key = StrataRelSizeKey(spc, db, relNode, forkNum);
			StrataEncodeNblocks(file_nblocks, nbuf);

			layer = StrataGetOpenLayer();
			if (layer != NULL)
			{
				LWLockAcquire(&layer->lock, LW_EXCLUSIVE);
				if (StrataMemTablePut(layer, &size_key, seed_lsn,
									nbuf, STRATA_NBLOCKS_LEN, true, false) != 0)
					elog(ERROR, "strata ingest: pool exhausted in strata_seed_rel_dir");
				LWLockRelease(&layer->lock);
			}
		}
	}

done:
	closedir(dir);
	return npages;
}

/*
 * StrataIngestSeedFromDisk
 *		One-time disk seeding on first startup after initdb.
 *
 * Bootstrap writes relmaps, SLRU zero pages, and catalog relation pages
 * without WAL (XLogInsert is not functional during bootstrap mode).
 * Seed entries are stored at seed_lsn (= wal_segment_size) so they
 * are older than any WAL-ingested entry.  WAL FPIs at higher LSNs
 * will override the seed entries during page reconstruction.
 *
 * Called BEFORE WAL catch-up.  The layer is empty, so we seed every
 * page unconditionally; no reconstruction skip-check needed.
 */
void
StrataIngestSeedFromDisk(void)
{
	int		nmaps = 0;
	int		clog_pages, mx_off_pages, mx_mem_pages;
	int		rel_pages = 0;
	DIR	   *dir;
	struct dirent *de;
	XLogRecPtr seed_lsn = wal_segment_size;
	XLogRecPtr flush_lsn = seed_lsn;

	/* --- Relmaps --- */

	/* Global relmap: GLOBALTABLESPACE_OID=1664, db=0 */
	if (strata_seed_relmap_file("global/pg_filenode.map", 1664, 0,
								seed_lsn))
		nmaps++;

	/* Per-database relmaps: base/<dboid>/pg_filenode.map */
	dir = opendir("base");
	if (dir != NULL)
	{
		while ((de = readdir(dir)) != NULL)
		{
			Oid		dboid;
			char	mappath[MAXPGPATH];

			if (de->d_name[0] == '.')
				continue;

			dboid = (Oid) strtoul(de->d_name, NULL, 10);
			if (dboid == 0)
				continue;

			snprintf(mappath, sizeof(mappath),
					 "base/%u/pg_filenode.map", dboid);

			/* DEFAULTTABLESPACE_OID = 1663 */
			if (strata_seed_relmap_file(mappath, 1663, dboid,
										seed_lsn))
				nmaps++;
		}
		closedir(dir);
	}

	/* --- SLRU pages --- */

	clog_pages = strata_seed_slru_dir(STRATA_SLRU_CLOG,
									   "pg_xact", seed_lsn);
	mx_off_pages = strata_seed_slru_dir(STRATA_SLRU_MULTIXACT_OFFSETS,
										  "pg_multixact/offsets",
										  seed_lsn);
	mx_mem_pages = strata_seed_slru_dir(STRATA_SLRU_MULTIXACT_MEMBERS,
										  "pg_multixact/members",
										  seed_lsn);

	/* --- Bootstrap catalog relation pages --- */

	/* Global relations (pg_authid, pg_database, shared catalogs) */
	rel_pages += strata_seed_rel_dir("global",
									  GLOBALTABLESPACE_OID, 0,
									  seed_lsn, &flush_lsn);

	/* Per-database relations (pg_class, pg_attribute, pg_aggregate, etc.) */
	dir = opendir("base");
	if (dir != NULL)
	{
		while ((de = readdir(dir)) != NULL)
		{
			Oid		dboid;
			char	dbpath[MAXPGPATH];

			if (de->d_name[0] == '.')
				continue;

			dboid = (Oid) strtoul(de->d_name, NULL, 10);
			if (dboid == 0)
				continue;

			snprintf(dbpath, sizeof(dbpath), "base/%u", dboid);

			rel_pages += strata_seed_rel_dir(dbpath,
											  DEFAULTTABLESPACE_OID,
											  dboid,
											  seed_lsn, &flush_lsn);
		}
		closedir(dir);
	}

	elog(LOG, "strata: first-startup seed from disk: %d relmaps, %d clog, "
		 "%d mx_off, %d mx_mem, %d rel pages",
		 nmaps, clog_pages, mx_off_pages, mx_mem_pages, rel_pages);
}


/* ----------------------------------------------------------------
 *	Metadata runtime reads from layers (Time Travel)
 * ----------------------------------------------------------------
 */

/*
 * StrataReadCheckpointAtLsn
 *		Reconstruct the CheckPoint struct from layers at the given LSN.
 */
bool
StrataReadCheckpointAtLsn(XLogRecPtr lsn, CheckPoint *checkpoint_out)
{
	StrataKey	key = StrataCheckpointKey;
	char		buf[BLCKSZ];

	if (StrataGetOpenLayer() == NULL)
		return false;

	if (!StrataReconstructPage(&key, lsn, buf, NULL, NULL))
		return false;

	memcpy(checkpoint_out, buf, sizeof(CheckPoint));
	return true;
}

/*
 * StrataReadRelMapAtLsn
 *		Reconstruct a relmap file from layers at the given LSN.
 */
bool
StrataReadRelMapAtLsn(XLogRecPtr lsn, Oid spcOid, Oid dbOid,
					   char *buffer, uint32 buflen)
{
	StrataKey	key = StrataRelMapKey(spcOid, dbOid);
	char		buf[BLCKSZ];

	if (StrataGetOpenLayer() == NULL)
		return false;

	if (!StrataReconstructPage(&key, lsn, buf, NULL, NULL))
		return false;

	memcpy(buffer, buf, Min(buflen, BLCKSZ));
	return true;
}
