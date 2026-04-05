/*-------------------------------------------------------------------------
 *
 * strata_smgr.h
 *	  Strata storage manager interface.
 *
 *	  Implements the f_smgr function table, replacing md.c for
 *	  relation page I/O. Reads from layers, writes via WAL ingest.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_smgr.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_SMGR_H
#define STRATA_SMGR_H

#include "storage/smgr.h"
#include "storage/block.h"
#include "storage/relfilelocator.h"

/* Backend ID in the smgrsw[] array */
#define STRATA_SMGR_ID	1

/* ----------------------------------------------------------------
 *	f_smgr function declarations
 * ----------------------------------------------------------------
 */

extern void strata_init(void);
extern void strata_open(SMgrRelation reln);
extern void strata_close(SMgrRelation reln, ForkNumber forknum);
extern void strata_create(SMgrRelation reln, ForkNumber forknum, bool isRedo);
extern bool strata_exists(SMgrRelation reln, ForkNumber forknum);
extern void strata_unlink(RelFileLocatorBackend rlocator, ForkNumber forknum,
						  bool isRedo);
extern void strata_extend(SMgrRelation reln, ForkNumber forknum,
						  BlockNumber blocknum, const void *buffer,
						  bool skipFsync);
extern void strata_zeroextend(SMgrRelation reln, ForkNumber forknum,
							  BlockNumber blocknum, int nblocks,
							  bool skipFsync);
extern bool strata_prefetch(SMgrRelation reln, ForkNumber forknum,
							BlockNumber blocknum, int nblocks);
extern uint32 strata_maxcombine(SMgrRelation reln, ForkNumber forknum,
								BlockNumber blocknum);
extern void strata_readv(SMgrRelation reln, ForkNumber forknum,
						 BlockNumber blocknum,
						 void **buffers, BlockNumber nblocks);
extern void strata_startreadv(PgAioHandle *ioh,
							  SMgrRelation reln, ForkNumber forknum,
							  BlockNumber blocknum,
							  void **buffers, BlockNumber nblocks);
extern void strata_writev(SMgrRelation reln, ForkNumber forknum,
						  BlockNumber blocknum,
						  const void **buffers, BlockNumber nblocks,
						  bool skipFsync);
extern void strata_writeback(SMgrRelation reln, ForkNumber forknum,
							 BlockNumber blocknum, BlockNumber nblocks);
extern BlockNumber strata_nblocks(SMgrRelation reln, ForkNumber forknum);
extern void strata_truncate(SMgrRelation reln, ForkNumber forknum,
							BlockNumber old_nblocks, BlockNumber nblocks);
extern void strata_immedsync(SMgrRelation reln, ForkNumber forknum);
extern void strata_registersync(SMgrRelation reln, ForkNumber forknum);
extern int	strata_fd(SMgrRelation reln, ForkNumber forknum,
					  BlockNumber blocknum, uint32 *off);

#endif							/* STRATA_SMGR_H */
