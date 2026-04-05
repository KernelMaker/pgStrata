/*-------------------------------------------------------------------------
 *
 * strata_relsize.h
 *	  Shared-memory relation size cache for the Strata storage engine.
 *
 *	  Provides immediate nblocks correctness for smgr operations.
 *	  Updated directly by smgr ops (create/extend/truncate).
 *	  WAL ingest writes StrataRelSizeKey to layers separately (for history).
 *
 *	  Shared-memory LRU cache mapping (spc, db, rel, fork) to nblocks.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_relsize.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_RELSIZE_H
#define STRATA_RELSIZE_H

#include "storage/block.h"
#include "storage/relfilelocator.h"
#include "common/relpath.h"

/* Maximum entries in the relsize cache */
#define STRATA_RELSIZE_CACHE_MAX	8192

/*
 * Cache key: identifies a relation fork.
 * 16 bytes, no padding; safe for HASH_BLOBS (memcmp).
 */
typedef struct StrataRelSizeCacheKey
{
	Oid			spcOid;
	Oid			dbOid;
	Oid			relNumber;
	ForkNumber	forknum;
} StrataRelSizeCacheKey;

/* Shared memory sizing */
extern Size StrataRelSizeCacheShmemSize(void);

/* Initialize the cache in shared memory */
extern void StrataRelSizeCacheInit(void);

/* Set nblocks for a relation fork (insert or update) */
extern void StrataRelSizeCacheSet(Oid spc, Oid db, Oid rel,
								  ForkNumber fork, BlockNumber nblocks);

/* Get nblocks for a relation fork.  Returns false if not in cache. */
extern bool StrataRelSizeCacheGet(Oid spc, Oid db, Oid rel,
								  ForkNumber fork, BlockNumber *nblocks);

/* Update nblocks = max(current, blkno + 1).  Creates entry if not found. */
extern void StrataRelSizeCacheUpdate(Oid spc, Oid db, Oid rel,
									 ForkNumber fork, BlockNumber blkno);

/* Remove a cache entry (for DROP/unlink) */
extern void StrataRelSizeCacheRemove(Oid spc, Oid db, Oid rel,
									 ForkNumber fork);

/* Check if a relation fork exists in the cache */
extern bool StrataRelSizeCacheExists(Oid spc, Oid db, Oid rel,
									 ForkNumber fork);

#endif							/* STRATA_RELSIZE_H */
