/*-------------------------------------------------------------------------
 *
 * strata_relsize.c
 *	  Shared-memory relation size cache for the Strata storage engine.
 *
 *	  A hash table in shared memory mapping (spc, db, rel, fork) to
 *	  nblocks.  Updated by smgr ops for immediate correctness.  WAL
 *	  ingest writes StrataRelSizeKey to layers separately for history.
 *
 *	  LRU eviction when full.  Dedicated LWLock (exclusive for all ops
 *	  because the LRU list is modified on every access).
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_relsize.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "lib/ilist.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "storage/strata/strata_global.h"
#include "storage/strata/strata_relsize.h"
#include "utils/hsearch.h"

/*
 * Cache entry: key + nblocks + LRU list node.
 */
typedef struct StrataRelSizeCacheEntry
{
	StrataRelSizeCacheKey key;		/* hash key; must be first */
	BlockNumber		nblocks;
	dlist_node		lru_node;
} StrataRelSizeCacheEntry;

/*
 * Cache control structure in shared memory.
 */
typedef struct StrataRelSizeCacheControl
{
	int			size;			/* current number of entries */
	dlist_head	lru;			/* LRU list (head = oldest, tail = newest) */
} StrataRelSizeCacheControl;

static HTAB *relsize_hash = NULL;
static StrataRelSizeCacheControl *relsize_ctl = NULL;
/* Dedicated lock for the relsize cache (avoids contention with global_lock) */
#define relsize_lock (&StrataGlobal->relsize_lock)

/*
 * Build a cache key from OIDs.
 */
static inline StrataRelSizeCacheKey
make_relsize_key(Oid spc, Oid db, Oid rel, ForkNumber fork)
{
	StrataRelSizeCacheKey key;

	memset(&key, 0, sizeof(key));
	key.spcOid = spc;
	key.dbOid = db;
	key.relNumber = rel;
	key.forknum = fork;
	return key;
}

/*
 * Evict the LRU entry to make room.
 */
static void
relsize_evict_lru(void)
{
	StrataRelSizeCacheEntry *victim;

	if (dlist_is_empty(&relsize_ctl->lru))
		return;

	victim = dlist_container(StrataRelSizeCacheEntry, lru_node,
							dlist_pop_head_node(&relsize_ctl->lru));
	hash_search(relsize_hash, &victim->key, HASH_REMOVE, NULL);
	relsize_ctl->size--;
}


Size
StrataRelSizeCacheShmemSize(void)
{
	Size	size;

	size = MAXALIGN(sizeof(StrataRelSizeCacheControl));
	size = add_size(size, hash_estimate_size(STRATA_RELSIZE_CACHE_MAX,
											  sizeof(StrataRelSizeCacheEntry)));
	return size;
}

void
StrataRelSizeCacheInit(void)
{
	HASHCTL		info;
	bool		found;

	relsize_ctl = (StrataRelSizeCacheControl *)
		ShmemInitStruct("StrataRelSizeCache",
						sizeof(StrataRelSizeCacheControl),
						&found);

	if (!found)
	{
		relsize_ctl->size = 0;
		dlist_init(&relsize_ctl->lru);
	}

	memset(&info, 0, sizeof(info));
	info.keysize = sizeof(StrataRelSizeCacheKey);
	info.entrysize = sizeof(StrataRelSizeCacheEntry);

	relsize_hash = ShmemInitHash("StrataRelSizeHash",
								  STRATA_RELSIZE_CACHE_MAX,
								  STRATA_RELSIZE_CACHE_MAX,
								  &info,
								  HASH_ELEM | HASH_BLOBS);
}

void
StrataRelSizeCacheSet(Oid spc, Oid db, Oid rel,
					  ForkNumber fork, BlockNumber nblocks)
{
	StrataRelSizeCacheKey	key;
	StrataRelSizeCacheEntry *entry;
	bool					found;

	if (relsize_hash == NULL || StrataGlobal == NULL)
		return;

	key = make_relsize_key(spc, db, rel, fork);

	LWLockAcquire(relsize_lock, LW_EXCLUSIVE);

	/* Evict if full and this is a new entry */
	entry = hash_search(relsize_hash, &key, HASH_ENTER_NULL, &found);
	while (entry == NULL)
	{
		relsize_evict_lru();
		entry = hash_search(relsize_hash, &key, HASH_ENTER_NULL, &found);
	}

	entry->nblocks = nblocks;

	/* Update LRU position */
	if (found)
		dlist_delete(&entry->lru_node);
	else
		relsize_ctl->size++;

	dlist_push_tail(&relsize_ctl->lru, &entry->lru_node);

	LWLockRelease(relsize_lock);
}

bool
StrataRelSizeCacheGet(Oid spc, Oid db, Oid rel,
					  ForkNumber fork, BlockNumber *nblocks)
{
	StrataRelSizeCacheKey	key;
	StrataRelSizeCacheEntry *entry;

	if (relsize_hash == NULL || StrataGlobal == NULL)
		return false;

	key = make_relsize_key(spc, db, rel, fork);

	LWLockAcquire(relsize_lock, LW_EXCLUSIVE);	/* exclusive for LRU update */

	entry = hash_search(relsize_hash, &key, HASH_FIND, NULL);
	if (entry == NULL)
	{
		LWLockRelease(relsize_lock);
		return false;
	}

	*nblocks = entry->nblocks;

	/* Move to tail of LRU */
	dlist_delete(&entry->lru_node);
	dlist_push_tail(&relsize_ctl->lru, &entry->lru_node);

	LWLockRelease(relsize_lock);
	return true;
}

void
StrataRelSizeCacheUpdate(Oid spc, Oid db, Oid rel,
						 ForkNumber fork, BlockNumber blkno)
{
	StrataRelSizeCacheKey	key;
	StrataRelSizeCacheEntry *entry;
	bool					found;
	BlockNumber				new_nblocks = blkno + 1;

	if (relsize_hash == NULL || StrataGlobal == NULL)
		return;

	key = make_relsize_key(spc, db, rel, fork);

	LWLockAcquire(relsize_lock, LW_EXCLUSIVE);

	entry = hash_search(relsize_hash, &key, HASH_ENTER_NULL, &found);
	while (entry == NULL)
	{
		relsize_evict_lru();
		entry = hash_search(relsize_hash, &key, HASH_ENTER_NULL, &found);
	}

	if (found)
	{
		if (new_nblocks > entry->nblocks)
			entry->nblocks = new_nblocks;
		dlist_delete(&entry->lru_node);
	}
	else
	{
		entry->nblocks = new_nblocks;
		relsize_ctl->size++;
	}

	dlist_push_tail(&relsize_ctl->lru, &entry->lru_node);

	LWLockRelease(relsize_lock);
}

void
StrataRelSizeCacheRemove(Oid spc, Oid db, Oid rel, ForkNumber fork)
{
	StrataRelSizeCacheKey	key;
	StrataRelSizeCacheEntry *entry;

	if (relsize_hash == NULL || StrataGlobal == NULL)
		return;

	key = make_relsize_key(spc, db, rel, fork);

	LWLockAcquire(relsize_lock, LW_EXCLUSIVE);

	entry = hash_search(relsize_hash, &key, HASH_REMOVE, NULL);
	if (entry != NULL)
	{
		dlist_delete(&entry->lru_node);
		relsize_ctl->size--;
	}

	LWLockRelease(relsize_lock);
}

bool
StrataRelSizeCacheExists(Oid spc, Oid db, Oid rel, ForkNumber fork)
{
	BlockNumber		nblocks;

	return StrataRelSizeCacheGet(spc, db, rel, fork, &nblocks);
}
