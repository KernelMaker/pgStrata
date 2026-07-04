/*-------------------------------------------------------------------------
 *
 * strata_memtable.c
 *	  In-memory memtable for the Strata storage engine.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_memtable.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <fcntl.h>
#include <unistd.h>

#include "storage/fd.h"
#include "storage/strata/strata_memtable.h"

/* Initial capacity for per-key version arrays */
#define INITIAL_VERSIONS_CAPACITY	4

#ifdef USE_ASSERT_CHECKING
/*
 * Debug flag: when true, force the version array alloc to fail on the
 * next new-key Put.  The inject clears the flag so it fires exactly once.
 *
 * [Zhao] This is a plain BSS global, not shared memory, so each backend
 * has its own copy.  A test setting the flag in its own process cannot
 * affect the ingest worker or any other backend, and within the test's
 * own process the flag is set immediately before an LWLock acquire with
 * no intervening StrataMemTablePut caller, so no accidental trip is
 * possible.  If future callers ever invoke StrataMemTablePut from a
 * path that can interleave with a test (e.g. a signal handler), move
 * the flag write inside the per-layer lock.
 */
bool strata_debug_fail_version_alloc = false;
#endif

/* ----------------------------------------------------------------
 *	Memory pool: simple bump allocator
 * ----------------------------------------------------------------
 */

void
StrataMemPoolInit(StrataMemPool *pool, char *base, uint64 size)
{
	pool->base = base;
	pool->size = size;
	pool->used = 0;
}

void *
StrataMemPoolAlloc(StrataMemPool *pool, Size size)
{
	void	   *ptr;

	/* Align to 8 bytes */
	size = MAXALIGN(size);

	if (pool->used + size > pool->size)
		return NULL;			/* pool exhausted */

	ptr = pool->base + pool->used;
	pool->used += size;

	return ptr;
}

void
StrataMemPoolReset(StrataMemPool *pool)
{
	pool->used = 0;
}

/* ----------------------------------------------------------------
 *	rbtree callbacks
 * ----------------------------------------------------------------
 */

/* Comparison: compare by StrataKey */
static int
inmem_rbt_comparator(const RBTNode *a, const RBTNode *b, void *arg)
{
	const StrataMemTableNode *na = (const StrataMemTableNode *) a;
	const StrataMemTableNode *nb = (const StrataMemTableNode *) b;

	return StrataKeyCmp(&na->key, &nb->key);
}

/*
 * Combiner: called when inserting a key that already exists.
 * We don't actually merge; this is called during rbt_insert to notify
 * that the key already exists. We use the existing node.
 */
static void
inmem_rbt_combiner(RBTNode *existing, const RBTNode *newdata, void *arg)
{
	/* Nothing to do; we handle version append separately */
}

/* Allocator: allocate from pool */
static RBTNode *
inmem_rbt_alloc(void *arg)
{
	StrataMemPool *pool = (StrataMemPool *) arg;
	StrataMemTableNode *node;

	node = (StrataMemTableNode *) StrataMemPoolAlloc(pool, sizeof(StrataMemTableNode));
	if (node == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_OUT_OF_MEMORY),
				 errmsg("strata in-memory layer: pool exhausted")));

	memset(node, 0, sizeof(StrataMemTableNode));
	return (RBTNode *) node;
}

/* Free: no-op for bump allocator (freed all at once via pool reset) */
static void
inmem_rbt_free(RBTNode *node, void *arg)
{
	/* no-op */
}

/* ----------------------------------------------------------------
 *	In-memory layer operations
 * ----------------------------------------------------------------
 */

StrataMemTable *
StrataMemTableCreate(StrataMemPool *pool,
					   const char *ephemeral_path,
					   StrataTimelineId timeline_id,
					   XLogRecPtr start_lsn,
					   int pool_slot_idx)
{
	StrataMemTable *layer;

	layer = (StrataMemTable *) StrataMemPoolAlloc(pool,
													sizeof(StrataMemTable));
	if (layer == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_OUT_OF_MEMORY),
				 errmsg("strata in-memory layer: pool exhausted during create")));

	memset(layer, 0, sizeof(StrataMemTable));

	layer->start_lsn = start_lsn;
	layer->end_lsn = InvalidXLogRecPtr;
	layer->frozen = false;
	layer->timeline_id = timeline_id;
	layer->pool = pool;
	layer->pool_slot_idx = pool_slot_idx;

	if (ephemeral_path == NULL)
	{
		/*
		 * Shmem mode: blob data stored inline in the pool.
		 *
		 * The RBTree struct must also be in shared memory (not palloc'd),
		 * because child processes reset their memory contexts on startup.
		 * Allocate from the pool and use rbt_init() instead of rbt_create().
		 */
		RBTree *tree_shmem;

		tree_shmem = (RBTree *) StrataMemPoolAlloc(pool, rbt_size());
		if (tree_shmem == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_OUT_OF_MEMORY),
					 errmsg("strata in-memory layer: pool exhausted for rbtree")));
		rbt_init(tree_shmem, sizeof(StrataMemTableNode),
				 inmem_rbt_comparator,
				 inmem_rbt_combiner,
				 inmem_rbt_alloc,
				 inmem_rbt_free,
				 pool);
		layer->tree = tree_shmem;

		layer->shmem_mode = true;
		layer->data_base = pool->base;	/* relative to pool start */
		layer->data_capacity = pool->size;
		layer->data_offset = 0;
		layer->ephemeral_fd = -1;
		layer->ephemeral_path[0] = '\0';
	}
	else
	{
		/*
		 * File mode: blob data in ephemeral file (standalone tests).
		 * RBTree allocated via palloc (fine for single-process tests).
		 */
		layer->tree = rbt_create(sizeof(StrataMemTableNode),
								 inmem_rbt_comparator,
								 inmem_rbt_combiner,
								 inmem_rbt_alloc,
								 inmem_rbt_free,
								 pool);
		layer->shmem_mode = false;
		strlcpy(layer->ephemeral_path, ephemeral_path, MAXPGPATH);
		layer->ephemeral_fd = BasicOpenFile(ephemeral_path,
											O_RDWR | O_CREAT | O_TRUNC | PG_BINARY);
		if (layer->ephemeral_fd < 0)
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("could not create ephemeral file \"%s\": %m",
							ephemeral_path)));
		layer->file_size = 0;
		layer->data_offset = 0;
	}

	/*
	 * [Zhao] Single LWLock per layer: all writers serialize, writes block
	 * all reads.  Fine while WAL ingest is single-threaded and reads are
	 * short (rbtree lookup + binary search).  If Phase 4 Time Travel shows
	 * read contention, consider partitioned/sharded layers or a lock-free
	 * skip list.
	 */
	LWLockInitialize(&layer->lock, LWTRANCHE_FIRST_USER_DEFINED + 1);

	return layer;
}

int
StrataMemTablePut(StrataMemTable *layer,
					const StrataKey *key,
					XLogRecPtr lsn,
					const char *data, uint32 data_len,
					bool will_init, bool is_image)
{
	uint64				offset;
	StrataMemTableEntry index_entry;
	StrataMemTableNode		search_node;
	StrataMemTableNode	   *node;
	bool				is_new;

	Assert(!layer->frozen);

	/* 1. Append data to storage (shmem pool or ephemeral file) */
	if (layer->shmem_mode)
	{
		/*
		 * Shmem mode: allocate space from pool and memcpy.
		 * The offset stored in the index entry is the pool-relative offset
		 * where the data was written. ReadData uses data_base + offset to
		 * find it.
		 */
		void   *dest;

		if (data_len > 0)
		{
			dest = StrataMemPoolAlloc(layer->pool, data_len);
			if (dest == NULL)
			{
				elog(WARNING, "strata inmem: pool exhausted for blob data (%u bytes)",
					 data_len);
				return -1;
			}
			memcpy(dest, data, data_len);
			offset = (uint64) ((char *) dest - layer->data_base);
		}
		else
		{
			offset = 0;
		}
	}
	else
	{
		/* File mode: append to ephemeral file */
		offset = layer->file_size;

		if (offset > (uint64) 0xFFFFFFFF)
			ereport(ERROR,
					(errmsg("strata inmem: ephemeral file exceeds 4GB limit")));
		if (data_len > 0)
		{
			int			nbytes;

			nbytes = pg_pwrite(layer->ephemeral_fd, data, data_len, (off_t) offset);
			if (nbytes != (int) data_len)
			{
				elog(WARNING, "strata inmem: failed to write %u bytes to ephemeral file",
					 data_len);
				return -1;
			}
		}
		layer->file_size = offset + data_len;
	}

	/* 2. Create index entry */
	index_entry = StrataMemTableEntryCreate(offset, data_len,
											  will_init, is_image);

	/* 3. Find or create the key node in the rbtree */
	memset(&search_node, 0, sizeof(search_node));
	search_node.key = *key;

	node = (StrataMemTableNode *) rbt_insert(layer->tree,
										  (RBTNode *) &search_node,
										  &is_new);

	if (is_new)
	{
		/* New key: initialize version array */
		node->key = *key;
		node->max_versions = INITIAL_VERSIONS_CAPACITY;
		node->versions = (StrataLsnEntry *)
			StrataMemPoolAlloc(layer->pool,
							   sizeof(StrataLsnEntry) * node->max_versions);
#ifdef USE_ASSERT_CHECKING
		if (strata_debug_fail_version_alloc)
		{
			node->versions = NULL;
			strata_debug_fail_version_alloc = false;
		}
#endif
		if (node->versions == NULL)
		{
			/*
			 * [Zhao] Pool exhausted after rbt_insert created a new node.
			 * Reset max_versions so the next Put for this key enters the
			 * grow branch (num_versions >= max_versions) instead of
			 * dereferencing NULL at the append step.
			 */
			node->max_versions = 0;
			elog(WARNING, "strata inmem: pool exhausted for version array");
			return -1;
		}
		node->num_versions = 0;
	}

	/* 4. Append (lsn, index_entry) to version array */
	if (node->num_versions >= node->max_versions)
	{
		/* Grow the array: allocate new, copy old */
		int			new_max = Max(node->max_versions * 2, INITIAL_VERSIONS_CAPACITY);
		StrataLsnEntry *new_versions;

		new_versions = (StrataLsnEntry *)
			StrataMemPoolAlloc(layer->pool,
							   sizeof(StrataLsnEntry) * new_max);
		if (new_versions == NULL)
		{
			elog(WARNING, "strata inmem: pool exhausted growing version array");
			return -1;
		}
		memcpy(new_versions, node->versions,
			   sizeof(StrataLsnEntry) * node->num_versions);
		/*
		 * [Zhao] Old array is abandoned in the bump allocator; ~50% memory
		 * waste for hot keys (geometric series).  Acceptable for now since
		 * pool resets on flush, but consider a slab allocator for fixed-size
		 * version slots (4/8/16/32) if pool utilization becomes tight.
		 */
		node->versions = new_versions;
		node->max_versions = new_max;
	}

	node->versions[node->num_versions].lsn = lsn;
	node->versions[node->num_versions].index_entry = index_entry;
	node->num_versions++;

	return 0;
}

bool
StrataMemTableGet(StrataMemTable *layer,
					const StrataKey *key,
					XLogRecPtr lsn,
					StrataMemTableEntry *entry)
{
	StrataMemTableNode search_node;
	StrataMemTableNode *node;

	/* Search the rbtree for this key */
	memset(&search_node, 0, sizeof(search_node));
	search_node.key = *key;

	node = (StrataMemTableNode *) rbt_find(layer->tree, (RBTNode *) &search_node);
	if (node == NULL)
		return false;

	/*
	 * Binary search for the latest LSN <= requested LSN.
	 * Versions are sorted by LSN ascending.
	 */
	{
		int		low = 0;
		int		high = node->num_versions;
		int		result = -1;

		while (low < high)
		{
			int		mid = low + (high - low) / 2;

			if (node->versions[mid].lsn <= lsn)
			{
				result = mid;
				low = mid + 1;
			}
			else
			{
				high = mid;
			}
		}

		if (result < 0)
			return false;		/* all versions are newer than requested LSN */

		*entry = node->versions[result].index_entry;
		return true;
	}
}

bool
StrataMemTableFloor(StrataMemTable *layer,
					  const StrataKey *target_key,
					  StrataKey *result_key,
					  XLogRecPtr *result_lsn,
					  StrataMemTableEntry *result_entry)
{
	StrataMemTableNode search_node;
	StrataMemTableNode *node;

	memset(&search_node, 0, sizeof(search_node));
	search_node.key = *target_key;

	node = (StrataMemTableNode *) rbt_find_less(layer->tree,
											 (RBTNode *) &search_node,
											 true);		/* equal_match = true */
	if (node == NULL || node->num_versions == 0)
		return false;

	*result_key = node->key;
	/* Return the latest (last) version */
	*result_lsn = node->versions[node->num_versions - 1].lsn;
	*result_entry = node->versions[node->num_versions - 1].index_entry;
	return true;
}

int
StrataMemTableReadData(StrataMemTable *layer,
						 uint64 offset, uint32 len,
						 char *buffer)
{
	if (len == 0)
		return 0;

	if (layer->shmem_mode)
	{
		/* Shmem mode: direct memcpy from pool memory */
		if (offset + len > layer->pool->size)
			return -1;			/* out of bounds */
		memcpy(buffer, layer->data_base + offset, len);
		return 0;
	}
	else
	{
		/* File mode: read from ephemeral file */
		int		nbytes;

		nbytes = pg_pread(layer->ephemeral_fd, buffer, len, (off_t) offset);
		if (nbytes != (int) len)
			return -1;
		return 0;
	}
}

void
StrataMemTableFreeze(StrataMemTable *layer, XLogRecPtr end_lsn)
{
	Assert(!layer->frozen);
	Assert(layer->start_lsn < end_lsn);

	layer->end_lsn = end_lsn;
	layer->frozen = true;
}

void
StrataMemTableIterate(StrataMemTable *layer,
						StrataMemTableVisitorFn visitor,
						void *arg)
{
	RBTreeIterator iter;
	StrataMemTableNode *node;

	Assert(layer->frozen);

	/* In-order traversal gives keys in sorted ascending order */
	rbt_begin_iterate(layer->tree, LeftRightWalk, &iter);

	while ((node = (StrataMemTableNode *) rbt_iterate(&iter)) != NULL)
	{
		int		i;

		/* Iterate versions in LSN ascending order */
		for (i = 0; i < node->num_versions; i++)
		{
			if (!visitor(&node->key,
						 node->versions[i].lsn,
						 node->versions[i].index_entry,
						 arg))
				return;			/* visitor stopped */
		}
	}
}

/* ----------------------------------------------------------------
 *	Version chain access: for testing and debugging
 * ----------------------------------------------------------------
 */

int
StrataMemTableCollect(StrataMemTable *layer,
						const StrataKey *key,
						XLogRecPtr lsn,
						StrataLsnEntry **versions_out)
{
	StrataMemTableNode search_node;
	StrataMemTableNode *node;
	int		low, high, result;

	/*
	 * The returned pointer aliases node->versions, which a concurrent
	 * StrataMemTablePut may swap out (array growth) while rotating rbtree
	 * nodes.  In shmem mode the caller must hold the layer lock across
	 * this call AND its use of *versions_out.  File mode is single-process
	 * (standalone tests) and exempt.
	 */
	Assert(!layer->shmem_mode || LWLockHeldByMe(&layer->lock));

	memset(&search_node, 0, sizeof(search_node));
	search_node.key = *key;

	node = (StrataMemTableNode *) rbt_find(layer->tree, (RBTNode *) &search_node);
	if (node == NULL)
		return 0;

	/*
	 * Binary search for the latest version <= lsn.  All versions from
	 * index 0 through that index have LSN <= lsn (they are sorted
	 * ascending).  Return a pointer to the start of the array and the
	 * count.
	 */
	low = 0;
	high = node->num_versions;
	result = -1;

	while (low < high)
	{
		int		mid = low + (high - low) / 2;

		if (node->versions[mid].lsn <= lsn)
		{
			result = mid;
			low = mid + 1;
		}
		else
		{
			high = mid;
		}
	}

	if (result < 0)
		return 0;

	*versions_out = node->versions;
	return result + 1;			/* count of matching versions */
}

int
StrataMemTableGetVersionCount(StrataMemTable *layer,
								 const StrataKey *key)
{
	StrataMemTableNode search_node;
	StrataMemTableNode *node;

	memset(&search_node, 0, sizeof(search_node));
	search_node.key = *key;

	node = (StrataMemTableNode *) rbt_find(layer->tree, (RBTNode *) &search_node);
	if (node == NULL)
		return 0;

	return node->num_versions;
}

bool
StrataMemTableGetVersion(StrataMemTable *layer,
							const StrataKey *key,
							int version_idx,
							XLogRecPtr *lsn,
							StrataMemTableEntry *entry)
{
	StrataMemTableNode search_node;
	StrataMemTableNode *node;

	memset(&search_node, 0, sizeof(search_node));
	search_node.key = *key;

	node = (StrataMemTableNode *) rbt_find(layer->tree, (RBTNode *) &search_node);
	if (node == NULL)
		return false;

	if (version_idx < 0 || version_idx >= node->num_versions)
		return false;

	*lsn = node->versions[version_idx].lsn;
	*entry = node->versions[version_idx].index_entry;
	return true;
}

void
StrataMemTableDestroy(StrataMemTable *layer)
{
	if (!layer->shmem_mode)
	{
		/* File mode: close and delete ephemeral file */
		if (layer->ephemeral_fd >= 0)
		{
			close(layer->ephemeral_fd);
			layer->ephemeral_fd = -1;
		}

		if (layer->ephemeral_path[0] != '\0')
			unlink(layer->ephemeral_path);
	}

	/*
	 * Note: tree nodes, version arrays, and inline blob data are all in the
	 * bump allocator pool. The caller should call StrataMemPoolReset() to
	 * free everything. We don't reset the pool here because the layer struct
	 * itself is also allocated from the pool.
	 */
}
