/*-------------------------------------------------------------------------
 *
 * strata_memtable.h
 *	  In-memory memtable for the Strata storage engine.
 *
 *	  The memtable is the active write target. WAL ingest writes
 *	  entries here; page reads check here first before on-disk layers.
 *
 *	  Architecture:
 *	    - Index: rbtree with bump allocator (shmem pool)
 *	    - Data: shmem pool (production) or append-only ephemeral file
 *	    - Concurrency: LWLock (shared for reads, exclusive for writes)
 *
 *	  Lifecycle: Open -> Frozen -> Flushed (to delta layer)
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_memtable.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_MEMTABLE_H
#define STRATA_MEMTABLE_H

#include "storage/strata/strata_types.h"
#include "storage/strata/strata_key.h"
#include "storage/lwlock.h"
#include "lib/rbtree.h"

/*
 * IndexEntry: packed into uint64.
 *   Bit 0:       will_init flag
 *   Bit 1:       is_image flag (true = full page image, not WAL record)
 *   Bits 2..31:  data length (30 bits, max ~1 GB)
 *   Bits 32..63: offset in ephemeral file
 */
typedef uint64 StrataMemTableEntry;

static inline StrataMemTableEntry
StrataMemTableEntryCreate(uint64 pos, uint32 len,
							bool will_init, bool is_image)
{
	Assert(pos <= (uint64) 0xFFFFFFFF);
	Assert(len <= 0x3FFFFFFF);
	return ((pos & 0xFFFFFFFF) << 32) |
		   ((uint64)(len & 0x3FFFFFFF) << 2) |
		   (is_image ? 2 : 0) |
		   (will_init ? 1 : 0);
}

static inline uint64
StrataMemTableEntryGetPos(StrataMemTableEntry entry)
{
	return (entry >> 32) & 0xFFFFFFFF;
}

static inline uint32
StrataMemTableEntryGetLen(StrataMemTableEntry entry)
{
	return (uint32)((entry >> 2) & 0x3FFFFFFF);
}

static inline bool
StrataMemTableEntryGetWillInit(StrataMemTableEntry entry)
{
	return (entry & 1) != 0;
}

static inline bool
StrataMemTableEntryGetIsImage(StrataMemTableEntry entry)
{
	return (entry & 2) != 0;
}

/*
 * Per-key LSN entry: (LSN, IndexEntry) pair.
 */
typedef struct StrataLsnEntry
{
	XLogRecPtr				lsn;
	StrataMemTableEntry	index_entry;
} StrataLsnEntry;

/*
 * Per-key node in the rbtree. Contains the key and a dynamic array
 * of (LSN, IndexEntry) pairs sorted by LSN ascending.
 */
typedef struct StrataMemTableNode
{
	RBTNode		rbt;			/* must be first (rbtree requirement) */
	StrataKey	key;
	int			num_versions;
	int			max_versions;
	StrataLsnEntry *versions;	/* dynamic array, allocated from pool */
} StrataMemTableNode;

/*
 * Simple bump allocator for shared memory pool.
 * Allocates forward, frees everything at once on reset.
 */
typedef struct StrataMemPool
{
	char	   *base;
	uint64		size;
	uint64		used;			/* next allocation offset */
} StrataMemPool;

/*
 * The in-memory layer.
 *
 * Supports two modes:
 *   - Shmem mode (ephemeral_path == NULL): blob data stored inline in the
 *     shared memory pool. No file I/O on the hot path. Used in server mode.
 *   - File mode (ephemeral_path != NULL): blob data written to an ephemeral
 *     file. Used in standalone test mode.
 */
typedef struct StrataMemTable
{
	/* LSN range */
	XLogRecPtr	start_lsn;		/* inclusive */
	XLogRecPtr	end_lsn;		/* exclusive; InvalidXLogRecPtr while open */
	bool		frozen;

	/* Index: rbtree of StrataMemTableNode */
	RBTree	   *tree;
	StrataMemPool *pool;

	/*
	 * Shmem mode: blob data stored inline in pool.
	 * data_base points to the start of the data region in the pool.
	 * data_offset tracks the next write position relative to data_base.
	 *
	 * File mode: blob data in ephemeral file.
	 * ephemeral_fd is the file descriptor.
	 * file_size tracks the current file size.
	 */
	bool		shmem_mode;
	char	   *data_base;		/* shmem mode: base of inline data region */
	uint64		data_capacity;	/* shmem mode: max bytes for inline data */
	uint64		data_offset;	/* current write offset (both modes) */

	/* Ephemeral file (file mode only) */
	char		ephemeral_path[MAXPGPATH];
	int			ephemeral_fd;
	uint64		file_size;		/* file mode only */

	/* Concurrency */
	LWLock		lock;

	/* Timeline */
	StrataTimelineId timeline_id;

	/* Pool slot index: identifies which StrataPoolSlot this layer uses */
	int			pool_slot_idx;
} StrataMemTable;

/*
 * Initialize a memory pool from a pre-allocated buffer.
 */
extern void StrataMemPoolInit(StrataMemPool *pool, char *base, uint64 size);

/*
 * Allocate from pool. Returns NULL if pool exhausted.
 */
extern void *StrataMemPoolAlloc(StrataMemPool *pool, Size size);

/*
 * Reset pool: frees all allocations at once.
 */
extern void StrataMemPoolReset(StrataMemPool *pool);

/*
 * Create a new in-memory layer.
 *
 * pool: shared memory pool for rbtree nodes and version arrays
 * ephemeral_path: path for the ephemeral data file (NULL for shmem mode)
 * timeline_id: the timeline this layer belongs to
 * start_lsn: the LSN at which this layer begins accepting writes
 * pool_slot_idx: index into StrataGlobal->slots[] (-1 for standalone tests)
 */
extern StrataMemTable *StrataMemTableCreate(StrataMemPool *pool,
												const char *ephemeral_path,
												StrataTimelineId timeline_id,
												XLogRecPtr start_lsn,
												int pool_slot_idx);

/*
 * Write an entry to the in-memory layer.
 *
 * Appends data to the ephemeral file, updates the index.
 * Caller must hold exclusive lock.
 */
extern int	StrataMemTablePut(StrataMemTable *layer,
								const StrataKey *key,
								XLogRecPtr lsn,
								const char *data, uint32 data_len,
								bool will_init, bool is_image);

/*
 * Search for the latest entry for (key, lsn) where entry_lsn <= lsn.
 *
 * Caller must hold shared or exclusive lock.
 * If found, fills in *entry and returns true.
 */
extern bool StrataMemTableGet(StrataMemTable *layer,
								const StrataKey *key,
								XLogRecPtr lsn,
								StrataMemTableEntry *entry);

/*
 * Collect all versions for a key with LSN <= requested LSN.
 *
 * Returns the count of matching versions (0 = key not found or no
 * versions at or below the requested LSN).  *versions_out is set to
 * point directly into the node's version array (ascending LSN order,
 * oldest first).  The pointer is only valid while the caller holds the
 * layer's LW_SHARED or LW_EXCLUSIVE lock.
 *
 * Callers typically iterate in reverse (newest first) for reconstruction.
 */
extern int	StrataMemTableCollect(StrataMemTable *layer,
									const StrataKey *key,
									XLogRecPtr lsn,
									StrataLsnEntry **versions_out);

/*
 * Read data from the ephemeral file at the given offset.
 * No lock needed: ephemeral file is append-only (immutable data).
 */
extern int	StrataMemTableReadData(StrataMemTable *layer,
									 uint64 offset, uint32 len,
									 char *buffer);

/*
 * Freeze the layer: set end_lsn, no more writes allowed.
 */
extern void StrataMemTableFreeze(StrataMemTable *layer,
								   XLogRecPtr end_lsn);

/*
 * Visitor callback for iterating all entries in sorted order.
 * Called with (key, lsn, index_entry) for each entry.
 * Return true to continue, false to stop.
 */
typedef bool (*StrataMemTableVisitorFn)(const StrataKey *key,
									 XLogRecPtr lsn,
									 StrataMemTableEntry entry,
									 void *arg);

/*
 * Iterate all entries in (key, lsn) sorted order.
 * Used by the flush worker to write entries to a delta layer.
 * Layer should be frozen before calling this.
 */
extern void StrataMemTableIterate(StrataMemTable *layer,
									StrataMemTableVisitorFn visitor,
									void *arg);

/*
 * Get the number of versions stored for a key.
 * Returns 0 if the key is not found.
 * Caller must hold shared or exclusive lock.
 */
extern int	StrataMemTableGetVersionCount(StrataMemTable *layer,
											 const StrataKey *key);

/*
 * Get a specific version by index (0 = oldest, num_versions-1 = newest).
 * Returns true if found, fills in lsn and entry.
 * Caller must hold shared or exclusive lock.
 */
extern bool StrataMemTableGetVersion(StrataMemTable *layer,
										const StrataKey *key,
										int version_idx,
										XLogRecPtr *lsn,
										StrataMemTableEntry *entry);

/*
 * Floor search: find the entry with the largest key <= target_key.
 *
 * Returns true if found, filling result_key, result_lsn (of the latest
 * version), and result_entry.  Caller must hold shared or exclusive lock.
 */
extern bool StrataMemTableFloor(StrataMemTable *layer,
								  const StrataKey *target_key,
								  StrataKey *result_key,
								  XLogRecPtr *result_lsn,
								  StrataMemTableEntry *result_entry);

/*
 * Destroy the layer: close ephemeral file, reset pool.
 * Call after the layer has been flushed to a delta layer.
 */
extern void StrataMemTableDestroy(StrataMemTable *layer);

#endif							/* STRATA_MEMTABLE_H */
