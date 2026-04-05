/*-------------------------------------------------------------------------
 *
 * strata_filemap.h
 *	  File map: index over all layers for a timeline.
 *
 *	  Given (Key, LSN), finds the appropriate layer to read.
 *	  Tracks both in-memory and on-disk layers.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_filemap.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_FILEMAP_H
#define STRATA_FILEMAP_H

#include "storage/strata/strata_types.h"
#include "storage/strata/strata_key.h"
#include "storage/strata/strata_memtable.h"

/*
 * Layer descriptor for on-disk layers.
 *
 * All on-disk layers are delta layers.  If image layers are needed in the
 * future, add an is_delta flag here plus stop-point semantics in search
 * and reconstruction (see git history for the removed image layer code).
 */
typedef struct StrataLayerDesc
{
	StrataKey		key_start;
	StrataKey		key_end;
	XLogRecPtr		lsn_start;		/* inclusive */
	XLogRecPtr		lsn_end;		/* exclusive */
	bool			is_l1;			/* false = L0 (flush output), true = L1 (compaction output) */
	StrataTimelineId timeline_id;
	uint64			file_size;
	char			filepath[MAXPGPATH];
	/* Cached from summary */
	uint32			index_start_blk;
	uint32			index_root_blk;
} StrataLayerDesc;

/*
 * Search result from the layer map.
 */
typedef struct StrataFileMapSearchResult
{
	enum
	{
		STRATA_LAYER_NONE,		/* key not found */
		STRATA_FOUND_MEMTABLE,		/* found in in-memory layer */
		STRATA_LAYER_ONDISK		/* found in on-disk layer */
	}			type;

	/* For INMEM: the in-memory layer and the index entry */
	StrataMemTable *inmem_layer;
	StrataMemTableEntry inmem_entry;

	/* For ONDISK: the layer descriptor */
	StrataLayerDesc *ondisk_layer;
} StrataFileMapSearchResult;

/* Fixed-size limits for layer map arrays in shared memory */
#define STRATA_MAX_L0_LAYERS		256		/* flush output (full key range) */
#define STRATA_MAX_L1_LAYERS		2048	/* compaction output (narrow key range) */
#define STRATA_MAX_ONDISK_LAYERS	(STRATA_MAX_L0_LAYERS + STRATA_MAX_L1_LAYERS)
#define STRATA_MAX_FROZEN_MEMTABLES	8

/*
 * The layer map for a timeline.
 *
 * All arrays are inline in the struct (not palloc'd) so they live in
 * shared memory and are visible to all backends.
 */
typedef struct StrataFileMap
{
	/* In-memory memtables */
	StrataMemTable *memtable;		/* current, receiving writes */
	StrataMemTable *frozen_memtables[STRATA_MAX_FROZEN_MEMTABLES];
	int			num_frozen;

	/* L0: flush output (full key range), sorted by lsn_end descending */
	StrataLayerDesc l0_layers[STRATA_MAX_L0_LAYERS];
	int			num_l0;

	/* L1: compaction output (narrow key range), sorted by key_start ascending */
	StrataLayerDesc l1_layers[STRATA_MAX_L1_LAYERS];
	int			num_l1;

	/*
	 * No concurrency lock here: the layer map is the authoritative state
	 * modified by writers under global_lock.  Readers use Snapshot
	 * snapshots (see strata_snapshot.h).
	 */
} StrataFileMap;

/*
 * Initialize a layer map.
 */
extern void StrataFileMapInit(StrataFileMap *map);

/*
 * Register an on-disk layer (after flush or compaction).
 * Caller must hold global_lock or be in single-threaded startup.
 */
extern void StrataFileMapInsert(StrataFileMap *map,
								 const StrataLayerDesc *desc);

/*
 * Remove an on-disk layer (after GC).
 * Caller must hold global_lock.
 */
extern void StrataFileMapRemove(StrataFileMap *map,
								 const char *filepath);

/*
 * Search for the best layer containing (key, lsn).
 *
 * Searches in order: open memtable, frozen layers, on-disk layers.
 *
 * Not used on the read path (reads use snapshots).
 * Kept for internal use during ingest.
 */
extern StrataFileMapSearchResult StrataFileMapSearch(StrataFileMap *map,
													   const StrataKey *key,
													   XLogRecPtr lsn);

/*
 * Add a frozen in-memory layer to the frozen_memtables array.
 * Caller must hold global_lock.
 */
extern void StrataFileMapAddFrozen(StrataFileMap *map,
									StrataMemTable *layer);

/*
 * Remove a frozen in-memory layer from the frozen_memtables array.
 * Called after the frozen layer has been flushed to a delta layer.
 * Caller must hold global_lock.
 */
extern void StrataFileMapRemoveFrozen(StrataFileMap *map,
									   StrataMemTable *layer);

#endif							/* STRATA_FILEMAP_H */
