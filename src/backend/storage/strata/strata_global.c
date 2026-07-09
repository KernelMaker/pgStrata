/*-------------------------------------------------------------------------
 *
 * strata_global.c
 *	  Global state management for the Strata storage engine.
 *
 *	  Handles shared memory allocation, GUC configuration, layer file
 *	  loading on startup, and WAL retention management.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_global.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <dirent.h>
#include <sys/stat.h>

#include <fcntl.h>
#include <unistd.h>

#include "access/xlog.h"
#include "miscadmin.h"
#include "storage/fd.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "utils/memutils.h"
#include "storage/strata/strata_global.h"
#include "storage/strata/strata_relsize.h"
#include "storage/strata/strata_tslsn.h"
#include "storage/strata/strata_snapshot.h"
#include "storage/strata/strata_walingest.h"
#include "utils/guc.h"

/* GUC check hook for strata.retention_period */
extern bool strata_retention_period_check(char **newval, void **extra, GucSource source);

/* Global pointer to shared memory state */
StrataGlobalState *StrataGlobal = NULL;

/* GUC variables */
bool	strata_enabled = false;
int		strata_pool_size_mb = 128;		/* per-pool size in MB, default 128MB */
int		strata_num_pools = STRATA_NUM_POOLS_DEFAULT;	/* pool ring buffer size */
char   *strata_travel_time = NULL;		/* Time Travel target timestamp */
int		strata_l0_compaction_trigger = 4;	/* L0 count threshold for compaction */
int		strata_target_file_size_mb = 256;	/* max L1 file size in MB */
char   *strata_retention_period = NULL;		/* retention window (NULL = disabled) */
int		strata_image_creation_threshold = 3;	/* delta stack height; 0 = disabled */
int		strata_image_check_distance_mb = 0;		/* 0 = auto: 2 x pool size */
int		strata_image_preempt_l0 = 0;			/* 0 = auto: 3 x l0 trigger */
int		strata_freeze_wal_distance_mb = 256;	/* 0 = disabled */
int		strata_freeze_timeout = 300;			/* seconds; 0 = disabled */
int		strata_max_pinned_wal_mb = -1;			/* -1 = no warning */

/*
 * GUC check hook for strata.retention_period.
 * Reject non-empty values: retention trimming is not yet implemented.
 */
bool
strata_retention_period_check(char **newval, void **extra, GucSource source)
{
	if (*newval != NULL && (*newval)[0] != '\0')
	{
		GUC_check_errdetail("Retention trimming is not yet implemented in this release.");
		GUC_check_errhint("All layer history is retained. This feature is planned for a future release.");
		return false;
	}
	return true;
}

/*
 * StrataGlobalShmemSize
 *		Calculate shared memory needed for strata.
 */
Size
StrataGlobalShmemSize(void)
{
	Size	size;
	Size	pool_size;

	if (!strata_enabled)
		return 0;

	size = MAXALIGN(sizeof(StrataGlobalState));

	/* N pools for ring buffer (target size + headroom per pool) */
	pool_size = (Size) (strata_pool_size_mb + STRATA_POOL_HEADROOM_MB) * 1024 * 1024;
	size = add_size(size, mul_size(pool_size, strata_num_pools));

	/* Relsize cache */
	size = add_size(size, StrataRelSizeCacheShmemSize());

	return size;
}

/*
 * StrataGlobalShmemInit
 *		Initialize strata shared memory structures.
 *
 * Called from CreateOrAttachShmemStructs() in ipci.c.
 */
void
StrataGlobalShmemInit(void)
{
	bool	found;
	Size	pool_size;
	char   *pool_memory;
	int		i;

	if (!strata_enabled)
		return;

	/*
	 * [Zhao] TODO (DONE): strata reconstructs pages from versioned layers
	 * in smgr_readv(), which runs synchronously in the calling backend.
	 * PG18 async I/O workers (io_method=worker) dispatch reads via file
	 * descriptors in separate processes, bypassing smgr_readv() entirely.
	 * Strata has no real files to serve, so the workers fail with
	 * "strata storage does not support raw file descriptor access".
	 * FIXED: no io_method restriction anymore.  Normal-mode reads are
	 * served by md.c (strata_startreadv delegates to mdstartreadv, and
	 * strata_fd hands I/O workers the md file descriptor), so every
	 * io_method works.  Only Time Travel reads reconstruct from layers,
	 * and those bypass AIO entirely via smgr_force_sync_reads.
	 */

	StrataGlobal = (StrataGlobalState *)
		ShmemInitStruct("StrataGlobal",
						StrataGlobalShmemSize(),
						&found);

	if (!found)
	{
		/* First time: initialize everything */
		memset(StrataGlobal, 0, sizeof(StrataGlobalState));

		StrataGlobal->enabled = true;
		StrataGlobal->persisted_lsn = InvalidXLogRecPtr;
		StrataGlobal->ingested_lsn = InvalidXLogRecPtr;
		StrataGlobal->num_pools = strata_num_pools;
		StrataGlobal->active_pool_idx = 0;

		LWLockRegisterTranche(LWTRANCHE_FIRST_USER_DEFINED,
						  "StrataGlobalLock");
		LWLockRegisterTranche(LWTRANCHE_FIRST_USER_DEFINED + 1,
						  "StrataLayerLock");

		LWLockInitialize(&StrataGlobal->global_lock,
						 LWTRANCHE_FIRST_USER_DEFINED);
		LWLockInitialize(&StrataGlobal->relsize_lock,
						 LWTRANCHE_FIRST_USER_DEFINED);
		ConditionVariableInit(&StrataGlobal->ingest_cv);
		pg_atomic_init_u32(&StrataGlobal->tslsn_ingest_count, 0);
		pg_atomic_init_u32(&StrataGlobal->next_layer_file_id, 1);
		pg_atomic_init_u32(&StrataGlobal->tslsn_max_xid,
						   FirstNormalTransactionId);

		/* Initialize layer map */
		StrataFileMapInit(&StrataGlobal->file_map);

		/* Set up pool slots; memory follows the struct */
		StrataGlobal->pool_target_size = (uint64) strata_pool_size_mb * 1024 * 1024;
		pool_size = (Size) (strata_pool_size_mb + STRATA_POOL_HEADROOM_MB) * 1024 * 1024;
		pool_memory = ((char *) StrataGlobal) +
			MAXALIGN(sizeof(StrataGlobalState));

		for (i = 0; i < StrataGlobal->num_pools; i++)
		{
			StrataPoolSlot *slot = &StrataGlobal->slots[i];

			StrataMemPoolInit(&slot->pool,
							  pool_memory + (pool_size * i),
							  pool_size);
			slot->state = STRATA_POOL_FREE;
			slot->memtable = NULL;
			slot->freeze_lsn = InvalidXLogRecPtr;
			pg_atomic_init_u32(&slot->refcount, 0);
		}

		/* Slot 0 is the initial active pool */
		StrataGlobal->slots[0].state = STRATA_POOL_ACTIVE;

		elog(LOG, "strata: allocated %zu MB shared memory "
			 "(%d pools x %d MB + %zu KB overhead)",
			 StrataGlobalShmemSize() / (1024 * 1024),
			 strata_num_pools,
			 strata_pool_size_mb,
			 (MAXALIGN(sizeof(StrataGlobalState)) +
			  StrataRelSizeCacheShmemSize()) / 1024);

		/* Initialize storage backend and ensure pg_strata/ exists */
		StrataStorageInit(&StrataGlobal->storage, DataDir);
		{
			char	strata_dir[MAXPGPATH];

			snprintf(strata_dir, MAXPGPATH, "%s/pg_strata", DataDir);
			(void) mkdir(strata_dir, S_IRWXU);
		}

		/*
		 * Create the initial open in-memory layer.
		 * Use the active pool slot (slot 0).
		 * In shmem mode, no ephemeral file is needed.
		 */
		StrataGlobal->file_map.memtable =
			StrataMemTableCreate(&StrataGlobal->slots[0].pool,
								   NULL,	/* no ephemeral path in shmem mode */
								   RootStrataTimelineId,
								   InvalidXLogRecPtr,
								   0);		/* pool_slot_idx = 0 */
		StrataGlobal->slots[0].memtable = StrataGlobal->file_map.memtable;

		/* Initialize the relsize cache */
		StrataRelSizeCacheInit();

		/* Load any existing persisted layers from disk */
		StrataLoadPersistedLayers();

		/*
		 * Initialize Snapshot slot 0 from the current layer map
		 * state (open memtable + persisted on-disk layers).  Must be done
		 * before WAL catch-up, which uses StrataReconstructPage and
		 * may call StrataFlushLayerAtLsn (which installs new snapshots).
		 */
		StrataSnapshotInit();

		/*
		 * Load persisted ingested_lsn.
		 *
		 * With async WAL ingest, the layer file lsn_end reflects the
		 * freeze_lsn (which can be ahead of what was actually ingested).
		 * We persist ingested_lsn separately to pg_strata/ingested_lsn
		 * so the catch-up starts from the correct position.
		 */
		StrataLoadIngestedLsn();

		/*
		 * Reset ingested_lsn to persisted_lsn on startup.
		 *
		 * The in-memory layer lives in shared memory and is always lost
		 * on restart (crash or clean shutdown).  Data between persisted_lsn
		 * and ingested_lsn was only in the lost in-memory layer, so we
		 * must re-ingest from persisted_lsn to rebuild it.
		 *
		 * If no persisted layers exist (persisted_lsn == Invalid), reset
		 * ingested_lsn to Invalid so StrataWalCatchUp reads from segment 1.
		 */
		if (!XLogRecPtrIsInvalid(StrataGlobal->persisted_lsn))
		{
			if (StrataGlobal->ingested_lsn != StrataGlobal->persisted_lsn)
				elog(LOG, "strata: resetting ingested_lsn from %X/%X to persisted_lsn %X/%X (in-memory layer lost on restart)",
					 LSN_FORMAT_ARGS(StrataGlobal->ingested_lsn),
					 LSN_FORMAT_ARGS(StrataGlobal->persisted_lsn));
			StrataGlobal->ingested_lsn = StrataGlobal->persisted_lsn;
		}
		else
			StrataGlobal->ingested_lsn = InvalidXLogRecPtr;

		/*
		 * Allocate work buffers before re-ingestion.  This runs in the
		 * postmaster during shmem init, before any backend is forked.
		 * Child backends will re-allocate their own copy in
		 * StrataGlobalBackendInit().
		 */
		if (StrataWorkBufs == NULL)
			StrataWorkBufs = (StrataWorkBuffers *)
				MemoryContextAllocZero(TopMemoryContext,
									   sizeof(StrataWorkBuffers));

		/*
		 * Initialize ts-lsn max_xid from flushed layers, then extend
		 * during WAL catch-up.  On first startup no layers exist; the
		 * init is a no-op and max_xid starts at FirstNormalTransactionId.
		 */
		StrataTsLsnInitMaxXid();

		/* Catch up WAL to rebuild in-memory layer */
		{
			bool		first_startup = XLogRecPtrIsInvalid(StrataGlobal->persisted_lsn);
			XLogRecPtr	start_lsn = StrataGlobal->ingested_lsn;

			StrataWalCatchUp();

			if (first_startup)
				elog(LOG, "strata: first startup -- bootstrap data seeded, "
					 "ingested up to %X/%X",
					 LSN_FORMAT_ARGS(StrataGlobal->ingested_lsn));
			else
				elog(LOG, "strata: WAL catch-up complete -- "
					 "re-ingested from %X/%X to %X/%X",
					 LSN_FORMAT_ARGS(start_lsn),
					 LSN_FORMAT_ARGS(StrataGlobal->ingested_lsn));
		}

		/* Signal that initial catch-up is done; background workers can start */
		StrataGlobal->initial_catchup_done = true;
	}
	else
	{
		/* Reattaching (EXEC_BACKEND case); pointers already set up */
	}
}

/* Per-backend work buffers: NULL until StrataGlobalBackendInit() */
StrataWorkBuffers *StrataWorkBufs = NULL;

/*
 * StrataGlobalBackendInit
 *		Per-backend initialization.
 *
 * Called from strata_init() when the smgr subsystem initializes.
 * Allocates per-backend work buffers in TopMemoryContext so they
 * persist for the lifetime of the backend process.
 */
void
StrataGlobalBackendInit(void)
{
	if (!strata_enabled || StrataGlobal == NULL)
		return;

	StrataWorkBufs = (StrataWorkBuffers *)
		MemoryContextAllocZero(TopMemoryContext, sizeof(StrataWorkBuffers));
}

/*
 * StrataGetOpenLayer
 *		Get the current open (writable) in-memory layer.
 */
StrataMemTable *
StrataGetOpenLayer(void)
{
	if (!strata_enabled || StrataGlobal == NULL)
		return NULL;

	return StrataGlobal->file_map.memtable;
}

/*
 * StrataGetActivePool
 *		Get the memory pool for the current open memtable.
 */
StrataMemPool *
StrataGetActivePool(void)
{
	if (!strata_enabled || StrataGlobal == NULL)
		return NULL;

	return &StrataGlobal->slots[StrataGlobal->active_pool_idx].pool;
}

/*
 * StrataLoadPersistedLayers
 *		Scan pg_strata/timelines/1/ for existing delta layer files
 *		and register them in the layer map.
 */
void
StrataLoadPersistedLayers(void)
{
	char		timeline_path[MAXPGPATH];
	DIR		   *dir;
	struct dirent *de;
	int			loaded = 0;

	if (!strata_enabled || StrataGlobal == NULL)
		return;

	/* Try manifest first: it's the authoritative source after compaction */
	if (StrataLoadLayerManifest())
		return;

	StrataStorageTimelinePath(&StrataGlobal->storage,
							  RootStrataTimelineId,
							  timeline_path, sizeof(timeline_path));

	dir = opendir(timeline_path);
	if (dir == NULL)
	{
		/* No timeline directory yet; first run, nothing to load */
		elog(LOG, "strata: no persisted layers found at %s", timeline_path);
		return;
	}

	while ((de = readdir(dir)) != NULL)
	{
		StrataKey		key_start,
						key_end;
		XLogRecPtr		lsn_start,
						lsn_end;
		StrataLayerDesc desc;

		/* Skip . and .. */
		if (de->d_name[0] == '.')
			continue;

		/* Remove orphaned compaction/image temp files from a prior crash */
		if (strncmp(de->d_name, "compact_tmp_", 12) == 0 ||
			strncmp(de->d_name, "image_tmp_", 10) == 0)
		{
			char	tmp_path[MAXPGPATH];

			snprintf(tmp_path, MAXPGPATH, "%s/%s", timeline_path, de->d_name);
			elog(LOG, "strata: removing orphaned temp layer file %s", de->d_name);
			unlink(tmp_path);
			continue;
		}

		/* Try to parse as a delta layer filename */
		if (!StrataStorageParseLayerFilename(de->d_name,
											 &key_start, &key_end,
											 &lsn_start, &lsn_end))
			continue;			/* not a layer file */

		/* Build layer descriptor */
		memset(&desc, 0, sizeof(desc));
		desc.key_start = key_start;
		desc.key_end = key_end;
		desc.lsn_start = lsn_start;
		desc.lsn_end = lsn_end;
		desc.timeline_id = RootStrataTimelineId;

		/*
		 * Classify the layer kind.  Image layers materialize at a single
		 * LSN (lsn_start == lsn_end); delta layers always span a non-empty
		 * LSN range.  Among delta layers, full key range
		 * (StrataKeyMin..StrataKeyMax) is L0 (flush output), narrow key
		 * range is L1 (compaction output).
		 */
		if (lsn_start == lsn_end)
			desc.kind = STRATA_LAYER_IMAGE;
		else if (StrataKeyEq(&key_start, &StrataKeyMin) &&
				 StrataKeyEq(&key_end, &StrataKeyMax))
			desc.kind = STRATA_LAYER_L0;
		else
			desc.kind = STRATA_LAYER_L1;

		StrataStorageLayerPath(&StrataGlobal->storage,
							   RootStrataTimelineId,
							   de->d_name,
							   desc.filepath, sizeof(desc.filepath));

		/* Get file size */
		{
			struct stat st;

			if (stat(desc.filepath, &st) == 0)
				desc.file_size = st.st_size;
		}

		/* Register in layer map (single-threaded startup, no lock needed) */
		StrataFileMapInsert(&StrataGlobal->file_map, &desc);

		loaded++;

		/* Track the highest persisted LSN */
		if (lsn_end > StrataGlobal->persisted_lsn)
			StrataGlobal->persisted_lsn = lsn_end;

		/* Track the highest file_id for unique filename generation */
		{
			size_t namelen = strlen(de->d_name);

			if (namelen == 117 && de->d_name[108] == '-')
			{
				unsigned int fid;

				if (sscanf(&de->d_name[109], "%8X", &fid) == 1 &&
					fid >= pg_atomic_read_u32(&StrataGlobal->next_layer_file_id))
					pg_atomic_write_u32(&StrataGlobal->next_layer_file_id, fid + 1);
			}
		}
	}

	closedir(dir);

	if (loaded > 0)
		elog(LOG, "strata: loaded %d persisted layer files (%d L0, %d L1, %d image), persisted_lsn = %X/%X",
			 loaded,
			 StrataGlobal->file_map.num_l0,
			 StrataGlobal->file_map.num_l1,
			 StrataGlobal->file_map.num_images,
			 LSN_FORMAT_ARGS(StrataGlobal->persisted_lsn));
}

/* ----------------------------------------------------------------
 *	Layer Manifest: crash-safe record of active layer files
 * ----------------------------------------------------------------
 */

#define STRATA_MANIFEST_FILENAME	"layer_manifest"
#define STRATA_MANIFEST_TMP			"layer_manifest.tmp"

/*
 * StrataWriteLayerManifest
 *		Atomically write the current layer map to the manifest file.
 *
 * Writes to a temp file, fsyncs, then renames.  On crash between
 * rename and cleanup, recovery reads the manifest and ignores orphans.
 *
 * Caller must hold global_lock or be in single-threaded startup.
 */
void
StrataWriteLayerManifest(void)
{
	char		manifest_path[MAXPGPATH];
	char		tmp_path[MAXPGPATH];
	FILE	   *fp;
	StrataFileMap *map;
	int			i;

	if (!strata_enabled || StrataGlobal == NULL)
		return;

	snprintf(manifest_path, sizeof(manifest_path),
			 "%s/%s", StrataGlobal->storage.base_path, STRATA_MANIFEST_FILENAME);
	snprintf(tmp_path, sizeof(tmp_path),
			 "%s/%s", StrataGlobal->storage.base_path, STRATA_MANIFEST_TMP);

	fp = fopen(tmp_path, "w");
	if (fp == NULL)
	{
		elog(WARNING, "strata manifest: could not create %s: %m", tmp_path);
		return;
	}

	map = &StrataGlobal->file_map;

	fprintf(fp, "# pgStrata layer manifest v2\n");
	fprintf(fp, "next_file_id %08X\n",
			pg_atomic_read_u32(&StrataGlobal->next_layer_file_id));
	if (!XLogRecPtrIsInvalid(StrataGlobal->last_image_check_lsn))
		fprintf(fp, "image_check_lsn %X/%X\n",
				LSN_FORMAT_ARGS(StrataGlobal->last_image_check_lsn));

	/* Write L0 layers */
	for (i = 0; i < map->num_l0; i++)
	{
		/* Extract just the filename from the full filepath */
		const char *basename = strrchr(map->l0_layers[i].filepath, '/');

		basename = (basename != NULL) ? basename + 1 : map->l0_layers[i].filepath;
		fprintf(fp, "L0 %s\n", basename);
	}

	/* Write L1 layers */
	for (i = 0; i < map->num_l1; i++)
	{
		const char *basename = strrchr(map->l1_layers[i].filepath, '/');

		basename = (basename != NULL) ? basename + 1 : map->l1_layers[i].filepath;
		fprintf(fp, "L1 %s\n", basename);
	}

	/* Write image layers */
	for (i = 0; i < map->num_images; i++)
	{
		const char *basename = strrchr(map->image_layers[i].filepath, '/');

		basename = (basename != NULL) ? basename + 1 : map->image_layers[i].filepath;
		fprintf(fp, "IMG %s\n", basename);
	}

	if (fflush(fp) != 0 || fclose(fp) != 0)
	{
		elog(WARNING, "strata manifest: failed to write %s: %m", tmp_path);
		unlink(tmp_path);
		return;
	}

	/* Atomic rename (fsync + rename) */
	if (durable_rename(tmp_path, manifest_path, WARNING) != 0)
		elog(WARNING, "strata manifest: failed to rename %s to %s",
			 tmp_path, manifest_path);
}

/*
 * StrataLoadLayerManifest
 *		Load layers from the manifest file instead of directory scan.
 *
 * Returns true if a valid manifest was found and loaded.
 * Returns false if no manifest exists (fall back to directory scan).
 */
bool
StrataLoadLayerManifest(void)
{
	char		manifest_path[MAXPGPATH];
	char		timeline_path[MAXPGPATH];
	FILE	   *fp;
	char		line[MAXPGPATH + 16];
	int			loaded = 0;

	if (!strata_enabled || StrataGlobal == NULL)
		return false;

	snprintf(manifest_path, sizeof(manifest_path),
			 "%s/%s", StrataGlobal->storage.base_path, STRATA_MANIFEST_FILENAME);

	fp = fopen(manifest_path, "r");
	if (fp == NULL)
		return false;			/* no manifest; caller falls back to dir scan */

	StrataStorageTimelinePath(&StrataGlobal->storage,
							  RootStrataTimelineId,
							  timeline_path, sizeof(timeline_path));

	while (fgets(line, sizeof(line), fp) != NULL)
	{
		char		level[4];
		char		filename[MAXPGPATH];
		StrataKey	key_start, key_end;
		XLogRecPtr	lsn_start, lsn_end;
		StrataLayerDesc desc;

		/* Skip comments and blank lines */
		if (line[0] == '#' || line[0] == '\n')
			continue;

		/* Parse next_file_id header */
		{
			unsigned int fid;

			if (sscanf(line, "next_file_id %8X", &fid) == 1)
			{
				pg_atomic_write_u32(&StrataGlobal->next_layer_file_id, fid);
				continue;
			}
		}

		/* Parse image_check_lsn header (manifest v2) */
		{
			uint32	hi, lo;

			if (sscanf(line, "image_check_lsn %X/%X", &hi, &lo) == 2)
			{
				StrataGlobal->last_image_check_lsn =
					((XLogRecPtr) hi << 32) | lo;
				continue;
			}
		}

		if (sscanf(line, "%3s %1023s", level, filename) != 2)
			continue;

		/* Parse the layer filename */
		if (!StrataStorageParseLayerFilename(filename,
											 &key_start, &key_end,
											 &lsn_start, &lsn_end))
		{
			elog(WARNING, "strata manifest: unrecognized layer filename: %s",
				 filename);
			continue;
		}

		memset(&desc, 0, sizeof(desc));
		desc.key_start = key_start;
		desc.key_end = key_end;
		desc.lsn_start = lsn_start;
		desc.lsn_end = lsn_end;
		desc.timeline_id = RootStrataTimelineId;

		if (strcmp(level, "IMG") == 0)
			desc.kind = STRATA_LAYER_IMAGE;
		else if (strcmp(level, "L1") == 0)
			desc.kind = STRATA_LAYER_L1;
		else
			desc.kind = STRATA_LAYER_L0;

		snprintf(desc.filepath, MAXPGPATH, "%s/%s", timeline_path, filename);

		/* Get file size */
		{
			struct stat st;

			if (stat(desc.filepath, &st) == 0)
				desc.file_size = st.st_size;
			else
			{
				elog(WARNING, "strata manifest: layer file not found: %s",
					 desc.filepath);
				continue;
			}
		}

		StrataFileMapInsert(&StrataGlobal->file_map, &desc);
		loaded++;

		if (lsn_end > StrataGlobal->persisted_lsn)
			StrataGlobal->persisted_lsn = lsn_end;
	}

	fclose(fp);

	if (loaded > 0)
		elog(LOG, "strata: loaded %d layers from manifest (%d L0, %d L1, %d image), persisted_lsn = %X/%X",
			 loaded,
			 StrataGlobal->file_map.num_l0,
			 StrataGlobal->file_map.num_l1,
			 StrataGlobal->file_map.num_images,
			 LSN_FORMAT_ARGS(StrataGlobal->persisted_lsn));

	return true;
}

/*
 * StrataGetRetentionLsn
 *		Get the WAL retention LSN.
 *
 * PG must not recycle WAL before this LSN.  Pool rotation only happens
 * at clean record boundaries (freeze_lsn = ingested_lsn), so the
 * invariant persisted_lsn <= ingested_lsn holds naturally.  We return
 * persisted_lsn: WAL before this point has been captured in layer files.
 *
 * Before the first flush ever lands, persisted_lsn is Invalid but a
 * restart resets ingested_lsn to Invalid too, making StrataWalCatchUp
 * re-read from segment 1.  Everything must therefore be pinned in that
 * state; returning Invalid here would let checkpoints recycle segments
 * a later catch-up needs.  The pin relaxes to persisted_lsn as soon as
 * the first flush lands (durably: persisted_lsn is rebuilt from the
 * layer manifest on restart).
 */
XLogRecPtr
StrataGetRetentionLsn(void)
{
	if (!strata_enabled || StrataGlobal == NULL)
		return InvalidXLogRecPtr;

	if (XLogRecPtrIsInvalid(StrataGlobal->persisted_lsn))
		return (XLogRecPtr) wal_segment_size;	/* segment 1: catch-up start */

	return StrataGlobal->persisted_lsn;
}

/*
 * StrataAdvancePersistedLsn
 *		Advance the persisted LSN after a layer flush.
 */
void
StrataAdvancePersistedLsn(XLogRecPtr new_lsn)
{
	if (!strata_enabled || StrataGlobal == NULL)
		return;

	LWLockAcquire(&StrataGlobal->global_lock, LW_EXCLUSIVE);
	if (new_lsn > StrataGlobal->persisted_lsn)
		StrataGlobal->persisted_lsn = new_lsn;
	LWLockRelease(&StrataGlobal->global_lock);
}

/* ----------------------------------------------------------------
 *	Persisted ingested_lsn: survives restarts
 *
 *	With async WAL ingest, layer file lsn_end reflects the freeze_lsn
 *	(which may be ahead of actually ingested WAL).  We persist
 *	ingested_lsn separately so the next catch-up starts from the
 *	correct position.
 * ----------------------------------------------------------------
 */

#define STRATA_INGESTED_LSN_FILE	"pg_strata/ingested_lsn"

/*
 * StrataPersistIngestedLsn
 *		Write ingested_lsn to disk.
 *
 * Called after WAL catch-up completes and after each mid-catch-up flush.
 */
void
StrataPersistIngestedLsn(void)
{
	int		fd;
	char	buf[32];
	int		len;

	if (!strata_enabled || StrataGlobal == NULL)
		return;

	if (XLogRecPtrIsInvalid(StrataGlobal->ingested_lsn))
		return;

	len = snprintf(buf, sizeof(buf), "%X/%X\n",
				   LSN_FORMAT_ARGS(StrataGlobal->ingested_lsn));

	fd = open(STRATA_INGESTED_LSN_FILE,
			  O_WRONLY | O_CREAT | O_TRUNC | PG_BINARY, 0600);
	if (fd >= 0)
	{
		if (write(fd, buf, len) != len)
			elog(WARNING, "strata: failed to write ingested_lsn file: %m");
		pg_fsync(fd);
		close(fd);
	}
}

/*
 * StrataLoadIngestedLsn
 *		Load ingested_lsn from disk.
 *
 * Called at startup before WAL catch-up.  If the file doesn't exist
 * (first startup), ingested_lsn stays InvalidXLogRecPtr.
 */
void
StrataLoadIngestedLsn(void)
{
	int		fd;
	char	buf[32];
	int		nread;
	uint32	hi, lo;

	fd = open(STRATA_INGESTED_LSN_FILE, O_RDONLY | PG_BINARY, 0);
	if (fd < 0)
		return;					/* first startup; no file */

	nread = read(fd, buf, sizeof(buf) - 1);
	close(fd);

	if (nread <= 0)
		return;

	buf[nread] = '\0';

	if (sscanf(buf, "%X/%X", &hi, &lo) == 2)
	{
		StrataGlobal->ingested_lsn = ((XLogRecPtr) hi << 32) | lo;
		elog(LOG, "strata: loaded ingested_lsn = %X/%X from disk",
			 LSN_FORMAT_ARGS(StrataGlobal->ingested_lsn));
	}
}
