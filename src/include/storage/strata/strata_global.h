/*-------------------------------------------------------------------------
 *
 * strata_global.h
 *	  Global state for the Strata versioned layer storage engine.
 *
 *	  Manages shared memory allocation, GUC configuration, layer map,
 *	  in-memory layer lifecycle, and WAL retention.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_global.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_GLOBAL_H
#define STRATA_GLOBAL_H

#include "port/atomics.h"
#include "storage/condition_variable.h"
#include "storage/strata/strata_types.h"
#include "storage/strata/strata_key.h"
#include "storage/strata/strata_memtable.h"
#include "storage/strata/strata_filemap.h"
#include "storage/strata/strata_storage.h"
#include "storage/strata/strata_tslsn.h"
#include "storage/strata/strata_snapshot.h"
#include "storage/lwlock.h"

/* Forward declaration: avoids including latch.h in this header */
struct Latch;

/*
 * Pool ring buffer: replaces the old 2-pool double-buffering scheme.
 *
 * N pools organized as a ring.  One is ACTIVE (receiving writes), zero or
 * more are FROZEN (queued for flush), and zero or more are being FLUSHED
 * to disk.  When the active pool fills, it is frozen and the next FREE
 * pool becomes active.  If no free pool is available, ingest stalls
 * (back-pressure).
 */
#define STRATA_NUM_POOLS_DEFAULT	4
#define STRATA_NUM_POOLS_MAX		8

/*
 * Pool headroom: extra physical memory beyond the configured pool size.
 * After each fully-ingested WAL record, we check pool->used against the
 * configured target size.  The headroom ensures the last record that
 * crosses the target can still complete without pool exhaustion.
 * 4MB is generous: worst-case normal record ≈ 300KB (32 FPI blocks).
 */
#define STRATA_POOL_HEADROOM_MB		4

typedef enum StrataPoolState
{
	STRATA_POOL_FREE = 0,		/* available for use */
	STRATA_POOL_ACTIVE,			/* currently receiving writes */
	STRATA_POOL_FROZEN,			/* frozen, queued for flush */
	STRATA_POOL_FLUSHING,		/* flush worker is writing to disk */
	STRATA_POOL_FLUSH_COMPLETE	/* flushed to disk, awaiting snapshot drain */
} StrataPoolState;

typedef struct StrataPoolSlot
{
	StrataMemPool		pool;			/* the bump allocator */
	StrataPoolState		state;			/* state machine */
	StrataMemTable   *memtable;			/* memtable using this pool (NULL if FREE) */
	XLogRecPtr			freeze_lsn;		/* LSN at which this pool was frozen */
	pg_atomic_uint32	refcount;		/* reader references (for safe destruction) */
} StrataPoolSlot;

/*
 * Global state: lives in shared memory.
 *
 * Allocated once at server startup via StrataGlobalShmemInit().
 * All backends access this through the StrataGlobal pointer.
 */
typedef struct StrataGlobalState
{
	/* Configuration */
	bool		enabled;				/* strata_enabled GUC */

	/* Storage backend (path management) */
	StrataStorageBackend storage;

	/* Layer map: index over all layers */
	StrataFileMap file_map;

	/*
	 * [Zhao] persisted_lsn and ingested_lsn are read by backends without
	 * locks (e.g. StrataGetRetentionLsn, StrataWaitForIngest).  This is
	 * safe on x86-64: aligned 64-bit loads/stores are hardware-atomic,
	 * x86 TSO guarantees store-visibility order, and every unlocked read
	 * site is separated from the next by an opaque function call (CV
	 * sleep, elog, etc.) that acts as a compiler barrier.  If pgStrata
	 * ever targets 32-bit, convert these to pg_atomic_uint64.
	 */

	/* WAL retention: don't recycle WAL before this LSN */
	XLogRecPtr	persisted_lsn;

	/* Async WAL ingest: LSN up to which StrataWalCatchUp has processed */
	XLogRecPtr	ingested_lsn;

	/* Pool ring buffer */
	int			num_pools;				/* from GUC strata_num_pools */
	int			active_pool_idx;		/* index of the ACTIVE slot */
	uint64		pool_target_size;		/* logical limit (strata_pool_size_mb) */
	StrataPoolSlot slots[STRATA_NUM_POOLS_MAX];

	/* Lock for pool swap and global state changes */
	LWLock		global_lock;

	/* Dedicated lock for relsize cache (avoids contention with global_lock) */
	LWLock		relsize_lock;

	/*
	 * Flush queue: circular buffer of pool slot indices awaiting flush.
	 * Single producer (ingest/main), single consumer (flush worker).
	 * Protected by global_lock.
	 */
	int			flush_queue[STRATA_NUM_POOLS_MAX];
	int			flush_queue_head;		/* next to dequeue (flush worker reads) */
	int			flush_queue_tail;		/* next to enqueue (ingest writes) */
	int			flush_queue_count;		/* items in queue */

	/* Background worker coordination */
	struct Latch *flush_worker_latch;	/* set by: flush worker on start */
	pid_t		flush_worker_pid;
	struct Latch *ingest_worker_latch;	/* set by: ingest worker on start */
	pid_t		ingest_worker_pid;
	struct Latch *compact_worker_latch;	/* set by: compact worker on start */
	pid_t		compact_worker_pid;

	/* True after startup synchronous catch-up completes */
	bool		initial_catchup_done;

	/* Condition variable: signaled when ingested_lsn advances */
	ConditionVariable ingest_cv;

	/*
	 * pool_free_cv removed: V1 has a single ingest worker, so
	 * SetLatch(ingest_worker_latch) suffices when a pool becomes free.
	 */

	/*
	 * Snapshot: lock-free read snapshots of the layer map.
	 *
	 * Readers acquire a reference to the current snapshot via atomic increment.
	 * Writers install a new snapshot atomically after modifying the layer map.
	 * Eliminates file_map.lock entirely.
	 */
	StrataSnapshot snapshot_slots[STRATA_MAX_SNAPSHOT_SLOTS];
	pg_atomic_uint32 current_snapshot_idx;	/* index into snapshot_slots[] */
	uint64			next_snapshot_version;	/* monotonic counter (under global_lock) */

	/* Compaction / retention state */
	bool		compaction_in_progress;		/* simple mutex */
	XLogRecPtr	retention_lsn;				/* cached retention boundary */
	XLogRecPtr	last_retention_lsn;			/* last retention LSN applied */

	/*
	 * Image generation state (compact worker only).
	 *
	 * last_image_check_lsn gates trigger evaluation (persisted in the
	 * layer manifest so the gate survives restarts).  The resume key
	 * marks where a preempted generation pass left off; it is
	 * process-lifetime state only — after a restart the trigger
	 * recomputation regenerates whatever is missing, since images are
	 * derived data.  All fields are modified under global_lock.
	 */
	XLogRecPtr	last_image_check_lsn;
	StrataKey	image_resume_key;
	bool		image_resume_valid;

	/*
	 * Deferred file deletion: old layer files that can't be deleted
	 * until all Snapshots referencing them have drained.
	 */
#define STRATA_MAX_PENDING_DELETIONS	512
	struct
	{
		char		filepath[MAXPGPATH];
		uint64		obsolete_snap_version;	/* snapshot version when file became obsolete */
	}			pending_deletions[STRATA_MAX_PENDING_DELETIONS];
	int			num_pending_deletions;

	/* Monotonic counter for unique layer filenames (atomic for lock-free alloc) */
	pg_atomic_uint32 next_layer_file_id;

	/* Counter of ts-lsn entries ingested (for diagnostics / tests) */
	pg_atomic_uint32 tslsn_ingest_count;

	/*
	 * Running max(xid+1) across all commits seen during ingest.
	 *
	 * Written by the ingest worker (single-writer), read by backends
	 * via StrataTsLsnGetMaxXid().  Must be in shared memory so the
	 * value survives ingest worker crash-restart and is visible to
	 * all processes.  Atomic so readers never observe a torn value
	 * and the compiler cannot hoist the load out of a polling loop.
	 */
	pg_atomic_uint32 tslsn_max_xid;

	/*
	 * Pool memory follows this struct in shared memory.
	 * slots[i].pool.base points into the pool region.
	 */
} StrataGlobalState;

/* Global pointer: set during shmem init, valid in all backends */
extern StrataGlobalState *StrataGlobal;

/* GUC variables */
extern bool strata_enabled;
extern int	strata_pool_size_mb;		/* per-pool size in MB */
extern int	strata_num_pools;			/* number of pool slots (2-8) */
extern char *strata_travel_time;		/* Time Travel target timestamp */
extern int	strata_l0_compaction_trigger;	/* L0 count that triggers compaction */
extern int	strata_target_file_size_mb;		/* max L1 file size before splitting */
extern char *strata_retention_period;		/* retention window (interval string) */
extern int	strata_image_creation_threshold;	/* delta stack height that triggers reimaging */
extern int	strata_image_check_distance_mb;		/* WAL MB between image-trigger evaluations */
extern int	strata_image_preempt_l0;			/* L0 count at which image generation yields */
extern int	strata_freeze_wal_distance_mb;		/* WAL MB since last freeze that triggers a freeze */
extern int	strata_freeze_timeout;				/* seconds since last freeze that triggers a freeze */
extern int	strata_max_pinned_wal_mb;			/* pinned-WAL warning threshold */

/*
 * Per-backend work buffers: preallocated page-sized scratch buffers
 * to avoid repeated stack allocation in hot paths.
 *
 * Process-local (not in shared memory), one per backend.  Classified
 * by usage to prevent conflicts if reconstruction is ever called from
 * within an ingest code path.
 */
typedef struct StrataWorkBuffers
{
	/* Reconstruction: scratch buffer for page/relsize reconstruction */
	char	reconstruct_page[BLCKSZ];
} StrataWorkBuffers;

extern StrataWorkBuffers *StrataWorkBufs;

/* ----------------------------------------------------------------
 *	Shared memory interface
 * ----------------------------------------------------------------
 */

/*
 * Calculate shared memory size needed for strata.
 * Called during CalculateShmemSize() in ipci.c.
 */
extern Size StrataGlobalShmemSize(void);

/*
 * Initialize strata shared memory structures.
 * Called during CreateOrAttachShmemStructs() in ipci.c.
 */
extern void StrataGlobalShmemInit(void);

/* ----------------------------------------------------------------
 *	Runtime interface
 * ----------------------------------------------------------------
 */

/*
 * Per-backend initialization. Called from strata_init() (smgr init).
 */
extern void StrataGlobalBackendInit(void);

/*
 * Get the current open (writable) in-memory layer.
 * Returns NULL if strata is not enabled.
 */
extern StrataMemTable *StrataGetOpenLayer(void);

/*
 * Get the active memory pool for the open memtable.
 */
extern StrataMemPool *StrataGetActivePool(void);

/*
 * Load existing persisted layer files from pg_strata/ on startup.
 */
extern void StrataLoadPersistedLayers(void);

/*
 * Get the WAL retention LSN (strata_persisted_lsn).
 * WAL before this LSN can be recycled by PG.
 */
extern XLogRecPtr StrataGetRetentionLsn(void);

/*
 * Advance the persisted LSN after a layer flush.
 */
extern void StrataAdvancePersistedLsn(XLogRecPtr new_lsn);

/*
 * Persist/load ingested_lsn to/from disk.
 * Survives restarts so catch-up starts from the correct position.
 */
extern void StrataPersistIngestedLsn(void);
extern void StrataLoadIngestedLsn(void);

/*
 * Layer manifest: crash-safe record of active layer files.
 *
 * Written atomically (write tmp, fsync, rename) after flush, compaction,
 * and retention.  On recovery, read the manifest instead of scanning the
 * directory.  Orphan files not in the manifest are cleaned up.
 */
extern void StrataWriteLayerManifest(void);
extern bool StrataLoadLayerManifest(void);

#endif							/* STRATA_GLOBAL_H */
