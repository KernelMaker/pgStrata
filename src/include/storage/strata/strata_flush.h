/*-------------------------------------------------------------------------
 *
 * strata_flush.h
 *	  Layer flush: freeze in-memory layer and write to delta layer file.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_flush.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_FLUSH_H
#define STRATA_FLUSH_H

#include "access/xlogdefs.h"
#include "storage/strata/strata_global.h"

/*
 * Flush the current open in-memory layer to a delta layer file on disk.
 * Freezes the layer, writes to disk, registers in layer map, creates
 * a new open memtable.  Synchronous: blocks until complete.
 *
 * Returns the number of entries flushed, or -1 on error.
 */
extern int	StrataFlushLayer(void);

/*
 * Flush variant that accepts an explicit freeze LSN.
 *
 * Used during WAL re-ingestion at startup, when GetInsertRecPtr()
 * returns 0 (XLogCtl not yet initialized).  If freeze_lsn is
 * InvalidXLogRecPtr, falls back to ingested_lsn.
 *
 * Synchronous: blocks until complete.
 */
extern int	StrataFlushLayerAtLsn(XLogRecPtr freeze_lsn);

/*
 * Freeze the current open memtable and enqueue for background flush.
 *
 * Steps 1-3 of the flush lifecycle: freeze the layer, add it to the
 * layer map's frozen_memtables[], create a new open memtable, enqueue the
 * frozen pool slot for the background flush worker.
 *
 * Returns the pool slot index that was frozen, or -1 on error.
 */
/*
 * StrataFreezeAndEnqueue failure codes.  NO_POOL clears once the flush
 * worker frees a slot; NO_WAL clears only once more WAL has been
 * ingested past the open memtable's start, so a caller that ingests
 * must not wait for it.
 */
#define STRATA_FREEZE_NO_POOL	(-1)
#define STRATA_FREEZE_NO_WAL	(-2)

extern int	StrataFreezeAndEnqueue(XLogRecPtr freeze_lsn);

/*
 * Flush a single frozen pool slot to a delta layer file.
 *
 * Steps 4-7 of the flush lifecycle: write delta file, register in
 * layer map, remove from frozen_memtables[], advance persisted_lsn,
 * destroy old layer, reset pool.
 *
 * Called by the background flush worker or synchronously during
 * startup/shutdown.
 *
 * Returns the number of entries flushed, or -1 on error.
 */
extern int	StrataFlushFrozenLayer(StrataPoolSlot *slot);

/*
 * Dequeue a pool slot index from the flush queue.
 * Caller must hold global_lock.
 * Returns -1 if queue is empty.
 */
extern int	strata_flush_queue_dequeue(void);

#endif							/* STRATA_FLUSH_H */
