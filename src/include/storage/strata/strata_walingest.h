/*-------------------------------------------------------------------------
 *
 * strata_walingest.h
 *	  WAL ingest for the Strata storage engine.
 *
 *	  Async WAL ingest: reads WAL records from pg_wal/ files using
 *	  XLogReader and stores block data + metadata in the in-memory layer.
 *
 *	  FPI blocks: RestoreBlockImage from WAL, store full page image.
 *	  Non-FPI blocks: store raw XLogRecord bytes for later redo.
 *	  Record-level: CLOG, XACT, MULTIXACT, checkpoint, relmap, etc.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_walingest.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_WALINGEST_H
#define STRATA_WALINGEST_H

#include "postgres.h"
#include "access/xlogdefs.h"

/*
 * Catch up WAL ingest from disk.
 *
 * Reads WAL records using XLogReader, starting from ingested_lsn
 * (or WAL segment 1 on first startup after initdb).  Processes all
 * records up to the current WAL write position, storing block data
 * and metadata into the in-memory layer.
 *
 * Called at startup (postmaster, single-threaded) and on-demand
 * via the strata_wal_catch_up() SQL function.
 */
extern void StrataWalCatchUp(void);

/*
 * Wait for the background ingest worker to reach a target LSN.
 *
 * Used by backends that need WAL ingested up to a specific point
 * (e.g., Time Travel activation, test SQL function).
 *
 * timeout_ms: overall timeout in milliseconds (0 = no timeout).
 *
 * Returns true if ingested_lsn >= target_lsn, false on timeout.
 *
 * Falls back to synchronous StrataWalCatchUp() if the ingest worker
 * is not running (e.g., during startup or if strata is disabled).
 */
extern bool StrataWaitForIngest(XLogRecPtr target_lsn, long timeout_ms);

#endif							/* STRATA_WALINGEST_H */
