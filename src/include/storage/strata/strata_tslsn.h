/*-------------------------------------------------------------------------
 *
 * strata_tslsn.h
 *	  Timestamp-to-LSN index for Time Travel.
 *
 *	  During WAL ingest, XACT_COMMIT records are written to the layer
 *	  store as (TSLSN key, LSN) entries.  A floor search across layers
 *	  resolves a user-supplied timestamp to the LSN of the most recent
 *	  commit at or before that time, plus the accumulated nextXid for
 *	  snapshot construction.
 *
 *	  Key format (18 bytes, section 0x66):
 *	    byte 0:      0x66 (STRATA_SECTION_TSLSN)
 *	    bytes 1-8:   sortable timestamp (big-endian uint64, sign-bit XOR)
 *	    bytes 9-16:  commit_lsn (big-endian uint64, tie-breaker)
 *	    byte 17:     0
 *
 *	  Blob: next_xid (4 bytes, big-endian TransactionId)
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_tslsn.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_TSLSN_H
#define STRATA_TSLSN_H

#include "access/transam.h"
#include "access/xlogdefs.h"
#include "datatype/timestamp.h"
#include "storage/strata/strata_key.h"

/* ----------------------------------------------------------------
 *	Key constructors
 * ----------------------------------------------------------------
 */

/*
 * Build a TSLSN key for a specific commit.
 * Encodes commit_time in bytes 1-8, commit_lsn in bytes 9-16.
 */
extern StrataKey StrataTsLsnEntryKey(TimestampTz commit_time,
									 XLogRecPtr commit_lsn);

/*
 * Build a TSLSN target key for floor search.
 * Uses commit_lsn = UINT64_MAX so the floor search returns the entry
 * with the largest commit_lsn at or before target_time.
 */
extern StrataKey StrataTsLsnTargetKey(TimestampTz target_time);

/* ----------------------------------------------------------------
 *	Key field extractors
 * ----------------------------------------------------------------
 */

extern TimestampTz StrataTsLsnKeyGetTime(const StrataKey *key);
extern XLogRecPtr StrataTsLsnKeyGetLsn(const StrataKey *key);

/* ----------------------------------------------------------------
 *	Ingest interface (called during WAL catch-up)
 * ----------------------------------------------------------------
 */

/*
 * Write a commit entry to the layer store.
 *
 * Called from StrataIngestXactRecord() for each XACT_COMMIT.
 * Builds a TSLSN key and writes (key, lsn, next_xid blob) to the
 * open in-memory layer.
 */
extern void StrataTsLsnIngest(TimestampTz commit_time, XLogRecPtr commit_lsn,
							  TransactionId commit_xid,
							  int nsubxacts, TransactionId *subxacts);

/* ----------------------------------------------------------------
 *	Lookup interface (called during GUC assign hook)
 * ----------------------------------------------------------------
 */

/*
 * Resolve a timestamp to the LSN of the most recent commit
 * at or before that time.
 *
 * Performs a floor search across all layers via Snapshot.
 *
 * Returns true if found, with *lsn_out and *next_xid_out set.
 * Returns false if no commit exists at or before target_time.
 */
extern bool StrataTsLsnLookup(TimestampTz target_time,
							  XLogRecPtr *lsn_out,
							  TransactionId *next_xid_out);

/*
 * Number of ts-lsn entries ingested during this server instance.
 * Returns 0 after crash recovery if all WAL was already flushed
 * before the crash.  Use StrataTsLsnLookup() to check if entries
 * exist in the layer store.
 */
extern int StrataTsLsnIngestCount(void);

/* ----------------------------------------------------------------
 *	Startup
 * ----------------------------------------------------------------
 */

/*
 * Initialize the running max_xid from flushed layers.
 *
 * Called at startup after loading layers, before WAL catch-up.
 * Floor-searches for the latest TSLSN entry in on-disk layers
 * and reads its next_xid.
 */
extern void StrataTsLsnInitMaxXid(void);

/*
 * Return the current running max_xid.
 *
 * Reads the shared-memory value updated by the ingest worker as it
 * processes XACT_COMMIT records.  The ingest worker is the sole
 * writer; any backend that calls this should observe the worker's
 * accumulated value across process boundaries.
 */
extern TransactionId StrataTsLsnGetMaxXid(void);

#endif							/* STRATA_TSLSN_H */
