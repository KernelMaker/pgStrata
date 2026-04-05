/*-------------------------------------------------------------------------
 *
 * strata_types.h
 *	  Common type definitions for the Strata versioned layer storage engine.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_types.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_TYPES_H
#define STRATA_TYPES_H

#include "postgres.h"
#include "access/xlogdefs.h"

/* Timeline identifier: unique per branch */
typedef uint64 StrataTimelineId;

/* Invalid/unset timeline */
#define InvalidStrataTimelineId		((StrataTimelineId) 0)

/*
 * Root timeline (the original database, before any branches).
 *
 * [Zhao] V1 only supports timeline 1.  All layer files, WAL ingest, and
 * reconstruction hardcode RootStrataTimelineId.  The ingest worker rejects
 * timeline != 1 at startup (FATAL).  Multi-timeline support (standby
 * promotion, PITR branching) is deferred to Phase 6.
 */
#define RootStrataTimelineId		((StrataTimelineId) 1)

/*
 * Layer file format constants
 *
 * Magic number: "ZSSD"
 */
#define STRATA_DELTA_MAGIC			0x5A535344	/* "ZSSD" */
#define STRATA_FORMAT_VERSION		1

/*
 * Layer file block size: matches PostgreSQL's BLCKSZ (8192)
 */
#define STRATA_BLKSZ				BLCKSZ

/*
 * B-tree value size in bytes (40-bit big-endian values)
 */
#define STRATA_FILE_INDEX_VALUE_SZ		5

/*
 * Maximum blob length supported by the 4-byte length header.
 * 28 bits of length = 256MB. Plenty for any single value.
 */
#define STRATA_MAX_BLOB_LEN			((1 << 28) - 1)

/*
 * Blob header compression bits (in the 4-byte header)
 */
#define STRATA_BLOB_UNCOMPRESSED	0x80
#define STRATA_BLOB_ZSTD			0x90	/* reserved for future use */

#endif							/* STRATA_TYPES_H */
