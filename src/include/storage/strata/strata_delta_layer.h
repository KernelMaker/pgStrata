/*-------------------------------------------------------------------------
 *
 * strata_delta_layer.h
 *	  Delta layer file writer and reader for the Strata storage engine.
 *
 *	  A delta layer stores WAL records and page images for a key range
 *	  over an LSN range. Created by flushing a frozen in-memory layer.
 *
 *	  File format:
 *	    Block 0:       Summary header
 *	    Blocks 1..N:   Values (length-prefixed blobs)
 *	    Blocks N+1..M: B-tree index mapping (Key+LSN) -> ValueRef
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_delta_layer.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_DELTA_LAYER_H
#define STRATA_DELTA_LAYER_H

#include "storage/strata/strata_types.h"
#include "storage/strata/strata_key.h"
#include "storage/strata/strata_file_index.h"

/*
 * Delta layer summary: stored in block 0.
 */
typedef struct StrataDeltaLayerSummary
{
	uint32		magic;				/* STRATA_DELTA_MAGIC ("ZSSD") */
	uint16		format_version;		/* STRATA_FORMAT_VERSION */
	uint16		pad;				/* alignment padding */
	uint32		header_size;		/* sizeof(StrataDeltaLayerSummary) */
	uint64		timeline_id;
	StrataKey	key_start;			/* 18 bytes */
	StrataKey	key_end;			/* 18 bytes */
	XLogRecPtr	lsn_start;			/* entries satisfy lsn_start < lsn */
	XLogRecPtr	lsn_end;			/* and lsn <= lsn_end (the freeze LSN) */
	uint32		index_start_blk;
	uint32		index_root_blk;
	uint32		num_entries;
	uint32		num_keys;
	uint32		layer_kind;			/* STRATA_LAYER_FILE_DELTA / _IMAGE */
	uint32		pad2;				/* alignment padding */
	uint64		reserved[7];		/* 56 bytes reserved */
	uint32		checksum;			/* CRC32 of the file */
} StrataDeltaLayerSummary;

/*
 * Summary layer_kind values.  Zero means delta so that files written
 * before the field existed (reserved bytes were zeroed) read correctly.
 */
#define STRATA_LAYER_FILE_DELTA		0
#define STRATA_LAYER_FILE_IMAGE		1

/*
 * ValueRef encoding:
 *   Bit 0:      will_init flag
 *   Bit 1:      is_image flag (true = full page image, not WAL record)
 *   Bits 2-63:  offset in values section
 */
static inline uint64
StrataValueRefEncode(uint64 offset, bool will_init, bool is_image)
{
	Assert(offset <= (STRATA_FILE_INDEX_MAX_VALUE >> 2));
	return (offset << 2) |
		   (is_image ? 2 : 0) |
		   (will_init ? 1 : 0);
}

static inline uint64
StrataValueRefGetOffset(uint64 valueref)
{
	return valueref >> 2;
}

static inline bool
StrataValueRefGetWillInit(uint64 valueref)
{
	return (valueref & 1) != 0;
}

static inline bool
StrataValueRefGetIsImage(uint64 valueref)
{
	return (valueref & 2) != 0;
}

/* ----------------------------------------------------------------
 *	Writer
 * ----------------------------------------------------------------
 */

typedef struct StrataDeltaLayerWriter StrataDeltaLayerWriter;

/*
 * Create a delta layer writer. Opens a temporary file for writing.
 * The file is renamed to the final name on finish.
 */
extern StrataDeltaLayerWriter *StrataDeltaLayerWriterCreate(
	const char *filepath,
	StrataTimelineId timeline_id,
	const StrataKey *key_start,
	const StrataKey *key_end,
	XLogRecPtr lsn_start,
	XLogRecPtr lsn_end);

/*
 * Write a blob (WAL record or page image) and return its ValueRef.
 *
 * Entries MUST be added in (key, lsn) ascending order.
 * The blob data is written to the values section.
 * The (key+lsn, valueref) is added to the B-tree index.
 */
extern int	StrataDeltaLayerWriterPut(StrataDeltaLayerWriter *writer,
									  const StrataKey *key,
									  XLogRecPtr lsn,
									  const char *data, uint32 data_len,
									  bool will_init, bool is_image);

/*
 * Finish writing the delta layer. Writes the B-tree index and summary.
 * Syncs and closes the file.
 *
 * Returns 0 on success, -1 on error.
 * The writer is freed after this call.
 */
/*
 * Update the key/LSN ranges in the writer before Finish.
 * Used by compaction, which doesn't know the exact ranges at creation time.
 */
extern void StrataDeltaLayerWriterSetRanges(StrataDeltaLayerWriter *writer,
											const StrataKey *key_start,
											const StrataKey *key_end,
											XLogRecPtr lsn_start,
											XLogRecPtr lsn_end);

/*
 * Mark the file being written as an image layer (one BLCKSZ page image
 * per key at a single LSN).  Recorded in the summary's layer_kind field.
 */
extern void StrataDeltaLayerWriterSetImageKind(StrataDeltaLayerWriter *writer);

extern int	StrataDeltaLayerWriterFinish(StrataDeltaLayerWriter *writer);
extern void StrataDeltaLayerWriterAbort(StrataDeltaLayerWriter *writer);

/* ----------------------------------------------------------------
 *	Reader
 * ----------------------------------------------------------------
 */

typedef struct StrataDeltaLayerReader
{
	char		filepath[MAXPGPATH];
	StrataDeltaLayerSummary summary;
	int			fd;				/* cached file descriptor, -1 if not open */
} StrataDeltaLayerReader;

/*
 * Open a delta layer file for reading. Reads and validates the summary.
 * Also opens and caches a file descriptor for subsequent reads.
 */
extern int	StrataDeltaLayerReaderOpen(StrataDeltaLayerReader *reader,
									   const char *filepath);

/*
 * Close the cached file descriptor. Call when done reading.
 */
extern void StrataDeltaLayerReaderClose(StrataDeltaLayerReader *reader);

/*
 * Exact-match search for the entry at (key, lsn).
 *
 * The B-tree lookup matches the full 26-byte delta key, so the entry
 * must exist at exactly this LSN.  Callers that need "latest entry at
 * or below an LSN" use StrataDeltaLayerCollect instead.
 *
 * Returns true if found. If found, *valueref contains the ValueRef
 * (use StrataValueRefGetOffset/GetWillInit to decode).
 */
extern bool StrataDeltaLayerSearch(const StrataDeltaLayerReader *reader,
								   const StrataKey *key,
								   XLogRecPtr lsn,
								   uint64 *valueref);

/*
 * Read a blob from the values section at the given offset.
 * Caller must provide a buffer of sufficient size.
 *
 * Returns the number of bytes read, or -1 on error.
 */
extern int	StrataDeltaLayerReadBlob(const StrataDeltaLayerReader *reader,
									 uint64 offset,
									 char *buffer, uint32 buflen);

/*
 * Collected entry from a delta layer scan.
 */
typedef struct StrataDeltaCollectEntry
{
	XLogRecPtr	lsn;
	uint64		valueref;
} StrataDeltaCollectEntry;

/*
 * Result of collecting entries from a delta layer for a given key.
 */
typedef struct StrataDeltaCollectResult
{
	StrataDeltaCollectEntry *entries;
	int			num_entries;
	int			max_entries;
} StrataDeltaCollectResult;

/*
 * Collect all entries for a given key from a delta layer where
 * entry_lsn <= requested_lsn. Entries are returned in LSN ascending order.
 *
 * The caller must initialize result (e.g., zeroed) before calling.
 * On return, result->entries is palloc'd and must be pfree'd by the caller.
 */
extern void StrataDeltaLayerCollect(const StrataDeltaLayerReader *reader,
									const StrataKey *key,
									XLogRecPtr lsn,
									StrataDeltaCollectResult *result);

/*
 * Floor search: find the entry with the largest StrataKey <= target_key
 * in this delta layer.
 *
 * Searches the B-tree using 26-byte delta keys (StrataKey + LSN).
 * The search key is (target_key || 0xFFFFFFFFFFFFFFFF) so that
 * the largest entry at or below the target key is found.
 *
 * result_key: output, the 18-byte StrataKey of the floor entry.
 * result_valueref: output, the ValueRef of the floor entry.
 *
 * Returns true if a floor entry was found, false otherwise.
 */
extern bool StrataDeltaLayerFloor(const StrataDeltaLayerReader *reader,
								  const StrataKey *target_key,
								  StrataKey *result_key,
								  uint64 *result_valueref);

/*
 * Full entry from a delta layer scan; includes the key.
 * Used by StrataDeltaLayerCollectAll() for compaction merge.
 */
typedef struct StrataDeltaFullEntry
{
	StrataKey	key;
	XLogRecPtr	lsn;
	uint64		valueref;
} StrataDeltaFullEntry;

typedef struct StrataDeltaFullResult
{
	StrataDeltaFullEntry *entries;
	int			num_entries;
	int			max_entries;
} StrataDeltaFullResult;

/*
 * Collect ALL entries from a delta layer in (key, LSN) ascending order.
 *
 * Returns a palloc'd array of StrataDeltaFullEntry (key + LSN + valueref).
 * The caller must pfree result->entries when done.
 * This is the building block for compaction's merge cursor.
 */
extern void StrataDeltaLayerCollectAll(const StrataDeltaLayerReader *reader,
									   StrataDeltaFullResult *result);

#endif							/* STRATA_DELTA_LAYER_H */
