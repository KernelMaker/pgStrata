/*-------------------------------------------------------------------------
 *
 * strata_key.h
 *	  18-byte sortable key for the Strata versioned layer storage engine.
 *
 *	  All PostgreSQL state is mapped to a unified key space. The key is
 *	  stored in big-endian byte order and is sortable via memcmp().
 *
 *	  Layout:
 *	    Byte  0:      field1 (uint8)  - section prefix
 *	    Bytes 1-4:    field2 (uint32) - tablespace OID / SLRU kind
 *	    Bytes 5-8:    field3 (uint32) - database OID
 *	    Bytes 9-12:   field4 (uint32) - relation OID / segment number
 *	    Byte  13:     field5 (uint8)  - fork number
 *	    Bytes 14-17:  field6 (uint32) - block number
 *
 *	  Key sections:
 *	    0x00: Relation data and metadata
 *	    0x01: SLRU (CLOG, MultiXact)
 *	    0x02: Two-phase commit
 *	    0x03: Control file, checkpoint, aux files
 *	    0x60+: Metadata keys (sparse)
 *
 *	  Design reference: Neon pageserver's Key. Big thanks:)
 *	  https://github.com/neondatabase/neon
 *	  Differences:
 *
 *	  1. Added STRATA_SECTION_TSLSN (0x66) for the timestamp-to-LSN index.
 *	     Neon handles ts-lsn mapping outside the layer store; I keep it inside
 *	     so it gets compacted and flushed with everything else.
 *
 *	  2. Added key constructors for PostgreSQL internals in layers:
 *	     StrataRelMapKey, StrataRelDirKey, StrataTwoPhaseFileKey, StrataReplOriginKey.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_key.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_KEY_H
#define STRATA_KEY_H

#include "storage/strata/strata_types.h"
#include "storage/block.h"
#include "storage/relfilelocator.h"
#include "common/relpath.h"

/*
 * The key size in bytes.
 */
#define STRATA_KEY_SIZE		18

/*
 * Delta layer B-tree key: Key (18 bytes) + LSN (8 bytes)
 */
#define STRATA_DELTA_KEY_SIZE	(STRATA_KEY_SIZE + sizeof(XLogRecPtr))

/*
 * StrataKey: the 18-byte sortable key.
 *
 * Stored in big-endian byte order. Comparison via memcmp gives the
 * correct sort order across all key sections.
 */
typedef struct StrataKey
{
	uint8		data[STRATA_KEY_SIZE];
} StrataKey;

/*
 * Key range: half-open interval [start, end)
 */
typedef struct StrataKeyRange
{
	StrataKey	start;			/* inclusive */
	StrataKey	end;			/* exclusive */
} StrataKeyRange;

/* Minimum and maximum possible keys */
extern const StrataKey StrataKeyMin;
extern const StrataKey StrataKeyMax;

/* ----------------------------------------------------------------
 *	Key comparison
 * ----------------------------------------------------------------
 */

static inline int
StrataKeyCmp(const StrataKey *a, const StrataKey *b)
{
	return memcmp(a->data, b->data, STRATA_KEY_SIZE);
}

static inline bool
StrataKeyEq(const StrataKey *a, const StrataKey *b)
{
	return memcmp(a->data, b->data, STRATA_KEY_SIZE) == 0;
}

static inline bool
StrataKeyLt(const StrataKey *a, const StrataKey *b)
{
	return memcmp(a->data, b->data, STRATA_KEY_SIZE) < 0;
}

/*
 * Increment a key by 1 (big-endian byte arithmetic).
 * Used to convert an inclusive key_end to exclusive.
 */
static inline void
StrataKeyIncrement(StrataKey *key)
{
	int		i;

	Assert(!StrataKeyEq(key, &StrataKeyMax));

	for (i = STRATA_KEY_SIZE - 1; i >= 0; i--)
	{
		if (key->data[i] < 0xFF)
		{
			key->data[i]++;
			return;
		}
		key->data[i] = 0;
	}
}

static inline bool
StrataKeyLe(const StrataKey *a, const StrataKey *b)
{
	return memcmp(a->data, b->data, STRATA_KEY_SIZE) <= 0;
}

/* Check if key is within range [start, end) */
static inline bool
StrataKeyInRange(const StrataKey *key, const StrataKeyRange *range)
{
	return StrataKeyCmp(key, &range->start) >= 0 &&
		   StrataKeyCmp(key, &range->end) < 0;
}

/* ----------------------------------------------------------------
 *	Key constants
 * ----------------------------------------------------------------
 */

/* Section prefixes */
#define STRATA_SECTION_REL			0x00
#define STRATA_SECTION_SLRU			0x01
#define STRATA_SECTION_TWOPHASE		0x02
#define STRATA_SECTION_CONTROL		0x03
#define STRATA_SECTION_RELSIZE		0x61	/* metadata: relation sizes */
#define STRATA_SECTION_AUX			0x62	/* metadata: aux files */
#define STRATA_SECTION_REPLORIGIN	0x63	/* metadata: repl origins */
#define STRATA_SECTION_DBDIR		0x64	/* metadata: db directory */
#define STRATA_SECTION_RELDIR		0x65	/* metadata: rel directory (sparse) */
#define STRATA_SECTION_TSLSN		0x66	/* metadata: timestamp-to-LSN index */

/* SLRU kinds (stored in field2) */
#define STRATA_SLRU_CLOG			0x00
#define STRATA_SLRU_MULTIXACT_MEMBERS	0x01
#define STRATA_SLRU_MULTIXACT_OFFSETS	0x02

/* Sentinel for relation size keys (field6) */
#define STRATA_REL_SIZE_SENTINEL	0xFFFFFFFF

/*
 * Relation size encoding: 4 bytes big-endian nblocks.
 * Used in StrataRelSizeKey blob data.
 */
#define STRATA_NBLOCKS_LEN	4

static inline void
StrataEncodeNblocks(BlockNumber nblocks, char *buf)
{
	buf[0] = (char) ((nblocks >> 24) & 0xFF);
	buf[1] = (char) ((nblocks >> 16) & 0xFF);
	buf[2] = (char) ((nblocks >> 8) & 0xFF);
	buf[3] = (char) (nblocks & 0xFF);
}

static inline BlockNumber
StrataDecodeNblocks(const char *buf)
{
	return ((BlockNumber) ((unsigned char) buf[0]) << 24) |
		   ((BlockNumber) ((unsigned char) buf[1]) << 16) |
		   ((BlockNumber) ((unsigned char) buf[2]) << 8) |
		   ((BlockNumber) ((unsigned char) buf[3]));
}

/* Well-known keys */
extern const StrataKey StrataDbDirKey;
extern const StrataKey StrataControlFileKey;
extern const StrataKey StrataCheckpointKey;
extern const StrataKey StrataAuxFilesKey;
extern const StrataKey StrataTwoPhaseDirKey;

/* ----------------------------------------------------------------
 *	Key constructors: build a key from PostgreSQL identifiers
 * ----------------------------------------------------------------
 */

/* Relation page key: (0x00, spc, db, rel, fork, blknum) */
extern StrataKey StrataRelBlockKey(Oid spcNode, Oid dbNode, Oid relNode,
								   ForkNumber forkNum, BlockNumber blkNum);

/* Relation size key: (0x00, spc, db, rel, fork, 0xFFFFFFFF) */
extern StrataKey StrataRelSizeKey(Oid spcNode, Oid dbNode, Oid relNode,
								  ForkNumber forkNum);

/* Relation map key: (0x00, spc, db, 0, 0, 0) */
extern StrataKey StrataRelMapKey(Oid spcNode, Oid dbNode);

/* Relation directory key: (0x00, spc, db, 0, 0, 1) */
extern StrataKey StrataRelDirKey(Oid spcNode, Oid dbNode);

/* Build a key from RelFileLocator + fork + block */
extern StrataKey StrataRelFileLocatorBlockKey(RelFileLocator rlocator,
											   ForkNumber forkNum,
											   BlockNumber blkNum);

/* SLRU block key: (0x01, kind, 1, segno, 0, blknum) */
extern StrataKey StrataSlruBlockKey(int slruKind, uint32 segNo,
									BlockNumber blkNum);

/* SLRU segment size key: (0x01, kind, 1, segno, 0, 0xFFFFFFFF) */
extern StrataKey StrataSlruSegSizeKey(int slruKind, uint32 segNo);

/* SLRU directory key: (0x01, kind, 0, 0, 0, 0) */
extern StrataKey StrataSlruDirKey(int slruKind);

/* Two-phase file key: (0x02, 0, 0, xid_hi, xid_byte, xid_lo) */
extern StrataKey StrataTwoPhaseFileKey(TransactionId xid);

/* Replication origin key: (0x63, 0, 0, 0, 0, origin_id) */
extern StrataKey StrataReplOriginKey(uint32 originId);

/* ----------------------------------------------------------------
 *	Key field extractors
 * ----------------------------------------------------------------
 */

static inline uint8
StrataKeyGetSection(const StrataKey *key)
{
	return key->data[0];
}

extern Oid StrataKeyGetSpcNode(const StrataKey *key);
extern Oid StrataKeyGetDbNode(const StrataKey *key);
extern Oid StrataKeyGetRelNode(const StrataKey *key);
extern ForkNumber StrataKeyGetForkNum(const StrataKey *key);
extern BlockNumber StrataKeyGetBlockNum(const StrataKey *key);

/* ----------------------------------------------------------------
 *	Key classification helpers
 * ----------------------------------------------------------------
 */

extern bool StrataKeyIsRelBlockKey(const StrataKey *key);
extern bool StrataKeyIsRelSizeKey(const StrataKey *key);
extern bool StrataKeyIsSlruBlockKey(const StrataKey *key);
extern bool StrataKeyIsSlruSegSizeKey(const StrataKey *key);
extern bool StrataKeyIsMetadataKey(const StrataKey *key);
extern bool StrataKeyIsTsLsnKey(const StrataKey *key);

/* ----------------------------------------------------------------
 *	Key arithmetic and range helpers
 * ----------------------------------------------------------------
 */

/* Increment a key by 1 (with overflow across fields) */
extern StrataKey StrataKeyNext(const StrataKey *key);

/* Get the key range covering all blocks of a relation fork */
extern StrataKeyRange StrataRelKeyRange(Oid spcNode, Oid dbNode,
										 Oid relNode, ForkNumber forkNum);

/* Get the key range covering an entire database */
extern StrataKeyRange StrataDbKeyRange(Oid spcNode, Oid dbNode);

/* Get the key range for a SLRU segment */
extern StrataKeyRange StrataSlruSegKeyRange(int slruKind, uint32 segNo);

/* ----------------------------------------------------------------
 *	Key serialization for display / filenames
 * ----------------------------------------------------------------
 */

/* Format key as 36-char hex string (e.g., "00000006830000400100000001000000") */
extern void StrataKeyToHex(const StrataKey *key, char *buf, size_t buflen);

/* Parse key from 36-char hex string */
extern bool StrataKeyFromHex(const char *hex, StrataKey *key);

#endif							/* STRATA_KEY_H */
