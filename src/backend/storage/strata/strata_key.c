/*-------------------------------------------------------------------------
 *
 * strata_key.c
 *	  18-byte sortable key for the Strata versioned layer storage engine.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_key.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "port/pg_bswap.h"
#include "storage/strata/strata_key.h"

/* ----------------------------------------------------------------
 *	Internal helpers for big-endian encoding
 * ----------------------------------------------------------------
 */

/*
 * Encode a StrataKey from individual fields.
 * All multi-byte fields are stored in big-endian (network) byte order.
 */
static inline StrataKey
strata_key_make(uint8 field1, uint32 field2, uint32 field3,
				uint32 field4, uint8 field5, uint32 field6)
{
	StrataKey	key;
	uint32		tmp;

	key.data[0] = field1;

	tmp = pg_hton32(field2);
	memcpy(&key.data[1], &tmp, 4);

	tmp = pg_hton32(field3);
	memcpy(&key.data[5], &tmp, 4);

	tmp = pg_hton32(field4);
	memcpy(&key.data[9], &tmp, 4);

	key.data[13] = field5;

	tmp = pg_hton32(field6);
	memcpy(&key.data[14], &tmp, 4);

	return key;
}

static inline uint32
strata_key_get_u32(const uint8 *buf)
{
	uint32		tmp;

	memcpy(&tmp, buf, 4);
	return pg_ntoh32(tmp);
}

/* ----------------------------------------------------------------
 *	Key constants
 * ----------------------------------------------------------------
 */

const StrataKey StrataKeyMin = {{0}};

const StrataKey StrataKeyMax = {{
	0xFF,
	0xFF, 0xFF, 0xFF, 0xFF,
	0xFF, 0xFF, 0xFF, 0xFF,
	0xFF, 0xFF, 0xFF, 0xFF,
	0xFF,
	0xFF, 0xFF, 0xFF, 0xFF
}};

/* DbDir: (0x00, 0, 0, 0, 0, 0) */
const StrataKey StrataDbDirKey = {{0}};

/* ControlFile: (0x03, 0, 0, 0, 0, 0) */
const StrataKey StrataControlFileKey = {{
	0x03, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
}};

/* Checkpoint: (0x03, 0, 0, 0, 0, 1) */
const StrataKey StrataCheckpointKey = {{
	0x03, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x01
}};

/* AuxFiles: (0x03, 0, 0, 0, 0, 2) */
const StrataKey StrataAuxFilesKey = {{
	0x03, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x02
}};

/* TwoPhaseDir: (0x02, 0, 0, 0, 0, 0) */
const StrataKey StrataTwoPhaseDirKey = {{
	0x02, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
}};

/* ----------------------------------------------------------------
 *	Key constructors
 * ----------------------------------------------------------------
 */

StrataKey
StrataRelBlockKey(Oid spcNode, Oid dbNode, Oid relNode,
				  ForkNumber forkNum, BlockNumber blkNum)
{
	return strata_key_make(STRATA_SECTION_REL,
						   spcNode, dbNode, relNode,
						   (uint8) forkNum, blkNum);
}

StrataKey
StrataRelSizeKey(Oid spcNode, Oid dbNode, Oid relNode, ForkNumber forkNum)
{
	return strata_key_make(STRATA_SECTION_REL,
						   spcNode, dbNode, relNode,
						   (uint8) forkNum, STRATA_REL_SIZE_SENTINEL);
}

StrataKey
StrataRelMapKey(Oid spcNode, Oid dbNode)
{
	return strata_key_make(STRATA_SECTION_REL,
						   spcNode, dbNode, 0, 0, 0);
}

StrataKey
StrataRelDirKey(Oid spcNode, Oid dbNode)
{
	return strata_key_make(STRATA_SECTION_REL,
						   spcNode, dbNode, 0, 0, 1);
}

StrataKey
StrataRelFileLocatorBlockKey(RelFileLocator rlocator,
							 ForkNumber forkNum, BlockNumber blkNum)
{
	return StrataRelBlockKey(rlocator.spcOid, rlocator.dbOid,
							rlocator.relNumber, forkNum, blkNum);
}

StrataKey
StrataSlruBlockKey(int slruKind, uint32 segNo, BlockNumber blkNum)
{
	return strata_key_make(STRATA_SECTION_SLRU,
						   (uint32) slruKind, 1, segNo, 0, blkNum);
}

/*
 * [Zhao] Unused -- scaffolding for Phase 5 (GC). SLRU segment size
 * tracking is deferred; per-page keys work for any number of segments.
 */
StrataKey
StrataSlruSegSizeKey(int slruKind, uint32 segNo)
{
	return strata_key_make(STRATA_SECTION_SLRU,
						   (uint32) slruKind, 1, segNo, 0,
						   STRATA_REL_SIZE_SENTINEL);
}

/*
 * [Zhao] Unused -- scaffolding for Phase 5 (GC). SLRU directory
 * tracking (which segments exist) is deferred.
 */
StrataKey
StrataSlruDirKey(int slruKind)
{
	return strata_key_make(STRATA_SECTION_SLRU,
						   (uint32) slruKind, 0, 0, 0, 0);
}

StrataKey
StrataTwoPhaseFileKey(TransactionId xid)
{
	uint64		xid64 = (uint64) xid;

	return strata_key_make(STRATA_SECTION_TWOPHASE,
						   0, 0,
						   (uint32) ((xid64 >> 40) & 0x00FFFFFF),
						   (uint8) ((xid64 >> 32) & 0xFF),
						   (uint32) (xid64 & 0xFFFFFFFF));
}

StrataKey
StrataReplOriginKey(uint32 originId)
{
	return strata_key_make(STRATA_SECTION_REPLORIGIN,
						   0, 0, 0, 0, originId);
}

/* ----------------------------------------------------------------
 *	Key field extractors
 * ----------------------------------------------------------------
 */

Oid
StrataKeyGetSpcNode(const StrataKey *key)
{
	return strata_key_get_u32(&key->data[1]);
}

Oid
StrataKeyGetDbNode(const StrataKey *key)
{
	return strata_key_get_u32(&key->data[5]);
}

Oid
StrataKeyGetRelNode(const StrataKey *key)
{
	return strata_key_get_u32(&key->data[9]);
}

ForkNumber
StrataKeyGetForkNum(const StrataKey *key)
{
	return (ForkNumber) key->data[13];
}

BlockNumber
StrataKeyGetBlockNum(const StrataKey *key)
{
	return strata_key_get_u32(&key->data[14]);
}

/* ----------------------------------------------------------------
 *	Key classification
 * ----------------------------------------------------------------
 */

bool
StrataKeyIsRelBlockKey(const StrataKey *key)
{
	return key->data[0] == STRATA_SECTION_REL &&
		   strata_key_get_u32(&key->data[9]) != 0 &&		/* relNode != 0 */
		   strata_key_get_u32(&key->data[14]) != STRATA_REL_SIZE_SENTINEL;
}

bool
StrataKeyIsRelSizeKey(const StrataKey *key)
{
	return key->data[0] == STRATA_SECTION_REL &&
		   strata_key_get_u32(&key->data[14]) == STRATA_REL_SIZE_SENTINEL;
}

bool
StrataKeyIsSlruBlockKey(const StrataKey *key)
{
	return key->data[0] == STRATA_SECTION_SLRU &&
		   strata_key_get_u32(&key->data[5]) == 1 &&		/* field3 == 1 */
		   strata_key_get_u32(&key->data[14]) != STRATA_REL_SIZE_SENTINEL;
}

bool
StrataKeyIsSlruSegSizeKey(const StrataKey *key)
{
	return key->data[0] == STRATA_SECTION_SLRU &&
		   strata_key_get_u32(&key->data[5]) == 1 &&		/* field3 == 1 */
		   strata_key_get_u32(&key->data[14]) == STRATA_REL_SIZE_SENTINEL;
}

bool
StrataKeyIsMetadataKey(const StrataKey *key)
{
	return key->data[0] >= 0x60 && key->data[0] < 0x7F;
}

bool
StrataKeyIsTsLsnKey(const StrataKey *key)
{
	return key->data[0] == STRATA_SECTION_TSLSN;
}

/* ----------------------------------------------------------------
 *	Key arithmetic
 * ----------------------------------------------------------------
 */

StrataKey
StrataKeyNext(const StrataKey *key)
{
	StrataKey	result = *key;
	int			i;

	/* Increment the last byte, propagating carry */
	for (i = STRATA_KEY_SIZE - 1; i >= 0; i--)
	{
		result.data[i]++;
		if (result.data[i] != 0)
			break;				/* no carry */
		/* carry: continue to next byte */
	}

	return result;
}

/* ----------------------------------------------------------------
 *	Key range helpers
 * ----------------------------------------------------------------
 */

StrataKeyRange
StrataRelKeyRange(Oid spcNode, Oid dbNode, Oid relNode, ForkNumber forkNum)
{
	StrataKeyRange range;

	Assert(forkNum < 0xFF);

	range.start = strata_key_make(STRATA_SECTION_REL,
								  spcNode, dbNode, relNode,
								  (uint8) forkNum, 0);
	range.end = strata_key_make(STRATA_SECTION_REL,
								spcNode, dbNode, relNode,
								(uint8) (forkNum + 1), 0);
	return range;
}

StrataKeyRange
StrataDbKeyRange(Oid spcNode, Oid dbNode)
{
	StrataKeyRange range;

	Assert(dbNode < PG_UINT32_MAX);

	range.start = strata_key_make(STRATA_SECTION_REL,
								  spcNode, dbNode, 0, 0, 0);
	range.end = strata_key_make(STRATA_SECTION_REL,
								spcNode, dbNode + 1, 0, 0, 0);
	return range;
}

StrataKeyRange
StrataSlruSegKeyRange(int slruKind, uint32 segNo)
{
	StrataKeyRange range;

	range.start = strata_key_make(STRATA_SECTION_SLRU,
								  (uint32) slruKind, 1, segNo, 0, 0);
	range.end = strata_key_make(STRATA_SECTION_SLRU,
								(uint32) slruKind, 1, segNo, 1, 0);
	return range;
}

/* ----------------------------------------------------------------
 *	Key serialization for display / filenames
 * ----------------------------------------------------------------
 */

/*
 * Format a key as a 36-character hex string.
 * Example: "00000006830000400100000001000000"
 * (2 + 8 + 8 + 8 + 2 + 8 = 36 chars)
 *
 * buf must be at least 37 bytes (36 + null terminator).
 */
void
StrataKeyToHex(const StrataKey *key, char *buf, size_t buflen)
{
	Assert(buflen >= 37);

	snprintf(buf, buflen,
			 "%02X%08X%08X%08X%02X%08X",
			 key->data[0],
			 strata_key_get_u32(&key->data[1]),
			 strata_key_get_u32(&key->data[5]),
			 strata_key_get_u32(&key->data[9]),
			 key->data[13],
			 strata_key_get_u32(&key->data[14]));
}

/*
 * Parse a key from a 36-character hex string.
 * Returns true on success, false on parse error.
 */
bool
StrataKeyFromHex(const char *hex, StrataKey *key)
{
	uint32		field1, field2, field3, field4, field5, field6;

	if (strlen(hex) != 36)
		return false;

	if (sscanf(hex, "%2X%8X%8X%8X%2X%8X",
			   &field1, &field2, &field3, &field4, &field5, &field6) != 6)
		return false;

	*key = strata_key_make((uint8) field1, field2, field3,
						   field4, (uint8) field5, field6);
	return true;
}
