/*-------------------------------------------------------------------------
 *
 * strata_blob.c
 *	  Variable-length blob encoding for Strata layer files.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_blob.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "port/pg_bswap.h"
#include "storage/strata/strata_blob.h"

/*
 * Encode a blob length header.
 *
 * For data_len < 128: writes 1 byte [0XXXXXXX]
 * For data_len >= 128: writes 4 bytes [1CCCXXXX XXXXXXXX XXXXXXXX XXXXXXXX]
 *   where CCC = compression bits from the compression parameter,
 *   and the lower 28 bits hold the data length.
 *
 * Returns the number of header bytes written (1 or 4).
 */
int
StrataBlobEncodeHeader(uint8 *buf, uint32 data_len, uint8 compression)
{
	if (data_len < 128)
	{
		buf[0] = (uint8) data_len;
		return 1;
	}
	else
	{
		uint32		encoded;

		if (data_len > STRATA_MAX_BLOB_LEN)
			ereport(ERROR,
					(errmsg("blob data length %u exceeds maximum %u",
							data_len, STRATA_MAX_BLOB_LEN)));

		/*
		 * 4-byte header: high byte has compression bits in upper nibble and
		 * top 4 bits of length in lower nibble. Remaining 3 bytes hold the
		 * lower 24 bits of length. All big-endian.
		 */
		encoded = (uint32) compression << 24 |
				  (data_len & 0x0FFFFFFF);
		encoded = pg_hton32(encoded);
		memcpy(buf, &encoded, 4);
		return 4;
	}
}

/*
 * Decode a blob length header.
 *
 * Returns 0 on success, -1 on error.
 */
int
StrataBlobDecodeHeader(const uint8 *buf, StrataBlobHeader *header)
{
	if (buf[0] < 0x80)
	{
		/* 1-byte header: length < 128 */
		header->header_len = 1;
		header->data_len = buf[0];
		header->compression = STRATA_BLOB_UNCOMPRESSED;
		return 0;
	}
	else
	{
		/* 4-byte header */
		uint32		encoded;

		memcpy(&encoded, buf, 4);
		encoded = pg_ntoh32(encoded);

		header->header_len = 4;
		header->compression = (uint8) ((encoded >> 24) & 0xF0);
		header->data_len = encoded & 0x0FFFFFFF;

		if (header->data_len > STRATA_MAX_BLOB_LEN)
			return -1;

		return 0;
	}
}
