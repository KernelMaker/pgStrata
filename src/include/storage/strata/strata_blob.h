/*-------------------------------------------------------------------------
 *
 * strata_blob.h
 *	  Variable-length blob encoding for Strata layer files.
 *
 *	  Blobs are stored with a length-prefixed header:
 *	    - Length < 128:  1-byte header [0XXXXXXX]
 *	    - Length >= 128: 4-byte header [1CCCXXXX XXXXXXXX XXXXXXXX XXXXXXXX]
 *	      where CCC = compression bits, XXXX... = 28-bit length
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_blob.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_BLOB_H
#define STRATA_BLOB_H

#include "storage/strata/strata_types.h"

/*
 * Decoded blob header.
 */
typedef struct StrataBlobHeader
{
	uint32		header_len;		/* 1 or 4 bytes */
	uint32		data_len;		/* length of blob data */
	uint8		compression;	/* compression byte (0x80 = uncompressed, 0x90 = zstd) */
} StrataBlobHeader;

/*
 * Encode a blob length header into buf.
 *
 * Returns the number of header bytes written (1 or 4).
 * buf must have at least 4 bytes available.
 */
extern int	StrataBlobEncodeHeader(uint8 *buf, uint32 data_len,
								   uint8 compression);

/*
 * Decode a blob length header from buf.
 *
 * buf must have at least 4 bytes available for reading.
 * Fills in the StrataBlobHeader fields.
 * Returns 0 on success, -1 on error (invalid header).
 */
extern int	StrataBlobDecodeHeader(const uint8 *buf, StrataBlobHeader *header);

/*
 * Return the header size for a given data length (1 or 4 bytes).
 */
static inline int
StrataBlobHeaderSize(uint32 data_len)
{
	return (data_len < 128) ? 1 : 4;
}

#endif							/* STRATA_BLOB_H */
