/*-------------------------------------------------------------------------
 *
 * strata_delta_layer.c
 *	  Delta layer file writer and reader for the Strata storage engine.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_delta_layer.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <fcntl.h>
#include <unistd.h>

#include "port/pg_bswap.h"
#include "storage/fd.h"
#include "storage/strata/strata_blob.h"
#include "storage/strata/strata_delta_layer.h"
#include "storage/strata/strata_storage.h"

/* ----------------------------------------------------------------
 *	Writer internals
 * ----------------------------------------------------------------
 */

struct StrataDeltaLayerWriter
{
	char		filepath[MAXPGPATH];
	int			fd;

	/* Summary fields */
	StrataTimelineId timeline_id;
	StrataKey	key_start;
	StrataKey	key_end;
	XLogRecPtr	lsn_start;
	XLogRecPtr	lsn_end;

	/* Values section: current write offset (starts at BLCKSZ for block 0) */
	uint64		values_offset;

	/* B-tree builder */
	StrataFileIndexBuilder *btree;

	/* B-tree block counter (per-writer) */
	uint32		btree_blocks_written;

	/* Statistics */
	uint32		num_entries;
	uint32		num_keys;
	StrataKey	last_key;
	bool		has_last_key;

	/* Summary layer_kind (STRATA_LAYER_FILE_DELTA unless SetImageKind) */
	uint32		layer_kind;
};

/*
 * Callback for the B-tree builder to write index blocks.
 * We append index blocks sequentially after the values section.
 */
static uint32
delta_writer_btree_write(const char *block_data, void *arg)
{
	StrataDeltaLayerWriter *writer = (StrataDeltaLayerWriter *) arg;
	off_t		offset;
	int			nbytes;
	uint32		blknum;

	/*
	 * Write B-tree block at the end of file.
	 *
	 * This callback is only invoked from StrataFileIndexBuilderFinish,
	 * after the values section has been completed and padded.  So
	 * lseek(SEEK_END) correctly points to the index section.
	 */
	offset = lseek(writer->fd, 0, SEEK_END);
	nbytes = pg_pwrite(writer->fd, block_data, BLCKSZ, offset);
	if (nbytes != BLCKSZ)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not write B-tree block to \"%s\": %m",
						writer->filepath)));

	/* Return block number relative to index start */
	blknum = writer->btree_blocks_written++;
	return blknum;
}

StrataDeltaLayerWriter *
StrataDeltaLayerWriterCreate(const char *filepath,
							 StrataTimelineId timeline_id,
							 const StrataKey *key_start,
							 const StrataKey *key_end,
							 XLogRecPtr lsn_start,
							 XLogRecPtr lsn_end)
{
	StrataDeltaLayerWriter *writer = palloc0(sizeof(StrataDeltaLayerWriter));
	char		zero_block[BLCKSZ];

	strlcpy(writer->filepath, filepath, MAXPGPATH);
	writer->timeline_id = timeline_id;
	writer->key_start = *key_start;
	writer->key_end = *key_end;
	writer->lsn_start = lsn_start;
	writer->lsn_end = lsn_end;

	/* Open file for writing */
	writer->fd = BasicOpenFile(filepath,
							   O_RDWR | O_CREAT | O_TRUNC | PG_BINARY);
	if (writer->fd < 0)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not create delta layer file \"%s\": %m",
						filepath)));

	/* Write block 0 as zeros (placeholder for summary, written at finish) */
	memset(zero_block, 0, BLCKSZ);
	if (pg_pwrite(writer->fd, zero_block, BLCKSZ, 0) != BLCKSZ)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not write summary block to \"%s\": %m",
						filepath)));

	/* Values start at block 1 */
	writer->values_offset = BLCKSZ;

	/* Create B-tree builder for delta keys (key_size = 26 = 18 + 8) */
	writer->btree = StrataFileIndexBuilderCreate(STRATA_DELTA_KEY_SIZE,
												 delta_writer_btree_write,
												 writer);

	writer->num_entries = 0;
	writer->num_keys = 0;
	writer->has_last_key = false;

	return writer;
}

int
StrataDeltaLayerWriterPut(StrataDeltaLayerWriter *writer,
						  const StrataKey *key,
						  XLogRecPtr lsn,
						  const char *data, uint32 data_len,
						  bool will_init, bool is_image)
{
	uint8		header_buf[4];
	int			header_len;
	uint64		blob_offset;
	uint64		valueref;
	uint8		delta_key[STRATA_DELTA_KEY_SIZE];
	uint64		lsn_be;

	/* Write blob: header + data */
	header_len = StrataBlobEncodeHeader(header_buf, data_len,
										STRATA_BLOB_UNCOMPRESSED);

	blob_offset = writer->values_offset;

	/* Write header */
	if (pg_pwrite(writer->fd, header_buf, header_len,
				  (off_t) writer->values_offset) != header_len)
		return -1;
	writer->values_offset += header_len;

	/* Write data */
	if (data_len > 0)
	{
		if (pg_pwrite(writer->fd, data, data_len,
					  (off_t) writer->values_offset) != (int) data_len)
			return -1;
		writer->values_offset += data_len;
	}

	/* Build the delta key: StrataKey (18 bytes) + LSN (8 bytes big-endian) */
	memcpy(delta_key, key->data, STRATA_KEY_SIZE);
	lsn_be = pg_hton64(lsn);
	memcpy(&delta_key[STRATA_KEY_SIZE], &lsn_be, sizeof(uint64));

	/* Create ValueRef: offset + will_init + is_image flags */
	valueref = StrataValueRefEncode(blob_offset, will_init, is_image);

	/* Append to B-tree */
	if (StrataFileIndexBuilderAppend(writer->btree, delta_key, valueref) != 0)
		return -1;

	/* Track stats */
	writer->num_entries++;
	if (!writer->has_last_key || !StrataKeyEq(key, &writer->last_key))
	{
		writer->num_keys++;
		writer->last_key = *key;
		writer->has_last_key = true;
	}

	return 0;
}

void
StrataDeltaLayerWriterSetRanges(StrataDeltaLayerWriter *writer,
								const StrataKey *key_start,
								const StrataKey *key_end,
								XLogRecPtr lsn_start,
								XLogRecPtr lsn_end)
{
	writer->key_start = *key_start;
	writer->key_end = *key_end;
	writer->lsn_start = lsn_start;
	writer->lsn_end = lsn_end;
}

void
StrataDeltaLayerWriterSetImageKind(StrataDeltaLayerWriter *writer)
{
	writer->layer_kind = STRATA_LAYER_FILE_IMAGE;
}

int
StrataDeltaLayerWriterFinish(StrataDeltaLayerWriter *writer)
{
	uint32		index_start_blk;
	uint32		index_root_blk;
	StrataDeltaLayerSummary summary;
	char		summary_block[BLCKSZ];
	off_t		pad_offset;
	int			pad_len;

	/* Pad values section to block boundary */
	pad_offset = writer->values_offset;
	pad_len = BLCKSZ - (pad_offset % BLCKSZ);
	if (pad_len < BLCKSZ)
	{
		char		zeros[BLCKSZ];

		memset(zeros, 0, pad_len);
		if (pg_pwrite(writer->fd, zeros, pad_len, (off_t) pad_offset) != pad_len)
			goto error;
	}

	index_start_blk = (uint32) ((writer->values_offset + BLCKSZ - 1) / BLCKSZ);

	/* Finish B-tree: writes index blocks via callback */
	index_root_blk = StrataFileIndexBuilderFinish(writer->btree);
	writer->btree = NULL;

	/* Write summary to block 0 */
	memset(&summary, 0, sizeof(summary));
	summary.magic = STRATA_DELTA_MAGIC;
	summary.format_version = STRATA_FORMAT_VERSION;
	summary.header_size = sizeof(StrataDeltaLayerSummary);
	summary.timeline_id = writer->timeline_id;
	summary.key_start = writer->key_start;
	summary.key_end = writer->key_end;
	summary.lsn_start = writer->lsn_start;
	summary.lsn_end = writer->lsn_end;
	summary.index_start_blk = index_start_blk;
	summary.index_root_blk = index_root_blk;
	summary.num_entries = writer->num_entries;
	summary.num_keys = writer->num_keys;
	summary.layer_kind = writer->layer_kind;

	memset(summary_block, 0, BLCKSZ);
	memcpy(summary_block, &summary, sizeof(summary));

	if (pg_pwrite(writer->fd, summary_block, BLCKSZ, 0) != BLCKSZ)
		goto error;

	/* Sync and close */
	if (pg_fsync(writer->fd) != 0)
		goto error;

	close(writer->fd);
	pfree(writer);
	return 0;

error:
	close(writer->fd);
	unlink(writer->filepath);
	pfree(writer);
	return -1;
}

/*
 * StrataDeltaLayerWriterAbort
 *		Abort a writer without finalizing the file.
 *		Closes the fd and frees memory.  The caller is responsible
 *		for unlinking the temp file.
 */
void
StrataDeltaLayerWriterAbort(StrataDeltaLayerWriter *writer)
{
	if (writer == NULL)
		return;
	if (writer->btree)
		StrataFileIndexBuilderAbort(writer->btree);
	close(writer->fd);
	pfree(writer);
}

/* ----------------------------------------------------------------
 *	Reader
 * ----------------------------------------------------------------
 */

int
StrataDeltaLayerReaderOpen(StrataDeltaLayerReader *reader,
						   const char *filepath)
{
	char		block[BLCKSZ];

	strlcpy(reader->filepath, filepath, MAXPGPATH);
	reader->fd = -1;

	/* Read summary from block 0 */
	if (StrataStorageReadBlock(filepath, 0, block) != 0)
		return -1;

	memcpy(&reader->summary, block, sizeof(StrataDeltaLayerSummary));

	/* Validate */
	if (reader->summary.magic != STRATA_DELTA_MAGIC)
	{
		elog(WARNING, "strata delta layer: bad magic 0x%08X in \"%s\"",
			 reader->summary.magic, filepath);
		return -1;
	}

	if (reader->summary.format_version != STRATA_FORMAT_VERSION)
	{
		elog(WARNING, "strata delta layer: unsupported version %u in \"%s\"",
			 reader->summary.format_version, filepath);
		return -1;
	}

	/* Cache file descriptor for subsequent reads */
	reader->fd = BasicOpenFile(filepath, O_RDONLY | PG_BINARY);
	if (reader->fd < 0)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("could not open delta layer file \"%s\": %m",
						filepath)));
		return -1;
	}

	return 0;
}

void
StrataDeltaLayerReaderClose(StrataDeltaLayerReader *reader)
{
	if (reader->fd >= 0)
	{
		close(reader->fd);
		reader->fd = -1;
	}
}

/*
 * Block reader callback for B-tree search.
 * Uses cached file descriptor when available.
 */
static int
delta_reader_read_block(uint32 block_num, char *buffer, void *arg)
{
	const StrataDeltaLayerReader *reader = (const StrataDeltaLayerReader *) arg;

	if (reader->fd >= 0)
	{
		int		nbytes;

		nbytes = pg_pread(reader->fd, buffer, BLCKSZ,
						  (off_t) block_num * BLCKSZ);
		if (nbytes != BLCKSZ)
			return -1;
		return 0;
	}

	return StrataStorageReadBlock(reader->filepath, block_num, buffer);
}

bool
StrataDeltaLayerSearch(const StrataDeltaLayerReader *reader,
					   const StrataKey *key,
					   XLogRecPtr lsn,
					   uint64 *valueref)
{
	uint8		search_key[STRATA_DELTA_KEY_SIZE];
	uint64		lsn_be;
	uint64		result_value;

	/* Build the delta search key: Key + LSN */
	memcpy(search_key, key->data, STRATA_KEY_SIZE);
	lsn_be = pg_hton64(lsn);
	memcpy(&search_key[STRATA_KEY_SIZE], &lsn_be, sizeof(uint64));

	/*
	 * Search the B-tree. For delta layers, we want the entry with the
	 * largest LSN that is <= the requested LSN for this key.
	 *
	 * Since the B-tree stores (key, lsn) pairs in ascending order,
	 * we search for our (key, lsn) and may need to look at the
	 * previous entry if there's no exact match.
	 *
	 * For now, use exact match search. The full reconstruction loop
	 * (in strata_reconstruct.c) will use the visitor to scan all
	 * entries for a key.
	 */
	if (StrataFileIndexSearch(reader->summary.index_start_blk,
							  reader->summary.index_root_blk,
							  STRATA_DELTA_KEY_SIZE,
							  search_key,
							  delta_reader_read_block,
							  (void *) reader,
							  &result_value))
	{
		*valueref = result_value;
		return true;
	}

	return false;
}

/*
 * Visitor state for StrataDeltaLayerCollect.
 */
typedef struct DeltaCollectVisitorState
{
	const StrataKey		   *target_key;
	XLogRecPtr				max_lsn;
	StrataDeltaCollectResult *result;
} DeltaCollectVisitorState;

static bool
delta_collect_visitor(const uint8 *key, uint64 value, void *arg)
{
	DeltaCollectVisitorState *vs = (DeltaCollectVisitorState *) arg;
	StrataKey	entry_key;
	XLogRecPtr	entry_lsn;
	uint64		lsn_be;

	/* Extract the StrataKey portion (first 18 bytes) */
	memcpy(entry_key.data, key, STRATA_KEY_SIZE);

	/* If we've moved past our target key, stop scanning */
	if (StrataKeyCmp(&entry_key, vs->target_key) > 0)
		return false;

	/* Skip if this isn't our target key */
	if (!StrataKeyEq(&entry_key, vs->target_key))
		return true;

	/* Extract LSN (bytes 18..25, big-endian) */
	memcpy(&lsn_be, &key[STRATA_KEY_SIZE], sizeof(uint64));
	entry_lsn = pg_ntoh64(lsn_be);

	/* Skip if LSN is beyond what we want */
	if (entry_lsn > vs->max_lsn)
		return false;		/* LSNs are ascending, so no more matches */

	/* Grow result array if needed */
	if (vs->result->num_entries >= vs->result->max_entries)
	{
		if (vs->result->max_entries == 0)
			vs->result->max_entries = 8;
		else
			vs->result->max_entries *= 2;
		vs->result->entries = repalloc(vs->result->entries,
									   sizeof(StrataDeltaCollectEntry) * vs->result->max_entries);
	}

	vs->result->entries[vs->result->num_entries].lsn = entry_lsn;
	vs->result->entries[vs->result->num_entries].valueref = value;
	vs->result->num_entries++;

	return true;
}

void
StrataDeltaLayerCollect(const StrataDeltaLayerReader *reader,
						const StrataKey *key,
						XLogRecPtr lsn,
						StrataDeltaCollectResult *result)
{
	uint8		search_key[STRATA_DELTA_KEY_SIZE];
	uint64		lsn_be;
	DeltaCollectVisitorState vs;

	/* Initialize result */
	result->entries = palloc(sizeof(StrataDeltaCollectEntry) * 8);
	result->num_entries = 0;
	result->max_entries = 8;

	/* Build search key: target key + LSN 0 (start from earliest) */
	memcpy(search_key, key->data, STRATA_KEY_SIZE);
	lsn_be = pg_hton64((uint64) 0);
	memcpy(&search_key[STRATA_KEY_SIZE], &lsn_be, sizeof(uint64));

	vs.target_key = key;
	vs.max_lsn = lsn;
	vs.result = result;

	StrataFileIndexVisit(reader->summary.index_start_blk,
						 reader->summary.index_root_blk,
						 STRATA_DELTA_KEY_SIZE,
						 search_key,
						 delta_reader_read_block,
						 (void *) reader,
						 delta_collect_visitor,
						 &vs);

}

/*
 * Visitor for StrataDeltaLayerCollectAll: collects every entry with full key.
 */
static bool
delta_collect_all_visitor(const uint8 *key, uint64 value, void *arg)
{
	StrataDeltaFullResult *result = (StrataDeltaFullResult *) arg;
	StrataDeltaFullEntry  *entry;
	uint64		lsn_be;

	/* Grow if needed */
	if (result->num_entries >= result->max_entries)
	{
		result->max_entries *= 2;
		result->entries = repalloc(result->entries,
								   sizeof(StrataDeltaFullEntry) * result->max_entries);
	}

	entry = &result->entries[result->num_entries];

	/* Extract StrataKey (first 18 bytes) */
	memcpy(entry->key.data, key, STRATA_KEY_SIZE);

	/* Extract LSN (bytes 18..25, big-endian) */
	memcpy(&lsn_be, &key[STRATA_KEY_SIZE], sizeof(uint64));
	entry->lsn = pg_ntoh64(lsn_be);

	entry->valueref = value;
	result->num_entries++;

	return true;		/* continue scanning */
}

/*
 * StrataDeltaLayerCollectAll
 *		Collect all entries from a delta layer in (key, LSN) ascending order.
 *
 * Each entry includes the full StrataKey, LSN, and ValueRef.
 * The caller must pfree result->entries when done.
 */
void
StrataDeltaLayerCollectAll(const StrataDeltaLayerReader *reader,
						   StrataDeltaFullResult *result)
{
	uint8	search_key[STRATA_DELTA_KEY_SIZE];

	/* Initialize result */
	result->max_entries = 256;
	result->entries = palloc(sizeof(StrataDeltaFullEntry) * result->max_entries);
	result->num_entries = 0;

	/* Build minimum search key: all zeros = start from the very beginning */
	memset(search_key, 0, STRATA_DELTA_KEY_SIZE);

	StrataFileIndexVisit(reader->summary.index_start_blk,
						 reader->summary.index_root_blk,
						 STRATA_DELTA_KEY_SIZE,
						 search_key,
						 delta_reader_read_block,
						 (void *) reader,
						 delta_collect_all_visitor,
						 result);
}

bool
StrataDeltaLayerFloor(const StrataDeltaLayerReader *reader,
					  const StrataKey *target_key,
					  StrataKey *result_key,
					  uint64 *result_valueref)
{
	uint8		search_key[STRATA_DELTA_KEY_SIZE];
	uint8		found_key[STRATA_DELTA_KEY_SIZE];
	uint64		found_value;

	/* Build search key: target_key + max LSN (0xFF...) as tie-breaker */
	memcpy(search_key, target_key->data, STRATA_KEY_SIZE);
	memset(&search_key[STRATA_KEY_SIZE], 0xFF, sizeof(uint64));

	if (!StrataFileIndexFloor(reader->summary.index_start_blk,
							  reader->summary.index_root_blk,
							  STRATA_DELTA_KEY_SIZE,
							  search_key,
							  delta_reader_read_block,
							  (void *) reader,
							  found_key,
							  &found_value))
		return false;

	/* Extract the 18-byte StrataKey portion from the 26-byte delta key */
	memcpy(result_key->data, found_key, STRATA_KEY_SIZE);
	*result_valueref = found_value;
	return true;
}

int
StrataDeltaLayerReadBlob(const StrataDeltaLayerReader *reader,
						 uint64 offset,
						 char *buffer, uint32 buflen)
{
	uint8		header_buf[4];
	StrataBlobHeader header;
	uint32		read_len;

	/* Read the header (up to 4 bytes) using cached fd if available */
	if (reader->fd >= 0)
	{
		if (pg_pread(reader->fd, header_buf, 4, (off_t) offset) != 4)
			return -1;
	}
	else
	{
		if (StrataStorageReadBytes(reader->filepath, offset, 4,
								   (char *) header_buf) != 0)
			return -1;
	}

	if (StrataBlobDecodeHeader(header_buf, &header) != 0)
		return -1;

	read_len = Min(header.data_len, buflen);

	/* Read the blob data */
	if (read_len > 0)
	{
		if (reader->fd >= 0)
		{
			if (pg_pread(reader->fd, buffer, read_len,
						 (off_t)(offset + header.header_len)) != (int) read_len)
				return -1;
		}
		else
		{
			if (StrataStorageReadBytes(reader->filepath,
									   offset + header.header_len,
									   read_len, buffer) != 0)
				return -1;
		}
	}

	return (int) header.data_len;
}
