/*-------------------------------------------------------------------------
 *
 * test_strata.c
 *	  Tests for the Strata layer store library.
 *
 *	  Tests key encoding, blob encoding, disk B-tree, and layer files.
 *	  Runs as a PostgreSQL extension via CREATE EXTENSION test_strata.
 *
 * src/test/modules/test_strata/test_strata.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <fcntl.h>
#include <unistd.h>

#include "fmgr.h"
#include "miscadmin.h"
#include "port/pg_bswap.h"
#include "storage/strata/strata_key.h"
#include "storage/strata/strata_blob.h"
#include "storage/strata/strata_file_index.h"
#include "storage/strata/strata_storage.h"
#include "storage/strata/strata_delta_layer.h"
#include "storage/strata/strata_filemap.h"

PG_MODULE_MAGIC;

/* ----------------------------------------------------------------
 *	Test: StrataKey
 * ----------------------------------------------------------------
 */

PG_FUNCTION_INFO_V1(test_strata_key);

Datum
test_strata_key(PG_FUNCTION_ARGS)
{
	StrataKey	k1,
				k2,
				k3;
	char		hex[37];
	StrataKey	parsed;
	StrataKeyRange range;

	elog(NOTICE, "test_strata_key: starting");

	/* Test key construction and field extraction */
	k1 = StrataRelBlockKey(1663, 16384, 24576, MAIN_FORKNUM, 5);

	if (StrataKeyGetSection(&k1) != STRATA_SECTION_REL)
		elog(ERROR, "section mismatch");
	if (StrataKeyGetSpcNode(&k1) != 1663)
		elog(ERROR, "spcNode mismatch: got %u", StrataKeyGetSpcNode(&k1));
	if (StrataKeyGetDbNode(&k1) != 16384)
		elog(ERROR, "dbNode mismatch");
	if (StrataKeyGetRelNode(&k1) != 24576)
		elog(ERROR, "relNode mismatch");
	if (StrataKeyGetForkNum(&k1) != MAIN_FORKNUM)
		elog(ERROR, "forkNum mismatch");
	if (StrataKeyGetBlockNum(&k1) != 5)
		elog(ERROR, "blockNum mismatch");

	/* Test hex round-trip */
	StrataKeyToHex(&k1, hex, sizeof(hex));
	if (!StrataKeyFromHex(hex, &parsed))
		elog(ERROR, "hex parse failed");
	if (!StrataKeyEq(&k1, &parsed))
		elog(ERROR, "hex round-trip mismatch");

	/* Test comparison / sort order */
	k2 = StrataRelBlockKey(1663, 16384, 24576, MAIN_FORKNUM, 6);
	k3 = StrataRelBlockKey(1663, 16384, 24577, MAIN_FORKNUM, 0);

	if (StrataKeyCmp(&k1, &k2) >= 0)
		elog(ERROR, "block 5 should be < block 6");
	if (StrataKeyCmp(&k2, &k3) >= 0)
		elog(ERROR, "rel 24576 block 6 should be < rel 24577 block 0");

	/* Test StrataKeyNext */
	{
		StrataKey	k1_next = StrataKeyNext(&k1);

		if (StrataKeyCmp(&k1, &k1_next) >= 0)
			elog(ERROR, "key should be < next(key)");
	}

	/* Test rel size key */
	{
		StrataKey	size_key = StrataRelSizeKey(1663, 16384, 24576, MAIN_FORKNUM);

		if (!StrataKeyIsRelSizeKey(&size_key))
			elog(ERROR, "should be rel size key");
		if (StrataKeyIsRelBlockKey(&size_key))
			elog(ERROR, "rel size key should not be rel block key");
	}

	/* Test key classification */
	if (!StrataKeyIsRelBlockKey(&k1))
		elog(ERROR, "should be rel block key");

	/* Test SLRU key */
	{
		StrataKey	slru = StrataSlruBlockKey(STRATA_SLRU_CLOG, 0, 10);

		if (!StrataKeyIsSlruBlockKey(&slru))
			elog(ERROR, "should be SLRU block key");
		if (StrataKeyGetSection(&slru) != STRATA_SECTION_SLRU)
			elog(ERROR, "SLRU section mismatch");
	}

	/* Test well-known keys */
	if (StrataKeyGetSection(&StrataControlFileKey) != STRATA_SECTION_CONTROL)
		elog(ERROR, "controlfile key section wrong");
	if (StrataKeyGetSection(&StrataCheckpointKey) != STRATA_SECTION_CONTROL)
		elog(ERROR, "checkpoint key section wrong");

	/* Test key range */
	range = StrataRelKeyRange(1663, 16384, 24576, MAIN_FORKNUM);
	if (!StrataKeyInRange(&k1, &range))
		elog(ERROR, "block key should be in rel key range");
	if (StrataKeyInRange(&k3, &range))
		elog(ERROR, "different rel key should not be in range");

	elog(NOTICE, "test_strata_key: PASSED");
	PG_RETURN_VOID();
}

/* ----------------------------------------------------------------
 *	Test: Blob encoding
 * ----------------------------------------------------------------
 */

PG_FUNCTION_INFO_V1(test_strata_blob);

Datum
test_strata_blob(PG_FUNCTION_ARGS)
{
	uint8			buf[4];
	StrataBlobHeader header;
	int				hlen;

	elog(NOTICE, "test_strata_blob: starting");

	/* Small blob: 1-byte header */
	hlen = StrataBlobEncodeHeader(buf, 50, STRATA_BLOB_UNCOMPRESSED);
	if (hlen != 1)
		elog(ERROR, "expected 1-byte header for len=50, got %d", hlen);
	if (StrataBlobDecodeHeader(buf, &header) != 0)
		elog(ERROR, "decode failed for small blob");
	if (header.data_len != 50 || header.header_len != 1)
		elog(ERROR, "small blob decode mismatch: len=%u hlen=%u",
			 header.data_len, header.header_len);

	/* Boundary: len=127 (still 1-byte) */
	hlen = StrataBlobEncodeHeader(buf, 127, STRATA_BLOB_UNCOMPRESSED);
	if (hlen != 1)
		elog(ERROR, "expected 1-byte header for len=127");
	StrataBlobDecodeHeader(buf, &header);
	if (header.data_len != 127)
		elog(ERROR, "len=127 decode mismatch");

	/* Boundary: len=128 (4-byte header) */
	hlen = StrataBlobEncodeHeader(buf, 128, STRATA_BLOB_UNCOMPRESSED);
	if (hlen != 4)
		elog(ERROR, "expected 4-byte header for len=128, got %d", hlen);
	if (StrataBlobDecodeHeader(buf, &header) != 0)
		elog(ERROR, "decode failed for len=128");
	if (header.data_len != 128 || header.header_len != 4)
		elog(ERROR, "len=128 decode mismatch: len=%u hlen=%u",
			 header.data_len, header.header_len);

	/* Large blob: 8192 bytes */
	hlen = StrataBlobEncodeHeader(buf, 8192, STRATA_BLOB_UNCOMPRESSED);
	if (hlen != 4)
		elog(ERROR, "expected 4-byte header for len=8192");
	StrataBlobDecodeHeader(buf, &header);
	if (header.data_len != 8192)
		elog(ERROR, "len=8192 decode mismatch");

	/* Zero length */
	hlen = StrataBlobEncodeHeader(buf, 0, STRATA_BLOB_UNCOMPRESSED);
	if (hlen != 1)
		elog(ERROR, "expected 1-byte header for len=0");
	StrataBlobDecodeHeader(buf, &header);
	if (header.data_len != 0)
		elog(ERROR, "len=0 decode mismatch");

	elog(NOTICE, "test_strata_blob: PASSED");
	PG_RETURN_VOID();
}

/* ----------------------------------------------------------------
 *	Test: Disk B-tree
 * ----------------------------------------------------------------
 */

/* In-memory block storage for B-tree test */
typedef struct TestBlockStore
{
	char	  **blocks;
	int			num_blocks;
	int			max_blocks;
} TestBlockStore;

static uint32
test_file_index_write(const char *block_data, void *arg)
{
	TestBlockStore *store = (TestBlockStore *) arg;
	uint32		blknum;

	if (store->num_blocks >= store->max_blocks)
	{
		store->max_blocks *= 2;
		store->blocks = repalloc(store->blocks,
								 sizeof(char *) * store->max_blocks);
	}

	blknum = store->num_blocks;
	store->blocks[blknum] = palloc(BLCKSZ);
	memcpy(store->blocks[blknum], block_data, BLCKSZ);
	store->num_blocks++;

	return blknum;
}

static int
test_file_index_read(uint32 block_num, char *buffer, void *arg)
{
	TestBlockStore *store = (TestBlockStore *) arg;

	if (block_num >= (uint32) store->num_blocks)
		return -1;

	memcpy(buffer, store->blocks[block_num], BLCKSZ);
	return 0;
}

static bool
test_file_index_count_visitor(const uint8 *key, uint64 value, void *arg)
{
	int		   *count = (int *) arg;

	(*count)++;
	return true;
}

PG_FUNCTION_INFO_V1(test_strata_file_index);

Datum
test_strata_file_index(PG_FUNCTION_ARGS)
{
	TestBlockStore store;
	StrataFileIndexBuilder *builder;
	uint32		root_blk;
	int			i;
	uint64		result;

#define NUM_TEST_KEYS 1000

	elog(NOTICE, "test_strata_file_index: starting");

	/* Initialize block store */
	store.num_blocks = 0;
	store.max_blocks = 64;
	store.blocks = palloc(sizeof(char *) * store.max_blocks);

	/* Build a B-tree with 8-byte keys */
	builder = StrataFileIndexBuilderCreate(8, test_file_index_write, &store);

	for (i = 0; i < NUM_TEST_KEYS; i++)
	{
		uint64		key_val = pg_hton64((uint64)(i * 2 + 1));	/* odd numbers */
		uint8		key[8];

		memcpy(key, &key_val, 8);

		if (StrataFileIndexBuilderAppend(builder, key, (uint64) i) != 0)
			elog(ERROR, "btree append failed at i=%d", i);
	}

	root_blk = StrataFileIndexBuilderFinish(builder);

	elog(NOTICE, "test_strata_file_index: built tree with %d blocks, root=%u",
		 store.num_blocks, root_blk);

	/* Search for each key — all should be found */
	for (i = 0; i < NUM_TEST_KEYS; i++)
	{
		uint64		key_val = pg_hton64((uint64)(i * 2 + 1));
		uint8		key[8];

		memcpy(key, &key_val, 8);

		if (!StrataFileIndexSearch(0, root_blk, 8, key,
								  test_file_index_read, &store, &result))
			elog(ERROR, "btree search failed for key %d", i * 2 + 1);

		if (result != (uint64) i)
			elog(ERROR, "btree search returned wrong value: expected %d, got %llu",
				 i, (unsigned long long) result);
	}

	/* Search for keys that don't exist (even numbers) */
	for (i = 0; i < 10; i++)
	{
		uint64		key_val = pg_hton64((uint64)(i * 2));
		uint8		key[8];

		memcpy(key, &key_val, 8);

		if (StrataFileIndexSearch(0, root_blk, 8, key,
								 test_file_index_read, &store, &result))
			elog(ERROR, "btree found non-existent key %d", i * 2);
	}

	/* Test forward scan */
	{
		int			visit_count = 0;
		uint64		start_key_val = pg_hton64(0);
		uint8		start_key[8];

		memcpy(start_key, &start_key_val, 8);

		StrataFileIndexVisit(0, root_blk, 8, start_key,
							 test_file_index_read, &store,
							 test_file_index_count_visitor, &visit_count);

		if (visit_count != NUM_TEST_KEYS)
			elog(ERROR, "btree visit count: expected %d, got %d",
				 NUM_TEST_KEYS, visit_count);
	}

	/* Cleanup */
	for (i = 0; i < store.num_blocks; i++)
		pfree(store.blocks[i]);
	pfree(store.blocks);

	elog(NOTICE, "test_strata_file_index: PASSED");
	PG_RETURN_VOID();
}


/* ----------------------------------------------------------------
 *	Test: Delta layer write + read
 * ----------------------------------------------------------------
 */

PG_FUNCTION_INFO_V1(test_strata_delta_layer);

Datum
test_strata_delta_layer(PG_FUNCTION_ARGS)
{
	StrataDeltaLayerWriter *writer;
	StrataDeltaLayerReader reader;
	char		filepath[MAXPGPATH];
	StrataKey	key_start,
				key_end;
	int			i;

#define NUM_DELTA_ENTRIES 50

	elog(NOTICE, "test_strata_delta_layer: starting");

	snprintf(filepath, MAXPGPATH, "%s/test_strata_delta.layer", DataDir);

	key_start = StrataRelBlockKey(1663, 16384, 24576, MAIN_FORKNUM, 0);
	key_end = StrataRelBlockKey(1663, 16384, 24576, MAIN_FORKNUM, NUM_DELTA_ENTRIES);

	/* Write delta layer with entries at different LSNs */
	writer = StrataDeltaLayerWriterCreate(filepath, 1,
										  &key_start, &key_end,
										  0x1000000, 0x2000000);

	for (i = 0; i < NUM_DELTA_ENTRIES; i++)
	{
		StrataKey	key = StrataRelBlockKey(1663, 16384, 24576, MAIN_FORKNUM, i);
		XLogRecPtr	lsn = 0x1000000 + (i * 0x100);
		char		data[64];
		bool		will_init = (i == 0);	/* first entry is full page image */

		snprintf(data, sizeof(data), "delta_%d_lsn_%llX", i,
				 (unsigned long long) lsn);

		if (StrataDeltaLayerWriterPut(writer, &key, lsn,
									  data, (uint32) strlen(data) + 1,
									  will_init, false) != 0)
			elog(ERROR, "delta layer put failed for entry %d", i);
	}

	if (StrataDeltaLayerWriterFinish(writer) != 0)
		elog(ERROR, "delta layer finish failed");

	/* Read and verify */
	if (StrataDeltaLayerReaderOpen(&reader, filepath) != 0)
		elog(ERROR, "delta layer open failed");

	if (reader.summary.magic != STRATA_DELTA_MAGIC)
		elog(ERROR, "delta layer magic mismatch");
	if (reader.summary.num_entries != NUM_DELTA_ENTRIES)
		elog(ERROR, "delta layer entry count: expected %d, got %u",
			 NUM_DELTA_ENTRIES, reader.summary.num_entries);

	/* Search for each entry by exact (key, lsn) */
	for (i = 0; i < NUM_DELTA_ENTRIES; i++)
	{
		StrataKey	key = StrataRelBlockKey(1663, 16384, 24576, MAIN_FORKNUM, i);
		XLogRecPtr	lsn = 0x1000000 + (i * 0x100);
		uint64		valueref;
		uint64		offset;
		bool		will_init;
		char		data[256];
		char		expected[64];
		int			data_len;

		if (!StrataDeltaLayerSearch(&reader, &key, lsn, &valueref))
			elog(ERROR, "delta layer search failed for entry %d", i);

		offset = StrataValueRefGetOffset(valueref);
		will_init = StrataValueRefGetWillInit(valueref);

		if (i == 0 && !will_init)
			elog(ERROR, "entry 0 should have will_init=true");
		if (i > 0 && will_init)
			elog(ERROR, "entry %d should have will_init=false", i);

		data_len = StrataDeltaLayerReadBlob(&reader, offset, data, sizeof(data));
		if (data_len < 0)
			elog(ERROR, "delta layer read blob failed for entry %d", i);

		snprintf(expected, sizeof(expected), "delta_%d_lsn_%llX", i,
				 (unsigned long long) lsn);

		if (strcmp(data, expected) != 0)
			elog(ERROR, "delta layer data mismatch for entry %d: got '%s', expected '%s'",
				 i, data, expected);
	}

	/* Cleanup */
	StrataDeltaLayerReaderClose(&reader);
	unlink(filepath);

	elog(NOTICE, "test_strata_delta_layer: PASSED");
	PG_RETURN_VOID();
}

/* ----------------------------------------------------------------
 *	Test: Delta layer multi-version collection (issues #7, #12)
 *
 *	Verifies that StrataDeltaLayerCollect finds ALL versions of a key,
 *	not just exact LSN matches. This was the most critical bug: delta
 *	reconstruction was non-functional without this.
 * ----------------------------------------------------------------
 */

PG_FUNCTION_INFO_V1(test_strata_delta_collect);

Datum
test_strata_delta_collect(PG_FUNCTION_ARGS)
{
	StrataDeltaLayerWriter *writer;
	StrataDeltaLayerReader reader;
	StrataDeltaCollectResult collected;
	char		filepath[MAXPGPATH];
	StrataKey	key_start,
				key_end;
	StrataKey	page5_key;

	elog(NOTICE, "test_strata_delta_collect: starting");

	snprintf(filepath, MAXPGPATH, "%s/test_strata_collect.layer", DataDir);

	key_start = StrataRelBlockKey(1663, 16384, 24576, MAIN_FORKNUM, 0);
	key_end = StrataRelBlockKey(1663, 16384, 24576, MAIN_FORKNUM, 20);
	page5_key = StrataRelBlockKey(1663, 16384, 24576, MAIN_FORKNUM, 5);

	/*
	 * Write a delta layer with multiple versions of page 5 at different LSNs,
	 * interleaved with other pages. This simulates real WAL ingest where
	 * the same page is modified multiple times.
	 *
	 * Entries must be sorted by (key, lsn) ascending.
	 */
	writer = StrataDeltaLayerWriterCreate(filepath, 1,
										  &key_start, &key_end,
										  0x1000000, 0x2000000);

	/* page 3 at LSN 100 */
	{
		StrataKey	k = StrataRelBlockKey(1663, 16384, 24576, MAIN_FORKNUM, 3);

		StrataDeltaLayerWriterPut(writer, &k, 0x1000100,
								  "page3_v1", 9, true, false);
	}

	/* page 5 at LSN 200 — will_init (full page image, e.g., after checkpoint) */
	StrataDeltaLayerWriterPut(writer, &page5_key, 0x1000200,
							  "page5_base", 11, true, true);

	/* page 5 at LSN 300 — delta */
	StrataDeltaLayerWriterPut(writer, &page5_key, 0x1000300,
							  "page5_delta1", 13, false, false);

	/* page 5 at LSN 400 — delta */
	StrataDeltaLayerWriterPut(writer, &page5_key, 0x1000400,
							  "page5_delta2", 13, false, false);

	/* page 5 at LSN 500 — delta */
	StrataDeltaLayerWriterPut(writer, &page5_key, 0x1000500,
							  "page5_delta3", 13, false, false);

	/* page 7 at LSN 600 */
	{
		StrataKey	k = StrataRelBlockKey(1663, 16384, 24576, MAIN_FORKNUM, 7);

		StrataDeltaLayerWriterPut(writer, &k, 0x1000600,
								  "page7_v1", 9, true, false);
	}

	if (StrataDeltaLayerWriterFinish(writer) != 0)
		elog(ERROR, "delta collect: finish failed");

	/* Open for reading */
	if (StrataDeltaLayerReaderOpen(&reader, filepath) != 0)
		elog(ERROR, "delta collect: open failed");

	/*
	 * Test 1: Collect all versions of page5 up to LSN 0x1000500.
	 * Should find 4 entries: LSN 200 (will_init), 300, 400, 500.
	 */
	memset(&collected, 0, sizeof(collected));
	StrataDeltaLayerCollect(&reader, &page5_key, 0x1000500, &collected);

	if (collected.num_entries != 4)
		elog(ERROR, "delta collect: expected 4 entries, got %d",
			 collected.num_entries);

	/* Verify entries are in LSN ascending order */
	if (collected.entries[0].lsn != 0x1000200)
		elog(ERROR, "delta collect: entry 0 LSN wrong: %llX",
			 (unsigned long long) collected.entries[0].lsn);
	if (collected.entries[1].lsn != 0x1000300)
		elog(ERROR, "delta collect: entry 1 LSN wrong");
	if (collected.entries[2].lsn != 0x1000400)
		elog(ERROR, "delta collect: entry 2 LSN wrong");
	if (collected.entries[3].lsn != 0x1000500)
		elog(ERROR, "delta collect: entry 3 LSN wrong");

	/* Verify will_init flag on first entry */
	if (!StrataValueRefGetWillInit(collected.entries[0].valueref))
		elog(ERROR, "delta collect: entry 0 should have will_init=true");
	if (StrataValueRefGetWillInit(collected.entries[1].valueref))
		elog(ERROR, "delta collect: entry 1 should have will_init=false");

	/* Verify we can read the actual data back */
	{
		uint64		offset = StrataValueRefGetOffset(collected.entries[0].valueref);
		char		buf[64];
		int			len;

		len = StrataDeltaLayerReadBlob(&reader, offset, buf, sizeof(buf));
		if (len < 0 || strcmp(buf, "page5_base") != 0)
			elog(ERROR, "delta collect: entry 0 data mismatch: got '%s'", buf);
	}

	pfree(collected.entries);

	/*
	 * Test 2: Collect with LSN limit at 0x1000350.
	 * Should find only 2 entries: LSN 200 and 300 (400 and 500 are excluded).
	 */
	memset(&collected, 0, sizeof(collected));
	StrataDeltaLayerCollect(&reader, &page5_key, 0x1000350, &collected);

	if (collected.num_entries != 2)
		elog(ERROR, "delta collect partial: expected 2 entries, got %d",
			 collected.num_entries);
	if (collected.entries[0].lsn != 0x1000200)
		elog(ERROR, "delta collect partial: entry 0 LSN wrong");
	if (collected.entries[1].lsn != 0x1000300)
		elog(ERROR, "delta collect partial: entry 1 LSN wrong");

	pfree(collected.entries);

	/*
	 * Test 3: Collect for a key that doesn't exist (page 10).
	 * Should find 0 entries.
	 */
	{
		StrataKey	missing = StrataRelBlockKey(1663, 16384, 24576, MAIN_FORKNUM, 10);

		memset(&collected, 0, sizeof(collected));
		StrataDeltaLayerCollect(&reader, &missing, 0x2000000, &collected);

		if (collected.num_entries != 0)
			elog(ERROR, "delta collect missing: expected 0 entries, got %d",
				 collected.num_entries);

		if (collected.entries)
			pfree(collected.entries);
	}

	/*
	 * Test 4: Collect with LSN before any entry for page5 (LSN 0x1000100).
	 * Should find 0 entries since page5's first version is at LSN 0x1000200.
	 */
	memset(&collected, 0, sizeof(collected));
	StrataDeltaLayerCollect(&reader, &page5_key, 0x1000100, &collected);

	if (collected.num_entries != 0)
		elog(ERROR, "delta collect too-early: expected 0 entries, got %d",
			 collected.num_entries);

	if (collected.entries)
		pfree(collected.entries);

	StrataDeltaLayerReaderClose(&reader);
	unlink(filepath);

	elog(NOTICE, "test_strata_delta_collect: PASSED");
	PG_RETURN_VOID();
}

/* ----------------------------------------------------------------
 *	Test: Key range edge cases (issues #3, #5, #6)
 *
 *	Tests the fixes for:
 *	  - StrataDbKeyRange end key (was excluding last key)
 *	  - StrataRelKeyRange with various fork numbers
 *	  - Layer map LSN filter (was skipping image layers at exact LSN)
 * ----------------------------------------------------------------
 */

PG_FUNCTION_INFO_V1(test_strata_key_ranges);

Datum
test_strata_key_ranges(PG_FUNCTION_ARGS)
{
	elog(NOTICE, "test_strata_key_ranges: starting");

	/*
	 * Test 1 (issue #3): StrataDbKeyRange should include ALL keys
	 * for the given database, including the last possible key.
	 */
	{
		StrataKeyRange range;
		StrataKey	last_key;
		StrataKey	next_db;
		StrataKey	other_db;

		range = StrataDbKeyRange(1663, 16384);

		/* A key with max relNode/fork/block should be in range */
		last_key = StrataRelBlockKey(1663, 16384, 0xFFFFFFFE,
									MAIN_FORKNUM, 0xFFFFFFFE);

		if (!StrataKeyInRange(&last_key, &range))
			elog(ERROR, "DbKeyRange: large relNode key should be in range");

		/* The range end should be the start of the NEXT database */
		next_db = StrataRelBlockKey(1663, 16385, 0, MAIN_FORKNUM, 0);

		if (StrataKeyInRange(&next_db, &range))
			elog(ERROR, "DbKeyRange: next database key should NOT be in range");

		/* A key from a different database should NOT be in range */
		other_db = StrataRelBlockKey(1663, 99999, 1, MAIN_FORKNUM, 0);

		if (StrataKeyInRange(&other_db, &range))
			elog(ERROR, "DbKeyRange: different database key should NOT be in range");
	}

	/*
	 * Test 2 (issue #5): StrataRelKeyRange for different fork numbers.
	 * The range should include all blocks of the given fork and exclude
	 * blocks of other forks.
	 */
	{
		StrataKeyRange main_range = StrataRelKeyRange(1663, 16384, 24576,
													   MAIN_FORKNUM);
		StrataKey	main_blk = StrataRelBlockKey(1663, 16384, 24576,
												  MAIN_FORKNUM, 100);
		StrataKey	fsm_blk = StrataRelBlockKey(1663, 16384, 24576,
												 FSM_FORKNUM, 0);
		StrataKey	size_key = StrataRelSizeKey(1663, 16384, 24576,
												MAIN_FORKNUM);

		if (!StrataKeyInRange(&main_blk, &main_range))
			elog(ERROR, "RelKeyRange: main fork block should be in range");

		/* FSM fork (forknum=1) should NOT be in MAIN fork range */
		if (StrataKeyInRange(&fsm_blk, &main_range))
			elog(ERROR, "RelKeyRange: FSM block should NOT be in MAIN range");

		/* Size key (block=0xFFFFFFFF) should be in range (it's the same fork) */
		if (!StrataKeyInRange(&size_key, &main_range))
			elog(ERROR, "RelKeyRange: size key should be in range");
	}

	/*
	 * Test 3 (issue #6): Layer map should NOT skip layers whose
	 * lsn_start equals the requested LSN.
	 *
	 * Create a layer at exactly LSN 0x5000000, then search at that
	 * LSN — it should find the layer.
	 */
	{
		StrataFileMap map;
		StrataLayerDesc desc;
		StrataFileMapSearchResult result;
		StrataKey	search_key;

		StrataFileMapInit(&map);

		memset(&desc, 0, sizeof(desc));
		desc.key_start = StrataRelBlockKey(1663, 16384, 24576, MAIN_FORKNUM, 0);
		desc.key_end = StrataRelBlockKey(1663, 16384, 24576, MAIN_FORKNUM, 100);
		desc.lsn_start = 0x5000000;
		desc.lsn_end = 0x5000001;
		desc.timeline_id = 1;
		strlcpy(desc.filepath, "/dummy/path", MAXPGPATH);

		StrataFileMapInsert(&map, &desc);

		/* Search at the exact lsn_start — should find it */
		search_key = StrataRelBlockKey(1663, 16384, 24576, MAIN_FORKNUM, 5);
		result = StrataFileMapSearch(&map, &search_key, 0x5000000);

		if (result.type != STRATA_LAYER_ONDISK)
			elog(ERROR, "LSN filter: layer at exact LSN should be found, got type=%d",
				 result.type);

		/* Search at LSN before the layer — should NOT find it */
		result = StrataFileMapSearch(&map, &search_key, 0x4FFFFFF);
		if (result.type != STRATA_LAYER_NONE)
			elog(ERROR, "LSN filter: should not find layer before its LSN");

		/* Search at LSN after the layer — should still find it */
		result = StrataFileMapSearch(&map, &search_key, 0x6000000);
		if (result.type != STRATA_LAYER_ONDISK)
			elog(ERROR, "LSN filter: layer should be found at later LSN");
	}

	elog(NOTICE, "test_strata_key_ranges: PASSED");
	PG_RETURN_VOID();
}

/* ----------------------------------------------------------------
 *	Test: ValueRef encoding limits (issue #2)
 *
 *	Verifies that ValueRef correctly encodes/decodes the will_init flag
 *	and offset, and that the offset doesn't overflow the B-tree's
 *	40-bit value limit.
 * ----------------------------------------------------------------
 */

PG_FUNCTION_INFO_V1(test_strata_blobref);

Datum
test_strata_blobref(PG_FUNCTION_ARGS)
{
	uint64		valueref;
	uint64		offset;
	bool		will_init;

	elog(NOTICE, "test_strata_blobref: starting");

	/* Basic: offset=0, will_init=false, is_image=false (delta) */
	valueref = StrataValueRefEncode(0, false, false);
	if (StrataValueRefGetOffset(valueref) != 0)
		elog(ERROR, "valueref offset=0 mismatch");
	if (StrataValueRefGetWillInit(valueref) != false)
		elog(ERROR, "valueref will_init=false mismatch");

	/* Basic: offset=0, will_init=true, is_image=true (FPI) */
	valueref = StrataValueRefEncode(0, true, true);
	if (StrataValueRefGetOffset(valueref) != 0)
		elog(ERROR, "valueref offset=0,init=true offset mismatch");
	if (StrataValueRefGetWillInit(valueref) != true)
		elog(ERROR, "valueref will_init=true mismatch");
	if (StrataValueRefGetIsImage(valueref) != true)
		elog(ERROR, "valueref is_image=true mismatch");

	/* Medium offset */
	valueref = StrataValueRefEncode(0x12345678, false, false);
	offset = StrataValueRefGetOffset(valueref);
	will_init = StrataValueRefGetWillInit(valueref);
	if (offset != 0x12345678)
		elog(ERROR, "valueref medium offset mismatch: got %llX",
			 (unsigned long long) offset);
	if (will_init != false)
		elog(ERROR, "valueref medium will_init mismatch");

	/* Medium offset with will_init + is_image */
	valueref = StrataValueRefEncode(0x12345678, true, true);
	offset = StrataValueRefGetOffset(valueref);
	will_init = StrataValueRefGetWillInit(valueref);
	if (offset != 0x12345678)
		elog(ERROR, "valueref medium+init offset mismatch");
	if (will_init != true)
		elog(ERROR, "valueref medium+init will_init mismatch");
	if (StrataValueRefGetIsImage(valueref) != true)
		elog(ERROR, "valueref medium+init is_image mismatch");

	/* Large offset near the limit (STRATA_FILE_INDEX_MAX_VALUE >> 2) */
	{
		uint64		max_offset = STRATA_FILE_INDEX_MAX_VALUE >> 2;

		valueref = StrataValueRefEncode(max_offset, true, true);
		offset = StrataValueRefGetOffset(valueref);
		will_init = StrataValueRefGetWillInit(valueref);

		if (offset != max_offset)
			elog(ERROR, "valueref max offset mismatch: expected %llX, got %llX",
				 (unsigned long long) max_offset,
				 (unsigned long long) offset);
		if (will_init != true)
			elog(ERROR, "valueref max will_init mismatch");
	}

	/* Verify round-trip for many values */
	{
		uint64		test_offsets[] = {0, 1, 127, 128, 8191, 8192, 65535,
									  0xFFFF, 0xFFFFFF, 0xFFFFFFFF};
		int			i;

		for (i = 0; i < (int) lengthof(test_offsets); i++)
		{
			valueref = StrataValueRefEncode(test_offsets[i], false, false);
			if (StrataValueRefGetOffset(valueref) != test_offsets[i])
				elog(ERROR, "valueref round-trip failed for offset %llX",
					 (unsigned long long) test_offsets[i]);

			valueref = StrataValueRefEncode(test_offsets[i], true, false);
			if (StrataValueRefGetOffset(valueref) != test_offsets[i])
				elog(ERROR, "valueref round-trip+init failed for offset %llX",
					 (unsigned long long) test_offsets[i]);
			if (!StrataValueRefGetWillInit(valueref))
				elog(ERROR, "valueref round-trip will_init lost for offset %llX",
					 (unsigned long long) test_offsets[i]);

			valueref = StrataValueRefEncode(test_offsets[i], true, true);
			if (StrataValueRefGetOffset(valueref) != test_offsets[i])
				elog(ERROR, "valueref round-trip+image failed for offset %llX",
					 (unsigned long long) test_offsets[i]);
			if (!StrataValueRefGetIsImage(valueref))
				elog(ERROR, "valueref round-trip is_image lost for offset %llX",
					 (unsigned long long) test_offsets[i]);
			if (!StrataValueRefGetWillInit(valueref))
				elog(ERROR, "valueref round-trip will_init lost (with image) for offset %llX",
					 (unsigned long long) test_offsets[i]);
		}
	}

	elog(NOTICE, "test_strata_blobref: PASSED");
	PG_RETURN_VOID();
}
