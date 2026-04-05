/*-------------------------------------------------------------------------
 *
 * strata_file_index.h
 *	  On-disk B-tree for Strata layer file indexes.
 *
 *	  A simple bulk-built, read-only B-tree stored in 8KB pages.
 *	  Features: fixed-width keys, prefix compression, 5-byte values.
 *	  Parameterized by key size (26 for delta layer keys = 18-byte key + 8-byte LSN).
 *
 *	  Design reference: Neon pageserver's disk_btree. Big thanks :)
 *	  https://github.com/neondatabase/neon
 *	  One thing I want to improve later:
 *
 *	  1. Add leaf-level sibling links for better scan performance.
 *
 *	  BTW, I also would like to separate the blob from the index file to reduce
 *	  write amplification in compaction.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_file_index.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_FILE_INDEX_H
#define STRATA_FILE_INDEX_H

#include "storage/strata/strata_types.h"

/*
 * On-disk node header size: num_children(2) + level(1) + prefix_len(1) + suffix_len(1)
 */
#define STRATA_FILE_INDEX_HDR_SIZE	5

/*
 * Maximum value that can be stored (40 bits, high bit reserved for blknum flag).
 */
#define STRATA_FILE_INDEX_MAX_VALUE	UINT64CONST(0x007FFFFFFFFF)

/* ----------------------------------------------------------------
 *	Builder: creates a B-tree from sorted entries
 * ----------------------------------------------------------------
 */

/*
 * Opaque builder state. Created with StrataFileIndexBuilderCreate(),
 * entries appended with StrataFileIndexBuilderAppend(), and finalized
 * with StrataFileIndexBuilderFinish().
 */
typedef struct StrataFileIndexBuilder StrataFileIndexBuilder;

/*
 * Block writer callback. Called when the builder needs to flush a
 * completed B-tree page. Must write BLCKSZ bytes and return the
 * block number assigned to this page.
 *
 * The 'arg' is the opaque context passed to StrataFileIndexBuilderCreate().
 */
typedef uint32 (*StrataFileIndexWriteBlockFn)(const char *block_data, void *arg);

/*
 * Create a new B-tree builder.
 *
 * key_size: size of each key in bytes (e.g., 18 or 26)
 * write_fn: callback to write completed pages
 * write_arg: opaque argument passed to write_fn
 */
extern StrataFileIndexBuilder *StrataFileIndexBuilderCreate(int key_size,
															StrataFileIndexWriteBlockFn write_fn,
															void *write_arg);

/*
 * Append a key-value pair. Keys MUST be in strictly ascending order.
 * value must be <= STRATA_FILE_INDEX_MAX_VALUE.
 *
 * Returns 0 on success, -1 on error.
 */
extern int	StrataFileIndexBuilderAppend(StrataFileIndexBuilder *builder,
										 const uint8 *key, uint64 value);

/*
 * Finish building the tree. Flushes all remaining nodes and returns
 * the block number of the root page.
 *
 * The builder is freed after this call.
 */
extern uint32 StrataFileIndexBuilderFinish(StrataFileIndexBuilder *builder);

/*
 * Abort a builder, freeing all resources without writing.
 */
extern void StrataFileIndexBuilderAbort(StrataFileIndexBuilder *builder);

/* ----------------------------------------------------------------
 *	Reader: searches the B-tree
 * ----------------------------------------------------------------
 */

/*
 * Block reader callback. Must read BLCKSZ bytes from the given block
 * number into buffer.
 *
 * Returns 0 on success, -1 on error.
 */
typedef int (*StrataFileIndexReadBlockFn)(uint32 block_num, char *buffer, void *arg);

/*
 * Search for an exact key match.
 *
 * start_blk: the block offset where B-tree blocks start in the file
 * root_blk: the block number of the root node (relative to start_blk)
 * key_size: size of each key in bytes
 * search_key: the key to find (key_size bytes)
 * read_fn: callback to read a block
 * read_arg: opaque argument passed to read_fn
 * result_value: if found, the 5-byte value is decoded to uint64 here
 *
 * Returns true if the key was found, false otherwise.
 */
extern bool StrataFileIndexSearch(uint32 start_blk, uint32 root_blk,
								  int key_size,
								  const uint8 *search_key,
								  StrataFileIndexReadBlockFn read_fn,
								  void *read_arg,
								  uint64 *result_value);

/*
 * Visitor callback for StrataFileIndexVisit().
 * Called for each matching key-value pair.
 * Return true to continue scanning, false to stop.
 */
typedef bool (*StrataFileIndexVisitorFn)(const uint8 *key, uint64 value, void *arg);

/*
 * Scan the B-tree starting from search_key (inclusive).
 * Calls visitor for each key >= search_key in ascending order.
 *
 * Returns true if the scan completed (visited all keys), false if
 * the visitor stopped early.
 */
extern bool StrataFileIndexVisit(uint32 start_blk, uint32 root_blk,
								 int key_size,
								 const uint8 *search_key,
								 StrataFileIndexReadBlockFn read_fn,
								 void *read_arg,
								 StrataFileIndexVisitorFn visitor,
								 void *visitor_arg);

/*
 * Floor search: find the largest key <= search_key.
 * O(log n) predecessor search with stack-based backtracking.
 *
 * result_key: output buffer, must be at least key_size bytes.
 *             Filled with the floor key if found.
 * result_value: output value associated with the floor key.
 *
 * Returns true if a floor entry was found, false if search_key is
 * smaller than all keys in the tree or on error.
 */
extern bool StrataFileIndexFloor(uint32 start_blk, uint32 root_blk,
								 int key_size,
								 const uint8 *search_key,
								 StrataFileIndexReadBlockFn read_fn,
								 void *read_arg,
								 uint8 *result_key,
								 uint64 *result_value);

#endif							/* STRATA_FILE_INDEX_H */
