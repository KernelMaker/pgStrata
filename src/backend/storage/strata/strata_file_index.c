/*-------------------------------------------------------------------------
 *
 * strata_file_index.c
 *	  On-disk B-tree for Strata layer file indexes.
 *
 *	  A bulk-built, read-only B-tree stored in 8KB pages.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_file_index.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "port/pg_bswap.h"
#include "storage/strata/strata_file_index.h"

/* ----------------------------------------------------------------
 *	5-byte value encoding
 * ----------------------------------------------------------------
 */

/* Encode a uint64 as 5-byte big-endian value */
static inline void
value_encode(uint64 v, uint8 *buf)
{
	buf[0] = (uint8) (v >> 32);
	buf[1] = (uint8) (v >> 24);
	buf[2] = (uint8) (v >> 16);
	buf[3] = (uint8) (v >> 8);
	buf[4] = (uint8) v;
}

/* Encode a block number as 5-byte value with high bit set */
static inline void
value_encode_blknum(uint32 blknum, uint8 *buf)
{
	buf[0] = 0x80;
	buf[1] = (uint8) (blknum >> 24);
	buf[2] = (uint8) (blknum >> 16);
	buf[3] = (uint8) (blknum >> 8);
	buf[4] = (uint8) blknum;
}

/* Decode 5-byte big-endian value to uint64 */
static inline uint64
value_decode(const uint8 *buf)
{
	return ((uint64) buf[0] << 32) |
		   ((uint64) buf[1] << 24) |
		   ((uint64) buf[2] << 16) |
		   ((uint64) buf[3] << 8) |
		   (uint64) buf[4];
}

/* Decode a block number from 5-byte value */
static inline uint32
value_decode_blknum(const uint8 *buf)
{
	Assert(buf[0] == 0x80);
	return ((uint32) buf[1] << 24) |
		   ((uint32) buf[2] << 16) |
		   ((uint32) buf[3] << 8) |
		   (uint32) buf[4];
}

/* ----------------------------------------------------------------
 *	On-disk node parsing
 * ----------------------------------------------------------------
 */

typedef struct OnDiskNode
{
	uint16		num_children;
	uint8		level;
	uint8		prefix_len;
	uint8		suffix_len;
	const uint8 *prefix;
	const uint8 *keys;
	const uint8 *values;
} OnDiskNode;

static bool
node_deparse(const uint8 *buf, OnDiskNode *node)
{
	uint16		tmp16;
	int			off;
	int			total_size;

	memcpy(&tmp16, buf, 2);
	node->num_children = pg_ntoh16(tmp16);
	node->level = buf[2];
	node->prefix_len = buf[3];
	node->suffix_len = buf[4];

	off = STRATA_FILE_INDEX_HDR_SIZE;

	/* Validate that node contents fit within BLCKSZ */
	total_size = STRATA_FILE_INDEX_HDR_SIZE + node->prefix_len +
				 (int) node->num_children * (node->suffix_len + STRATA_FILE_INDEX_VALUE_SZ);
	if (total_size > BLCKSZ)
	{
		elog(WARNING, "strata btree: corrupt node: computed size %d exceeds BLCKSZ",
			 total_size);
		node->num_children = 0;
		return false;
	}

	node->prefix = &buf[off];
	off += node->prefix_len;

	node->keys = &buf[off];
	off += (int) node->num_children * node->suffix_len;

	node->values = &buf[off];
	return true;
}

/*
 * Binary search within a node. Reconstructs full keys from prefix + suffix.
 *
 * Returns the index of the matching key, or -(insertion_point) - 1 if not found
 * (same convention as C bsearch, but returning the insertion point).
 *
 * Actually, returns the index if found (sets *found = true), or the insertion
 * point if not found (sets *found = false).
 */
static int
node_binary_search(const OnDiskNode *node, const uint8 *search_key,
				   int key_size, uint8 *keybuf, bool *found)
{
	int			low = 0;
	int			high = node->num_children;

	/* Pre-fill keybuf with prefix */
	memcpy(keybuf, node->prefix, node->prefix_len);

	while (low < high)
	{
		int			mid = low + (high - low) / 2;
		int			key_off = mid * node->suffix_len;
		int			cmp;

		/* Reconstruct the full key: prefix + suffix */
		memcpy(&keybuf[node->prefix_len],
			   &node->keys[key_off],
			   node->suffix_len);

		cmp = memcmp(keybuf, search_key, key_size);

		if (cmp < 0)
			low = mid + 1;
		else if (cmp > 0)
			high = mid;
		else
		{
			*found = true;
			return mid;
		}
	}

	*found = false;
	return low;
}

/* ----------------------------------------------------------------
 *	Builder
 * ----------------------------------------------------------------
 */

typedef struct BuildNode
{
	uint16		num_children;
	uint8		level;
	int			prefix_len;
	int			suffix_len;
	uint8	   *prefix;			/* allocated, prefix_len bytes */
	uint8	   *keys;			/* allocated, num_children * suffix_len bytes */
	uint8	   *values;			/* allocated, num_children * VALUE_SZ bytes */
	int			size;			/* current physical size */
} BuildNode;

/*
 * Buffered page: stored during build, written during Finish.
 *
 * B-tree pages cannot be written during Put because the values section
 * of the delta layer file is still being written at that point.
 */
typedef struct BufferedPage
{
	char		data[BLCKSZ];
} BufferedPage;

struct StrataFileIndexBuilder
{
	int			key_size;
	StrataFileIndexWriteBlockFn write_fn;
	void	   *write_arg;

	BuildNode **stack;
	int			stack_size;
	int			stack_alloc;

	uint8	   *last_key;		/* key_size bytes, or NULL */

	/* Buffered pages: written during Finish, not during Put */
	BufferedPage *buffered_pages;
	int			num_buffered;
	int			max_buffered;
};

static BuildNode *
buildnode_create(uint8 level)
{
	BuildNode  *node = palloc0(sizeof(BuildNode));

	node->level = level;
	node->prefix = NULL;
	node->prefix_len = 0;
	node->suffix_len = 0;
	node->keys = palloc(BLCKSZ);
	node->values = palloc(BLCKSZ);
	node->size = STRATA_FILE_INDEX_HDR_SIZE;
	return node;
}

static void
buildnode_free(BuildNode *node)
{
	if (node->prefix)
		pfree(node->prefix);
	pfree(node->keys);
	pfree(node->values);
	pfree(node);
}

/*
 * Try to push a key-value pair onto this node.
 * Returns true on success, false if full or prefix mismatch.
 */
static bool
buildnode_push(BuildNode *node, const uint8 *key, int key_size,
			   const uint8 *value_bytes)
{
	int			suffix_start;

	if (node->num_children > 0)
	{
		/* Check prefix compatibility */
		if (node->prefix_len > 0 &&
			memcmp(key, node->prefix, node->prefix_len) != 0)
			return false;
		suffix_start = node->prefix_len;
	}
	else
	{
		/* First entry: suffix is the entire key */
		node->suffix_len = key_size;
		suffix_start = 0;
	}

	/* Check space */
	if (node->size + node->suffix_len + STRATA_FILE_INDEX_VALUE_SZ >= BLCKSZ)
		return false;

	/* Append suffix */
	{
		int			off = node->num_children * node->suffix_len;

		memcpy(&node->keys[off], &key[suffix_start], node->suffix_len);
	}

	/* Append value */
	{
		int			off = node->num_children * STRATA_FILE_INDEX_VALUE_SZ;

		memcpy(&node->values[off], value_bytes, STRATA_FILE_INDEX_VALUE_SZ);
	}

	node->num_children++;
	node->size += node->suffix_len + STRATA_FILE_INDEX_VALUE_SZ;

	return true;
}

/*
 * Compress the node by extracting common prefix from all keys.
 * Returns true if compression reduced size, false if nothing to compress.
 */
static bool
buildnode_compress(BuildNode *node)
{
	int			new_prefix_len;
	const uint8 *first_suffix;
	const uint8 *last_suffix;
	int			i;
	uint8	   *new_keys;
	int			new_keys_off;
	int			old_off;

	if (node->num_children <= 1 || node->suffix_len == 0)
		return false;

	first_suffix = node->keys;
	last_suffix = &node->keys[(node->num_children - 1) * node->suffix_len];

	/* Find common prefix among suffixes */
	new_prefix_len = 0;
	while (new_prefix_len < node->suffix_len &&
		   first_suffix[new_prefix_len] == last_suffix[new_prefix_len])
		new_prefix_len++;

	if (new_prefix_len == 0)
		return false;

	/* Extend prefix */
	{
		int			old_prefix_len = node->prefix_len;
		uint8	   *new_prefix = palloc(old_prefix_len + new_prefix_len);

		if (node->prefix)
		{
			memcpy(new_prefix, node->prefix, old_prefix_len);
			pfree(node->prefix);
		}
		memcpy(&new_prefix[old_prefix_len], first_suffix, new_prefix_len);
		node->prefix = new_prefix;
		node->prefix_len = old_prefix_len + new_prefix_len;
	}

	/* Rewrite keys without the common prefix */
	new_keys = palloc(BLCKSZ);
	new_keys_off = 0;
	old_off = 0;
	for (i = 0; i < node->num_children; i++)
	{
		memcpy(&new_keys[new_keys_off],
			   &node->keys[old_off + new_prefix_len],
			   node->suffix_len - new_prefix_len);
		new_keys_off += node->suffix_len - new_prefix_len;
		old_off += node->suffix_len;
	}
	pfree(node->keys);
	node->keys = new_keys;

	/* Update size accounting */
	node->size -= new_prefix_len * node->num_children;
	node->size += new_prefix_len;	/* prefix stored once */
	node->suffix_len -= new_prefix_len;

	return true;
}

/*
 * Serialize a BuildNode into a BLCKSZ page buffer.
 */
static void
buildnode_pack(const BuildNode *node, uint8 *buf)
{
	uint16		tmp16;
	int			off = 0;

	memset(buf, 0, BLCKSZ);

	tmp16 = pg_hton16(node->num_children);
	memcpy(&buf[off], &tmp16, 2);
	off += 2;

	buf[off++] = node->level;
	buf[off++] = (uint8) node->prefix_len;
	buf[off++] = (uint8) node->suffix_len;

	if (node->prefix_len > 0)
	{
		memcpy(&buf[off], node->prefix, node->prefix_len);
		off += node->prefix_len;
	}

	memcpy(&buf[off], node->keys,
		   node->num_children * node->suffix_len);
	off += node->num_children * node->suffix_len;

	memcpy(&buf[off], node->values,
		   node->num_children * STRATA_FILE_INDEX_VALUE_SZ);
}

/*
 * Get the first full key from a BuildNode.
 */
static void
buildnode_first_key(const BuildNode *node, int key_size, uint8 *key)
{
	memset(key, 0, key_size);
	if (node->prefix_len > 0)
		memcpy(key, node->prefix, node->prefix_len);
	memcpy(&key[node->prefix_len], node->keys, node->suffix_len);
}

/* Forward declaration */
static int	builder_append_internal(StrataFileIndexBuilder *builder,
									const uint8 *key, const uint8 *value_bytes);
static int	builder_flush_node(StrataFileIndexBuilder *builder);

StrataFileIndexBuilder *
StrataFileIndexBuilderCreate(int key_size,
							 StrataFileIndexWriteBlockFn write_fn,
							 void *write_arg)
{
	StrataFileIndexBuilder *builder = palloc0(sizeof(StrataFileIndexBuilder));

	builder->key_size = key_size;
	builder->write_fn = write_fn;
	builder->write_arg = write_arg;

	builder->stack_alloc = 8;
	builder->stack = palloc(sizeof(BuildNode *) * builder->stack_alloc);
	builder->stack[0] = buildnode_create(0);	/* leaf level */
	builder->stack_size = 1;

	builder->last_key = NULL;

	builder->max_buffered = 32;
	builder->buffered_pages = palloc(sizeof(BufferedPage) * builder->max_buffered);
	builder->num_buffered = 0;

	return builder;
}

int
StrataFileIndexBuilderAppend(StrataFileIndexBuilder *builder,
							 const uint8 *key, uint64 value)
{
	uint8		value_bytes[STRATA_FILE_INDEX_VALUE_SZ];

	if (value > STRATA_FILE_INDEX_MAX_VALUE)
	{
		elog(WARNING, "strata btree: value %llu exceeds maximum",
			 (unsigned long long) value);
		return -1;
	}

	/* Verify sorted order */
	if (builder->last_key != NULL)
	{
		if (memcmp(key, builder->last_key, builder->key_size) <= 0)
		{
			elog(WARNING, "strata btree: unsorted input");
			return -1;
		}
	}
	else
	{
		builder->last_key = palloc(builder->key_size);
	}
	memcpy(builder->last_key, key, builder->key_size);

	value_encode(value, value_bytes);
	return builder_append_internal(builder, key, value_bytes);
}

static int
builder_append_internal(StrataFileIndexBuilder *builder,
						const uint8 *key, const uint8 *value_bytes)
{
	BuildNode  *last = builder->stack[builder->stack_size - 1];
	uint8		level = last->level;

	/* Try to append to current node */
	if (buildnode_push(last, key, builder->key_size, value_bytes))
		return 0;

	/* Try prefix compression to make room */
	if (buildnode_compress(last))
	{
		if (buildnode_push(last, key, builder->key_size, value_bytes))
			return 0;
	}

	/* Node is full; flush it and create a new one */
	if (builder_flush_node(builder) != 0)
		return -1;

	/* Create new node at same level */
	{
		BuildNode  *newnode = buildnode_create(level);

		if (!buildnode_push(newnode, key, builder->key_size, value_bytes))
		{
			elog(WARNING, "strata btree: failed to push to new node");
			buildnode_free(newnode);
			return -1;
		}

		/* Push onto stack */
		if (builder->stack_size >= builder->stack_alloc)
		{
			builder->stack_alloc *= 2;
			builder->stack = repalloc(builder->stack,
									  sizeof(BuildNode *) * builder->stack_alloc);
		}
		builder->stack[builder->stack_size++] = newnode;
	}

	return 0;
}

/*
 * Flush the bottom-most node to disk and add a downlink in the parent.
 */
static int
builder_flush_node(StrataFileIndexBuilder *builder)
{
	BuildNode  *last;
	uint8		page_buf[BLCKSZ];
	uint32		blknum;
	uint8	   *downlink_key;
	uint8		downlink_value[STRATA_FILE_INDEX_VALUE_SZ];
	uint8		flushed_level;

	last = builder->stack[builder->stack_size - 1];
	builder->stack_size--;
	flushed_level = last->level;

	/* Compress before packing */
	buildnode_compress(last);

	/* Pack and buffer (don't write yet; values section still growing) */
	buildnode_pack(last, page_buf);

	if (builder->num_buffered >= builder->max_buffered)
	{
		builder->max_buffered *= 2;
		builder->buffered_pages = repalloc(builder->buffered_pages,
										   sizeof(BufferedPage) * builder->max_buffered);
	}
	memcpy(builder->buffered_pages[builder->num_buffered].data, page_buf, BLCKSZ);
	blknum = builder->num_buffered;
	builder->num_buffered++;

	/* Get first key for the downlink */
	downlink_key = palloc(builder->key_size);
	buildnode_first_key(last, builder->key_size, downlink_key);

	buildnode_free(last);

	/*
	 * If the stack is now empty, we just flushed what was the root.
	 * Create a new root at a higher level.
	 */
	if (builder->stack_size == 0)
	{
		BuildNode  *new_root = buildnode_create(flushed_level + 1);

		builder->stack[0] = new_root;
		builder->stack_size = 1;
	}

	/* Insert downlink into parent (current bottom of stack) */
	value_encode_blknum(blknum, downlink_value);

	{
		int			ret = builder_append_internal(builder, downlink_key, downlink_value);

		pfree(downlink_key);
		return ret;
	}
}

uint32
StrataFileIndexBuilderFinish(StrataFileIndexBuilder *builder)
{
	uint32		root_blknum;
	uint8		page_buf[BLCKSZ];

	/* Flush all levels except the root */
	while (builder->stack_size > 1)
	{
		if (builder_flush_node(builder) != 0)
			elog(ERROR, "strata btree: flush_node failed during finish");
	}

	/* Pack the root and buffer it too */
	{
		BuildNode  *root = builder->stack[0];

		buildnode_compress(root);
		buildnode_pack(root, page_buf);

		if (builder->num_buffered >= builder->max_buffered)
		{
			builder->max_buffered *= 2;
			builder->buffered_pages = repalloc(builder->buffered_pages,
											   sizeof(BufferedPage) * builder->max_buffered);
		}
		memcpy(builder->buffered_pages[builder->num_buffered].data, page_buf, BLCKSZ);
		root_blknum = builder->num_buffered;
		builder->num_buffered++;

		buildnode_free(root);
	}

	/*
	 * Now write ALL buffered pages via the write callback.
	 * This is safe because we're called from StrataDeltaLayerWriterFinish
	 * after the values section is complete and padded.
	 */
	{
		int		i;

		for (i = 0; i < builder->num_buffered; i++)
		{
			uint32	written_blk = builder->write_fn(builder->buffered_pages[i].data,
													builder->write_arg);
			/* Verify the write callback returns sequential block numbers */
			if (written_blk != (uint32) i)
				elog(ERROR, "strata file index: write callback returned block %u, expected %u",
					 written_blk, (uint32) i);
		}
	}

	/* Clean up builder */
	if (builder->last_key)
		pfree(builder->last_key);
	pfree(builder->buffered_pages);
	pfree(builder->stack);
	pfree(builder);

	return root_blknum;
}

/*
 * StrataFileIndexBuilderAbort
 *		Free builder resources without writing anything.
 */
void
StrataFileIndexBuilderAbort(StrataFileIndexBuilder *builder)
{
	int		i;

	if (builder == NULL)
		return;

	for (i = 0; i < builder->stack_size; i++)
	{
		if (builder->stack[i])
		{
			if (builder->stack[i]->keys)
				pfree(builder->stack[i]->keys);
			if (builder->stack[i]->values)
				pfree(builder->stack[i]->values);
			pfree(builder->stack[i]);
		}
	}
	if (builder->last_key)
		pfree(builder->last_key);
	if (builder->buffered_pages)
		pfree(builder->buffered_pages);
	pfree(builder->stack);
	pfree(builder);
}

/* ----------------------------------------------------------------
 *	Reader: search
 * ----------------------------------------------------------------
 */

bool
StrataFileIndexSearch(uint32 start_blk, uint32 root_blk,
					  int key_size,
					  const uint8 *search_key,
					  StrataFileIndexReadBlockFn read_fn,
					  void *read_arg,
					  uint64 *result_value)
{
	uint8		page_buf[BLCKSZ];
	uint8	   *keybuf;
	uint32		current_blk = root_blk;

	keybuf = palloc(key_size);

	for (;;)
	{
		OnDiskNode	node;
		bool		found;
		int			idx;

		if (read_fn(start_blk + current_blk, (char *) page_buf, read_arg) != 0)
		{
			pfree(keybuf);
			return false;
		}

		if (!node_deparse(page_buf, &node))
		{
			pfree(keybuf);
			return false;
		}

		if (node.num_children == 0)
		{
			pfree(keybuf);
			return false;
		}

		idx = node_binary_search(&node, search_key, key_size, keybuf, &found);

		if (node.level == 0)
		{
			/* Leaf node */
			if (found)
			{
				*result_value = value_decode(&node.values[idx * STRATA_FILE_INDEX_VALUE_SZ]);
				pfree(keybuf);
				return true;
			}
			pfree(keybuf);
			return false;
		}
		else
		{
			/* Internal node: follow the child pointer */
			if (!found && idx > 0)
				idx--;			/* go to the previous entry for internal nodes */

			current_blk = value_decode_blknum(&node.values[idx * STRATA_FILE_INDEX_VALUE_SZ]);
		}
	}
}

/* ----------------------------------------------------------------
 *	Reader: forward scan (visit)
 * ----------------------------------------------------------------
 */

/*
 * Stack entry for iterative tree traversal.
 */
typedef struct VisitStackEntry
{
	uint32		blknum;
	int			next_idx;		/* -1 means: do binary search first */
} VisitStackEntry;

bool
StrataFileIndexVisit(uint32 start_blk, uint32 root_blk,
					 int key_size,
					 const uint8 *search_key,
					 StrataFileIndexReadBlockFn read_fn,
					 void *read_arg,
					 StrataFileIndexVisitorFn visitor,
					 void *visitor_arg)
{
	uint8		page_buf[BLCKSZ];
	uint8	   *keybuf;
	VisitStackEntry stack[64];	/* max tree depth */
	int			stack_top = 0;

	keybuf = palloc(key_size);

	/* Start at the root */
	stack[0].blknum = root_blk;
	stack[0].next_idx = -1;		/* means: search for start position */
	stack_top = 1;

	while (stack_top > 0)
	{
		VisitStackEntry *entry = &stack[stack_top - 1];
		OnDiskNode	node;
		int			idx;

		if (read_fn(start_blk + entry->blknum, (char *) page_buf, read_arg) != 0)
		{
			pfree(keybuf);
			return false;
		}

		if (!node_deparse(page_buf, &node))
		{
			pfree(keybuf);
			return false;
		}

		if (node.num_children == 0)
		{
			stack_top--;
			continue;
		}

		/* Determine starting index */
		if (entry->next_idx < 0)
		{
			bool		found;

			idx = node_binary_search(&node, search_key, key_size, keybuf, &found);

			if (node.level > 0 && !found && idx > 0)
				idx--;			/* internal: go to previous entry */
		}
		else
		{
			idx = entry->next_idx;
		}

		/* Iterate through entries starting at idx */
		while (idx < node.num_children)
		{
			int			key_off = idx * node.suffix_len;

			/* Reconstruct full key */
			memcpy(keybuf, node.prefix, node.prefix_len);
			memcpy(&keybuf[node.prefix_len],
				   &node.keys[key_off],
				   node.suffix_len);

			if (node.level == 0)
			{
				/* Leaf: visit this entry */
				uint64		val = value_decode(&node.values[idx * STRATA_FILE_INDEX_VALUE_SZ]);

				if (!visitor(keybuf, val, visitor_arg))
				{
					pfree(keybuf);
					return false;	/* visitor stopped */
				}
				idx++;
			}
			else
			{
				/* Internal: descend into child */
				uint32		child_blk = value_decode_blknum(
					&node.values[idx * STRATA_FILE_INDEX_VALUE_SZ]);

				/* Save resume point in current node */
				entry->next_idx = idx + 1;

				/* Push child onto stack */
				if (stack_top >= 64)
				{
					elog(WARNING, "strata btree visit: tree depth exceeds maximum of 64");
					pfree(keybuf);
					return false;
				}
				stack[stack_top].blknum = child_blk;
				stack[stack_top].next_idx = -1; /* search from start_key */
				stack_top++;
				break;			/* process child next */
			}
		}

		/* If we finished all entries in this node, pop it */
		if (idx >= node.num_children)
			stack_top--;
	}

	pfree(keybuf);
	return true;				/* visited everything */
}

/* ----------------------------------------------------------------
 *	Reader: floor search (predecessor)
 * ----------------------------------------------------------------
 */

/*
 * Floor search: find the largest key <= search_key.
 *
 * Phase 1: Navigate from root to leaf, tracking the descent path.
 * Phase 2: At the leaf, find the rightmost entry <= search_key.
 *          If the leaf has no such entry (idx == 0), backtrack up
 *          the stack to find the rightmost entry of the previous leaf.
 */
bool
StrataFileIndexFloor(uint32 start_blk, uint32 root_blk,
					 int key_size,
					 const uint8 *search_key,
					 StrataFileIndexReadBlockFn read_fn,
					 void *read_arg,
					 uint8 *result_key,
					 uint64 *result_value)
{
	uint8		page_buf[BLCKSZ];
	uint8	   *keybuf;
	uint32		current_blk = root_blk;

	/* Stack tracks the descent path for backtracking */
	struct
	{
		uint32		blknum;
		int			child_idx;	/* the child index we descended into */
	}			stack[64];
	int			depth = 0;

	keybuf = palloc(key_size);

	/* Phase 1: Navigate from root to leaf */
	for (;;)
	{
		OnDiskNode	node;
		bool		found;
		int			idx;

		if (read_fn(start_blk + current_blk, (char *) page_buf, read_arg) != 0)
		{
			pfree(keybuf);
			return false;
		}

		if (!node_deparse(page_buf, &node) || node.num_children == 0)
		{
			pfree(keybuf);
			return false;
		}

		idx = node_binary_search(&node, search_key, key_size, keybuf, &found);

		if (node.level == 0)
		{
			/* Leaf node */
			if (found)
			{
				/* Exact match */
				int			key_off = idx * node.suffix_len;

				memcpy(result_key, node.prefix, node.prefix_len);
				memcpy(&result_key[node.prefix_len],
					   &node.keys[key_off], node.suffix_len);
				*result_value = value_decode(
					&node.values[idx * STRATA_FILE_INDEX_VALUE_SZ]);
				pfree(keybuf);
				return true;
			}

			if (idx > 0)
			{
				/* Floor is at idx-1 in this leaf */
				int			key_off = (idx - 1) * node.suffix_len;

				memcpy(result_key, node.prefix, node.prefix_len);
				memcpy(&result_key[node.prefix_len],
					   &node.keys[key_off], node.suffix_len);
				*result_value = value_decode(
					&node.values[(idx - 1) * STRATA_FILE_INDEX_VALUE_SZ]);
				pfree(keybuf);
				return true;
			}

			/* idx == 0: no floor in this leaf; need to backtrack */
			break;
		}
		else
		{
			/* Internal node: navigate to child */
			if (!found && idx > 0)
				idx--;

			if (depth >= 64)
			{
				pfree(keybuf);
				return false;
			}

			stack[depth].blknum = current_blk;
			stack[depth].child_idx = idx;
			depth++;

			current_blk = value_decode_blknum(
				&node.values[idx * STRATA_FILE_INDEX_VALUE_SZ]);
		}
	}

	/*
	 * Phase 2: Backtrack to find the previous leaf's rightmost entry.
	 * Walk up the stack looking for a parent where we descended into a
	 * non-leftmost child (child_idx > 0).
	 */
	while (depth > 0)
	{
		OnDiskNode	node;

		depth--;

		if (stack[depth].child_idx == 0)
			continue;			/* leftmost child; keep backtracking */

		/* Re-read the parent node */
		if (read_fn(start_blk + stack[depth].blknum, (char *) page_buf,
					read_arg) != 0)
		{
			pfree(keybuf);
			return false;
		}

		if (!node_deparse(page_buf, &node) || node.num_children == 0)
		{
			pfree(keybuf);
			return false;
		}

		/* Go to the previous sibling: child[child_idx - 1] */
		current_blk = value_decode_blknum(
			&node.values[(stack[depth].child_idx - 1) * STRATA_FILE_INDEX_VALUE_SZ]);

		/* Descend to the rightmost leaf of this subtree */
		for (;;)
		{
			if (read_fn(start_blk + current_blk, (char *) page_buf,
						read_arg) != 0)
			{
				pfree(keybuf);
				return false;
			}

			if (!node_deparse(page_buf, &node) || node.num_children == 0)
			{
				pfree(keybuf);
				return false;
			}

			if (node.level == 0)
			{
				/* Rightmost leaf: return its last entry */
				int			last = node.num_children - 1;
				int			key_off = last * node.suffix_len;

				memcpy(result_key, node.prefix, node.prefix_len);
				memcpy(&result_key[node.prefix_len],
					   &node.keys[key_off], node.suffix_len);
				*result_value = value_decode(
					&node.values[last * STRATA_FILE_INDEX_VALUE_SZ]);
				pfree(keybuf);
				return true;
			}

			/* Internal: descend to rightmost child */
			current_blk = value_decode_blknum(
				&node.values[(node.num_children - 1) * STRATA_FILE_INDEX_VALUE_SZ]);
		}
	}

	/* Exhausted the entire tree; search_key is below all entries */
	pfree(keybuf);
	return false;
}
