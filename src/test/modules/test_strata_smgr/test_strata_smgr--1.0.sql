/* src/test/modules/test_strata_smgr/test_strata_smgr--1.0.sql */

\echo Use "CREATE EXTENSION test_strata_smgr" to load this file. \quit

-- Is strata enabled and initialized?
CREATE FUNCTION strata_is_enabled()
	RETURNS boolean STRICT
	AS 'MODULE_PATHNAME', 'test_strata_is_enabled' LANGUAGE C;

-- Is strata WAL ingest available?
CREATE FUNCTION strata_wal_ingest_active()
	RETURNS boolean STRICT
	AS 'MODULE_PATHNAME', 'test_strata_wal_ingest_active' LANGUAGE C;

-- Trigger async WAL catch-up (must call before verification)
CREATE FUNCTION strata_wal_catch_up()
	RETURNS void STRICT
	AS 'MODULE_PATHNAME', 'test_strata_wal_catch_up' LANGUAGE C;

-- Bytes used in the active shared memory pool
CREATE FUNCTION strata_pool_bytes_used()
	RETURNS bigint STRICT
	AS 'MODULE_PATHNAME', 'test_strata_pool_bytes_used' LANGUAGE C;

-- Total capacity of the active shared memory pool
CREATE FUNCTION strata_pool_capacity()
	RETURNS bigint STRICT
	AS 'MODULE_PATHNAME', 'test_strata_pool_capacity' LANGUAGE C;

-- Current persisted LSN (WAL retention floor)
CREATE FUNCTION strata_persisted_lsn()
	RETURNS text STRICT
	AS 'MODULE_PATHNAME', 'test_strata_persisted_lsn' LANGUAGE C;

-- Check if a specific block page exists in the open in-memory layer
CREATE FUNCTION strata_open_layer_has_key(spc oid, db oid, rel oid, fork int, blkno int)
	RETURNS boolean STRICT
	AS 'MODULE_PATHNAME', 'test_strata_open_layer_has_key' LANGUAGE C;

-- Get nblocks from StrataRelSizeKey in the open layer (-1 if not found)
CREATE FUNCTION strata_open_layer_relsize(spc oid, db oid, rel oid, fork int)
	RETURNS integer STRICT
	AS 'MODULE_PATHNAME', 'test_strata_open_layer_relsize' LANGUAGE C;

-- Get page info from the open layer: (found, data_len, will_init)
CREATE FUNCTION strata_open_layer_page_info(
	spc oid, db oid, rel oid, fork int, blkno int,
	OUT found boolean, OUT data_len integer, OUT will_init boolean)
	AS 'MODULE_PATHNAME', 'test_strata_open_layer_page_info' LANGUAGE C STRICT;

-- Count versions stored for a block key in the open layer
CREATE FUNCTION strata_version_count(spc oid, db oid, rel oid, fork int, blkno int)
	RETURNS integer STRICT
	AS 'MODULE_PATHNAME', 'test_strata_version_count' LANGUAGE C;

-- Get info about a specific version by index (0=oldest)
CREATE FUNCTION strata_version_info(
	spc oid, db oid, rel oid, fork int, blkno int, version_idx int,
	OUT found boolean, OUT lsn text, OUT data_len integer, OUT will_init boolean)
	AS 'MODULE_PATHNAME', 'test_strata_version_info' LANGUAGE C STRICT;

-- Read a full page image from the layer and parse it
-- Only works for FPI entries (data_len = 8192)
CREATE FUNCTION strata_read_page_from_layer(
	spc oid, db oid, rel oid, fork int, blkno int, version_idx int,
	OUT valid boolean, OUT page_lsn text, OUT pd_lower int, OUT pd_upper int, OUT tuple_count int)
	AS 'MODULE_PATHNAME', 'test_strata_read_page_from_layer' LANGUAGE C STRICT;

-- Manually flush the in-memory layer to a delta layer file on disk
CREATE FUNCTION strata_manual_flush()
	RETURNS integer STRICT
	AS 'MODULE_PATHNAME', 'test_strata_manual_flush' LANGUAGE C;

-- Number of on-disk layers registered in the layer map
CREATE FUNCTION strata_ondisk_layer_count()
	RETURNS integer STRICT
	AS 'MODULE_PATHNAME', 'test_strata_ondisk_layer_count' LANGUAGE C;

-- Verify relation: compare ALL pages between strata layers and md.c byte-for-byte.
-- Returns (total_blocks, matching, mismatched, strata_missing, strata_nblocks, md_nblocks).
CREATE FUNCTION strata_verify_relation(spc oid, db oid, rel oid, fork int,
	OUT total_blocks int, OUT matching int, OUT mismatched int,
	OUT strata_missing int, OUT strata_nblocks int, OUT md_nblocks int)
	AS 'MODULE_PATHNAME', 'test_strata_verify_relation' LANGUAGE C STRICT;

-- Count total versions of a block across ALL layers (in-memory + on-disk).
CREATE FUNCTION strata_total_versions(spc oid, db oid, rel oid, fork int, blkno int)
	RETURNS integer STRICT
	AS 'MODULE_PATHNAME', 'test_strata_total_versions' LANGUAGE C;

-- Reconstruct a page from strata layers only (no md.c fallback).
-- Returns (valid, page_lsn, pd_lower, pd_upper, tuple_count).
CREATE FUNCTION strata_reconstruct_page(spc oid, db oid, rel oid, fork int, blkno int,
	OUT valid boolean, OUT page_lsn text, OUT pd_lower int, OUT pd_upper int, OUT tuple_count int)
	AS 'MODULE_PATHNAME', 'test_strata_reconstruct_page' LANGUAGE C STRICT;

-- Read raw (unmasked) page header fields from strata-reconstructed page.
-- Returns pd_prune_xid and PD_ALL_VISIBLE flag without masking.
CREATE FUNCTION strata_raw_page_header(spc oid, db oid, rel oid, fork int, blkno int,
	OUT valid boolean, OUT pd_prune_xid xid, OUT pd_all_visible boolean)
	AS 'MODULE_PATHNAME', 'test_strata_raw_page_header' LANGUAGE C STRICT;

-- Read raw tuple ctid and moved-partitions flag from strata-reconstructed page.
CREATE FUNCTION strata_raw_tuple_ctid(spc oid, db oid, rel oid, fork int, blkno int, offnum int,
	OUT valid boolean, OUT ctid_block int, OUT ctid_offset int, OUT moved_partitions boolean)
	AS 'MODULE_PATHNAME', 'test_strata_raw_tuple_ctid' LANGUAGE C STRICT;

-- Phase 3: CLOG verification

-- Get CLOG transaction status from strata-reconstructed CLOG page.
-- Returns 'committed', 'aborted', 'in_progress', 'sub_committed', or 'not_found'.
CREATE FUNCTION strata_clog_xid_status(xid xid)
	RETURNS text STRICT
	AS 'MODULE_PATHNAME', 'test_strata_clog_xid_status' LANGUAGE C;

-- Compare strata-reconstructed CLOG page against PG's pg_xact file.
CREATE FUNCTION strata_verify_clog_page(pageno bigint,
	OUT valid boolean, OUT matching_bytes integer, OUT mismatched_bytes integer)
	AS 'MODULE_PATHNAME', 'test_strata_verify_clog_page' LANGUAGE C STRICT;

-- Phase 3: Checkpoint verification
CREATE FUNCTION strata_verify_checkpoint(
	OUT valid boolean, OUT redo_lsn text, OUT next_oid bigint, OUT next_xid text)
	AS 'MODULE_PATHNAME', 'test_strata_verify_checkpoint' LANGUAGE C STRICT;

-- Phase 3: Relmap verification
CREATE FUNCTION strata_verify_relmap(spc oid, db oid,
	OUT valid boolean, OUT nbytes integer, OUT matches_pg boolean)
	AS 'MODULE_PATHNAME', 'test_strata_verify_relmap' LANGUAGE C STRICT;

-- Phase 3: DbDir delta count in open layer
CREATE FUNCTION strata_dbdir_delta_count()
	RETURNS integer STRICT
	AS 'MODULE_PATHNAME', 'test_strata_dbdir_delta_count' LANGUAGE C;

-- Phase 3b: Multixact byte-for-byte verification

-- Compare multixact offset SLRU page against pg_multixact/offsets/ file.
CREATE FUNCTION strata_verify_mx_offset_page(pageno bigint,
	OUT valid boolean, OUT matching_bytes integer, OUT mismatched_bytes integer)
	AS 'MODULE_PATHNAME', 'test_strata_verify_mx_offset_page' LANGUAGE C STRICT;

-- Compare multixact member SLRU page against pg_multixact/members/ file.
CREATE FUNCTION strata_verify_mx_member_page(pageno bigint,
	OUT valid boolean, OUT matching_bytes integer, OUT mismatched_bytes integer)
	AS 'MODULE_PATHNAME', 'test_strata_verify_mx_member_page' LANGUAGE C STRICT;

-- Phase 3b: Two-phase commit verification

-- Count TwoPhaseDir deltas in the open in-memory layer.
CREATE FUNCTION strata_twophase_dir_count()
	RETURNS integer STRICT
	AS 'MODULE_PATHNAME', 'test_strata_twophase_dir_count' LANGUAGE C;

-- Check if a prepared transaction state exists in strata layers.
CREATE FUNCTION strata_twophase_file_exists(xid xid)
	RETURNS boolean STRICT
	AS 'MODULE_PATHNAME', 'test_strata_twophase_file_exists' LANGUAGE C;

-- Phase 3b: Replication origin verification

-- Get replication origin remote_lsn from strata layers.
CREATE FUNCTION strata_replorigin_lsn(origin_id integer)
	RETURNS text STRICT
	AS 'MODULE_PATHNAME', 'test_strata_replorigin_lsn' LANGUAGE C;

-- Bug fix verification: inject a relsize entry at a specific LSN.
CREATE FUNCTION strata_inject_relsize(spc oid, db oid, rel oid, fork int,
	nblocks int, lsn text)
	RETURNS void STRICT
	AS 'MODULE_PATHNAME', 'test_strata_inject_relsize' LANGUAGE C;

-- Bug fix verification: reconstruct relsize from ALL layers (in-memory + disk).
CREATE FUNCTION strata_reconstruct_nblocks(spc oid, db oid, rel oid, fork int)
	RETURNS integer STRICT
	AS 'MODULE_PATHNAME', 'test_strata_reconstruct_nblocks' LANGUAGE C;

-- Pre-Phase 4: Time Travel mode test functions (G1-G5 gap fixes)

-- G3: Check relation existence in Time Travel mode via smgrexists.
-- Sets TT mode at the given LSN, calls smgrexists, resets TT mode.
CREATE FUNCTION strata_tt_exists(spc oid, db oid, rel oid, fork int, lsn text)
	RETURNS boolean STRICT
	AS 'MODULE_PATHNAME', 'test_strata_tt_exists' LANGUAGE C;

-- G4: Read a page in Time Travel mode via smgrreadv.
-- Sets TT mode, reads the page from layers at the target LSN, resets.
CREATE FUNCTION strata_tt_read_page(spc oid, db oid, rel oid, fork int,
	blkno int, lsn text,
	OUT valid boolean, OUT page_lsn text, OUT pd_lower int,
	OUT pd_upper int, OUT tuple_count int)
	AS 'MODULE_PATHNAME', 'test_strata_tt_read_page' LANGUAGE C STRICT;

-- G1: Get CLOG transaction status from strata at a specific historical LSN.
-- Reconstructs the CLOG page at the given LSN (not current WAL position).
CREATE FUNCTION strata_tt_clog_status(xid xid, lsn text)
	RETURNS text STRICT
	AS 'MODULE_PATHNAME', 'test_strata_tt_clog_status' LANGUAGE C;

-- G2: Read checkpoint from strata layers at a specific LSN.
-- Calls StrataReadCheckpointAtLsn (the function used by the G2 hook).
CREATE FUNCTION strata_tt_checkpoint(lsn text,
	OUT valid boolean, OUT redo_lsn text, OUT next_oid bigint, OUT next_xid text)
	AS 'MODULE_PATHNAME', 'test_strata_tt_checkpoint' LANGUAGE C STRICT;

-- G2: Read relmap from strata layers at a specific LSN and compare to disk.
-- Calls StrataReadRelMapAtLsn (the function used by the G2 relmap hook).
CREATE FUNCTION strata_tt_relmap(spc oid, db oid, lsn text,
	OUT valid boolean, OUT nbytes int, OUT matches_pg boolean)
	AS 'MODULE_PATHNAME', 'test_strata_tt_relmap' LANGUAGE C STRICT;

-- Phase 4: Timestamp-to-LSN index functions

-- Count entries in the ts-lsn index (for diagnostics).
CREATE FUNCTION strata_ts_lsn_count()
	RETURNS integer STRICT
	AS 'MODULE_PATHNAME', 'test_strata_ts_lsn_count' LANGUAGE C;

-- Resolve a timestamp to a commit LSN via the ts-lsn index.
-- Returns the LSN as text, or NULL if no commit found.
CREATE FUNCTION strata_ts_lsn_lookup(target timestamptz)
	RETURNS text
	AS 'MODULE_PATHNAME', 'test_strata_ts_lsn_lookup' LANGUAGE C STRICT;

-- Alias for strata_manual_flush used by Phase 4 tests.
CREATE FUNCTION strata_flush()
	RETURNS integer STRICT
	AS 'MODULE_PATHNAME', 'test_strata_manual_flush' LANGUAGE C;

-- Compact all L0 + L1 into new L1 files.
CREATE FUNCTION strata_compact()
	RETURNS integer STRICT
	AS 'MODULE_PATHNAME', 'test_strata_compact' LANGUAGE C;

-- Return L0 layer count.
CREATE FUNCTION strata_l0_count()
	RETURNS integer STRICT
	AS 'MODULE_PATHNAME', 'test_strata_l0_count' LANGUAGE C;

-- Return L1 layer count.
CREATE FUNCTION strata_l1_count()
	RETURNS integer STRICT
	AS 'MODULE_PATHNAME', 'test_strata_l1_count' LANGUAGE C;

-- Per-file layer metadata: opens each on-disk layer, reads its summary,
-- returns (level, filename, num_entries, num_keys, key_start, key_end,
-- lsn_start, lsn_end, file_size).
CREATE FUNCTION strata_layer_info(
	OUT level text, OUT filename text,
	OUT num_entries int, OUT num_keys int,
	OUT key_start text, OUT key_end text,
	OUT lsn_start text, OUT lsn_end text,
	OUT file_size bigint)
	RETURNS SETOF record
	AS 'MODULE_PATHNAME', 'test_strata_layer_info' LANGUAGE C STRICT;

-- Return the current tslsn_max_xid visible in this backend.  Used by
-- regression tests to verify cross-process visibility: the ingest
-- worker accumulates the value, and every backend must observe the
-- worker's running total via shared memory.
CREATE FUNCTION strata_tslsn_get_max_xid()
	RETURNS bigint STRICT
	AS 'MODULE_PATHNAME', 'test_strata_tslsn_get_max_xid' LANGUAGE C;

-- Return next_xid from the ts-lsn index for a given timestamp.
-- Companion to strata_ts_lsn_lookup() which returns only the LSN.
CREATE FUNCTION strata_ts_lsn_lookup_xid(target timestamptz)
	RETURNS bigint
	AS 'MODULE_PATHNAME', 'test_strata_ts_lsn_lookup_xid' LANGUAGE C STRICT;

-- Verify that a poisoned rbtree node (versions=NULL after pool
-- exhaustion during a new-key Put) does not crash on the next Put
-- for the same key (assert builds only; uses the debug inject flag).
CREATE FUNCTION strata_memtable_poison_test()
	RETURNS boolean STRICT
	AS 'MODULE_PATHNAME', 'test_strata_memtable_poison_test' LANGUAGE C;

-- Verify that a reader's optimistic snapshot refcount increment is
-- preserved across a concurrent snapshot install on the same slot
-- (assert builds only; uses the debug inject flag).
CREATE FUNCTION strata_snapshot_stale_reader_test()
	RETURNS boolean STRICT
	AS 'MODULE_PATHNAME', 'test_strata_snapshot_stale_reader' LANGUAGE C;

-- Run read verification on one page of a relation's main fork: the
-- page is rebuilt from strata layers at its own pd_lsn and compared
-- with the buffer contents, masking non-WAL-reproducible fields.
-- With inject=true (assert builds), the reconstructed page is
-- deliberately corrupted so the mismatch path must fire.
CREATE FUNCTION strata_verify_read_page(relid oid, blkno int, inject boolean)
	RETURNS boolean STRICT
	AS 'MODULE_PATHNAME', 'test_strata_verify_read_page' LANGUAGE C;

-- Run one image generation pass, bypassing the WAL-distance gate.
-- Returns the number of image layer files created.
CREATE FUNCTION strata_image_generate()
	RETURNS integer STRICT
	AS 'MODULE_PATHNAME', 'test_strata_image_generate' LANGUAGE C;

-- Return the number of image layers registered in the layer map.
CREATE FUNCTION strata_image_count()
	RETURNS integer STRICT
	AS 'MODULE_PATHNAME', 'test_strata_image_count' LANGUAGE C;

-- Reconstruct a page at the given LSN and return a checksum over all
-- BLCKSZ bytes plus the image floor LSN the walk used (NULL when the
-- reconstruction ran on deltas alone).
CREATE FUNCTION strata_page_checksum(
	spc oid, db oid, rel oid, fork int, blkno int, lsn pg_lsn,
	OUT valid boolean, OUT checksum bigint, OUT floor_lsn pg_lsn)
	RETURNS record
	AS 'MODULE_PATHNAME', 'test_strata_page_checksum' LANGUAGE C STRICT;

-- Freeze and flush the open memtable at an explicit LSN, the way the
-- database-copy ingest path rotates pools mid-record.  Returns the
-- number of entries flushed, or 0 when the freeze would cover no WAL.
CREATE FUNCTION strata_flush_at_lsn(lsn pg_lsn)
	RETURNS integer STRICT
	AS 'MODULE_PATHNAME', 'test_strata_flush_at_lsn' LANGUAGE C;
