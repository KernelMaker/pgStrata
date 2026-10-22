-- Tests for Strata smgr backend internals (Phase 2)
--
-- These tests verify that strata internals work correctly:
-- WAL ingest, in-memory layer, relation size tracking, pool management.
--
-- NOTE: This test must run with strata_enabled=on and io_method=sync.

CREATE EXTENSION test_strata_smgr;

-- ================================================================
-- Test 1: Strata is enabled and WAL ingest hook is installed
-- ================================================================
SELECT strata_is_enabled() AS enabled;
SELECT strata_wal_ingest_active() AS wal_ingest;

-- ================================================================
-- Test 2: Pool is initialized with non-zero capacity
-- ================================================================
SELECT strata_pool_capacity() > 0 AS pool_has_capacity;
-- Pool should have some usage (RBTree struct, layer struct, etc.)
SELECT strata_pool_bytes_used() > 0 AS pool_has_initial_usage;

-- Record initial pool usage
SELECT strata_pool_bytes_used() AS initial_pool_used \gset

-- ================================================================
-- Test 3: Persisted LSN starts at 0/0 (no persisted layers yet)
-- ================================================================
SELECT strata_persisted_lsn() AS persisted_lsn;

-- ================================================================
-- Test 4: CREATE TABLE creates StrataRelSizeKey entries
-- ================================================================
CREATE TABLE strata_test (id int, val text);

-- Get the relation's physical identifiers
-- reltablespace is 0 for the default tablespace, but layer keys carry
-- the real tablespace OID from WAL block references.
SELECT COALESCE(NULLIF(c.reltablespace, 0), d.dattablespace) AS spc,
       d.oid AS db,
       c.relfilenode AS rel
FROM pg_class c, pg_database d
WHERE c.relname = 'strata_test'
  AND d.datname = current_database() \gset

-- Relation size key should exist in layers with nblocks = 0
-- (Main fork, forknum = 0)
SELECT strata_wal_catch_up();
SELECT strata_open_layer_relsize(:spc, :db, :rel, 0) >= 0 AS main_fork_tracked;
SELECT strata_open_layer_relsize(:spc, :db, :rel, 0) AS nblocks_after_create;

-- ================================================================
-- Test 5: INSERT causes page data to enter the in-memory layer
-- ================================================================

-- Record pool usage before insert
SELECT strata_pool_bytes_used() AS pre_insert_pool \gset

INSERT INTO strata_test VALUES (1, 'hello'), (2, 'world');
SELECT strata_wal_catch_up();

-- Pool usage should have grown (WAL ingest captured page data)
SELECT strata_pool_bytes_used() > :pre_insert_pool AS pool_grew_after_insert;

-- Block 0 of the relation should now be in the open layer
-- (heap data goes into block 0 for small tables)
SELECT strata_open_layer_has_key(:spc, :db, :rel, 0, 0) AS block0_in_layer;

SELECT (strata_open_layer_page_info(:spc, :db, :rel, 0, 0)).found AS page_found;

-- Each VALUES row is its own heap insert record, so block 0 carries two
-- versions.  The first write initializes the page: a will-init block
-- reference, which also suppresses the full-page image, so both
-- versions are stored as raw record deltas.
SELECT strata_version_count(:spc, :db, :rel, 0, 0) AS block0_versions;
SELECT will_init AS first_is_will_init, data_len BETWEEN 1 AND 8191 AS first_is_delta
FROM strata_version_info(:spc, :db, :rel, 0, 0, 0);
SELECT will_init AS second_is_will_init, data_len BETWEEN 1 AND 8191 AS second_is_delta
FROM strata_version_info(:spc, :db, :rel, 0, 0, 1);

-- ================================================================
-- Test 6: Relation size tracking -- nblocks increases after extend
-- ================================================================

-- After insert, main fork should have at least 1 block
SELECT strata_open_layer_relsize(:spc, :db, :rel, 0) >= 1 AS nblocks_ge_1;

-- Insert more data to force relation extension
INSERT INTO strata_test SELECT i, repeat('x', 200) FROM generate_series(1, 500) i;
SELECT strata_wal_catch_up();

-- Nblocks should have increased
SELECT strata_open_layer_relsize(:spc, :db, :rel, 0) > 1 AS nblocks_gt_1;

-- Verify the actual PG-reported size matches
SELECT pg_relation_size('strata_test') / 8192 AS pg_nblocks;
SELECT strata_open_layer_relsize(:spc, :db, :rel, 0) AS strata_nblocks;

-- ================================================================
-- Test 7: Multiple blocks are tracked
-- ================================================================

-- After 500 rows with 200-char payload, we should have multiple pages
-- Check that block 1 also exists in the layer
SELECT strata_open_layer_has_key(:spc, :db, :rel, 0, 1) AS block1_in_layer;

-- ================================================================
-- Test 8: CREATE INDEX creates index pages in the layer
-- ================================================================
CREATE INDEX strata_test_idx ON strata_test (id);
SELECT strata_wal_catch_up();

-- Get index relation info
SELECT COALESCE(NULLIF(c.reltablespace, 0), d.dattablespace) AS idx_spc,
       d.oid AS idx_db,
       c.relfilenode AS idx_rel
FROM pg_class c, pg_database d
WHERE c.relname = 'strata_test_idx'
  AND d.datname = current_database() \gset

-- Index should have relation size tracked
SELECT strata_open_layer_relsize(:idx_spc, :idx_db, :idx_rel, 0) >= 1 AS index_has_blocks;

-- Index block 0 (metapage) should be in the layer
SELECT strata_open_layer_has_key(:idx_spc, :idx_db, :idx_rel, 0, 0) AS index_block0_in_layer;

-- ================================================================
-- Test 9: TRUNCATE updates relation size
-- ================================================================
TRUNCATE strata_test;
SELECT strata_wal_catch_up();

-- After truncate, the relfilenode changes -- get new one
SELECT c.relfilenode AS new_rel
FROM pg_class c WHERE c.relname = 'strata_test' \gset

-- The NEW relation should have nblocks = 0 (or very small)
SELECT strata_open_layer_relsize(:spc, :db, :new_rel, 0) AS nblocks_after_truncate;

-- ================================================================
-- Test 10: Pool usage summary -- verify pool is being used for data
-- ================================================================
SELECT strata_pool_bytes_used() > :initial_pool_used AS pool_usage_grew;

-- Report pool utilization percentage (check non-zero, exact value varies)
SELECT round(100.0 * strata_pool_bytes_used() / strata_pool_capacity(), 2) > 0 AS pool_pct_nonzero;

-- ================================================================
-- Test 11: FSM fork tracking (fork = 1)
-- ================================================================

-- Create table and do operations that generate FSM
CREATE TABLE strata_fsm_test (id int);
INSERT INTO strata_fsm_test SELECT generate_series(1, 1000);
DELETE FROM strata_fsm_test WHERE id > 500;
VACUUM strata_fsm_test;
SELECT strata_wal_catch_up();

SELECT COALESCE(NULLIF(c.reltablespace, 0), d.dattablespace) AS fsm_spc,
       d.oid AS fsm_db,
       c.relfilenode AS fsm_rel
FROM pg_class c, pg_database d
WHERE c.relname = 'strata_fsm_test'
  AND d.datname = current_database() \gset

-- FSM fork (forknum=1) should have a size entry after VACUUM
SELECT strata_open_layer_relsize(:fsm_spc, :fsm_db, :fsm_rel, 1) >= 0 AS fsm_tracked;

-- ================================================================
-- Test 12: tslsn_max_xid cross-process visibility
-- ================================================================
--
-- The ingest worker maintains tslsn_max_xid as a running max of
-- commit XIDs it has processed.  Backends must observe the worker's
-- updates via shared memory, not a private per-process copy.
--
-- Capture the backend's view before and after generating new commits.
-- If cross-process visibility is correct, the backend sees the
-- worker's new updates; otherwise the value never changes.

-- Snapshot before new commits
SELECT strata_tslsn_get_max_xid() AS xid_before \gset

-- Generate new commits that the ingest worker will process
INSERT INTO strata_fsm_test SELECT generate_series(2000, 3000);
INSERT INTO strata_fsm_test SELECT generate_series(3001, 4000);
INSERT INTO strata_fsm_test SELECT generate_series(4001, 5000);

-- Ensure ingestion is complete
SELECT strata_wal_catch_up();

-- Read again: did the backend see the ingest worker's update?
-- With correct cross-process visibility the value must advance.
SELECT strata_tslsn_get_max_xid() > :xid_before AS max_xid_advanced_after_ingest;

-- ================================================================
-- Test 13: memtable recovers from a poisoned rbtree node
-- ================================================================
--
-- When a new-key Put fails to allocate its version array from the
-- memory pool, the rbtree node is left with versions=NULL and
-- max_versions=0.  A subsequent Put for the same key must not
-- dereference NULL; it must take the grow branch and allocate a
-- fresh version array.
--
-- The test uses a debug inject flag and is only meaningful in
-- assert builds.  The CASE expression short-circuits on non-assert
-- builds so the output row stays stable regardless of build flavor.
-- The simulated exhaustion emits a WARNING in assert builds only, so
-- client messages are silenced to keep the output identical.
SET client_min_messages = 'error';
SELECT CASE
    WHEN current_setting('debug_assertions')::boolean
    THEN strata_memtable_poison_test()
    ELSE true
END AS poisoned_node_recovery_works;
RESET client_min_messages;

-- ================================================================
-- Test 14: ts-lsn blob round-trip (timestamp -> next_xid)
-- ================================================================
--
-- After ingest catch-up, a floor-search with the current timestamp
-- should return a non-NULL next_xid.  Exercises the encoding and
-- decoding of the 4-byte next_xid blob stored alongside each
-- ts-lsn entry.
SELECT strata_ts_lsn_lookup_xid(now()) IS NOT NULL AS ts_lsn_blob_roundtrip;

-- ================================================================
-- Test 15: snapshot install preserves a concurrent reader's refcount
-- ================================================================
--
-- StrataAcquireSnapshot increments a slot's refcount optimistically
-- and undoes the increment if current_snapshot_idx changed under it.
-- The install path must never reset a slot's refcount: a reader's
-- increment can land between slot selection and publication, and
-- erasing it makes the reader's paired decrement underflow the
-- counter, permanently wedging the slot.
--
-- Uses a debug inject flag; CASE-guarded for non-assert builds.
SELECT CASE
    WHEN current_setting('debug_assertions')::boolean
    THEN strata_snapshot_stale_reader_test()
    ELSE true
END AS snapshot_reader_refcount_preserved;

-- ================================================================
-- Test 16: read verification round-trip on a live heap page
-- ================================================================
--
-- After ingest catch-up, block 0 of a freshly written table must be
-- reproducible from layers at its own pd_lsn, matching the buffer
-- contents modulo hint bits.
SELECT strata_wal_catch_up();
SELECT strata_verify_read_page('strata_fsm_test'::regclass::oid, 0, false)
    AS verify_clean_page;

-- ================================================================
-- Test 17: read verification detects a corrupted reconstruction
-- ================================================================
--
-- Flip one byte of the reconstructed page before the comparison; the
-- comparator must report a mismatch (returns false).  The WARNING text
-- contains an LSN, so suppress it for output stability.  Assert builds
-- only; CASE-guarded like the other inject tests.
SET strata_verify_reads = 'warn';
SET client_min_messages = 'error';
SELECT CASE
    WHEN current_setting('debug_assertions')::boolean
    THEN NOT strata_verify_read_page('strata_fsm_test'::regclass::oid, 0, true)
    ELSE true
END AS verify_detects_corruption;
RESET client_min_messages;
RESET strata_verify_reads;

-- ================================================================
-- Test 18: image layers -- floored reconstruction is bit-identical
-- ================================================================
--
-- Build a delta stack for one table, checksum a page reconstructed
-- from the full chain, then generate image layers and reconstruct the
-- same page again.  The image supplies the base (floor_lsn set) and
-- the result must be bit-identical to the chain-only reconstruction.
-- strata_image_creation_threshold = 1 in the module config makes the
-- trigger fire on any delta stack.
CREATE TABLE strata_img_test (id int PRIMARY KEY, val text)
    WITH (autovacuum_enabled = off);
INSERT INTO strata_img_test SELECT g, 'v0_' || g FROM generate_series(1, 200) g;
UPDATE strata_img_test SET val = 'v1_' || id;
SELECT strata_wal_catch_up();
SELECT strata_manual_flush() >= 0 AS first_flush_ok;
UPDATE strata_img_test SET val = 'v2_' || id;
SELECT strata_wal_catch_up();
SELECT strata_manual_flush() >= 0 AS second_flush_ok;

-- Physical identifiers; reltablespace is 0 for the default tablespace,
-- but layer keys carry the real tablespace OID from WAL block references.
SELECT COALESCE(NULLIF(c.reltablespace, 0), d.dattablespace) AS img_spc,
       d.oid AS img_db,
       c.relfilenode AS img_rel
FROM pg_class c, pg_database d
WHERE c.relname = 'strata_img_test'
  AND d.datname = current_database() \gset

-- Chain-only reconstruction of block 0 at the newest LSN (no images yet)
SELECT valid AS pre_valid, (floor_lsn IS NULL) AS pre_chain_only
FROM strata_page_checksum(:img_spc, :img_db, :img_rel, 0, 0,
                          'FFFFFFFF/FFFFFFFF');
SELECT checksum AS pre_checksum
FROM strata_page_checksum(:img_spc, :img_db, :img_rel, 0, 0,
                          'FFFFFFFF/FFFFFFFF') \gset

-- Generate image layers at persisted_lsn
SELECT strata_image_generate() > 0 AS images_created;
SELECT strata_image_count() > 0 AS images_registered;

-- Reconstruction now uses the image floor and must match bit-exactly
SELECT valid AS post_valid,
       checksum = :pre_checksum AS image_matches_chain,
       (floor_lsn IS NOT NULL) AS image_floor_used
FROM strata_page_checksum(:img_spc, :img_db, :img_rel, 0, 0,
                          'FFFFFFFF/FFFFFFFF');

-- ================================================================
-- Test 19: images never affect reads below their LSN
-- ================================================================
--
-- Checksum the page at a fixed LSN, then advance the table, flush,
-- and generate a second round of images at a newer LSN.  Re-reading
-- at the fixed LSN must return the same bytes, and any floor used
-- must be at or below that LSN (the newer image is not eligible).
SELECT strata_persisted_lsn() AS tt_lsn \gset

SELECT checksum AS tt_pre_checksum
FROM strata_page_checksum(:img_spc, :img_db, :img_rel, 0, 0,
                          :'tt_lsn') \gset

UPDATE strata_img_test SET val = 'v3_' || id;
SELECT strata_wal_catch_up();
SELECT strata_manual_flush() >= 0 AS third_flush_ok;
SELECT strata_image_generate() >= 0 AS second_generation_ok;

SELECT checksum = :tt_pre_checksum AS tt_result_stable,
       (floor_lsn IS NULL OR floor_lsn <= :'tt_lsn'::pg_lsn)
           AS newer_image_not_used
FROM strata_page_checksum(:img_spc, :img_db, :img_rel, 0, 0,
                          :'tt_lsn');

-- ================================================================
-- Cleanup
-- ================================================================
DROP TABLE strata_test CASCADE;
DROP TABLE strata_fsm_test;
DROP TABLE strata_img_test;
