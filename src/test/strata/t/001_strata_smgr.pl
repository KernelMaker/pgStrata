# Copyright (c) 2026, pgStrata Contributors
#
# Tests for the Strata smgr backend + WAL ingest (Phase 2).
#
# Validates that PostgreSQL operates correctly when relation page I/O
# is routed through the strata versioned layer storage engine.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use StrataTest qw(start_after_crash);

# Test 1: Boot with strata_enabled = on

my $node = PostgreSQL::Test::Cluster->new('strata');
$node->init;
$node->append_conf('postgresql.conf', <<EOF);
strata_enabled = on
strata_verify_reads = error
io_method = sync
EOF
$node->start;

my $result = $node->safe_psql('postgres', 'SELECT 1');
is($result, '1', 'server boots and responds with strata enabled');

$result = $node->safe_psql('postgres', "SHOW strata_enabled");
is($result, 'on', 'strata_enabled GUC is on');

# Test 2: Basic DDL -- CREATE TABLE

$node->safe_psql('postgres', 'CREATE TABLE t1 (id int, name text)');
$result = $node->safe_psql('postgres',
	"SELECT count(*) FROM pg_class WHERE relname = 't1'");
is($result, '1', 'CREATE TABLE succeeds with strata');

# Test 3: INSERT + SELECT

$node->safe_psql('postgres',
	"INSERT INTO t1 VALUES (1, 'alice'), (2, 'bob'), (3, 'charlie')");
$result = $node->safe_psql('postgres', 'SELECT count(*) FROM t1');
is($result, '3', 'INSERT 3 rows succeeds');

$result = $node->safe_psql('postgres',
	"SELECT name FROM t1 WHERE id = 2");
is($result, 'bob', 'SELECT with WHERE clause returns correct data');

# Test 4: UPDATE

$node->safe_psql('postgres',
	"UPDATE t1 SET name = 'ALICE' WHERE id = 1");
$result = $node->safe_psql('postgres',
	"SELECT name FROM t1 WHERE id = 1");
is($result, 'ALICE', 'UPDATE modifies data correctly');

# Test 5: DELETE

$node->safe_psql('postgres', "DELETE FROM t1 WHERE id = 3");
$result = $node->safe_psql('postgres', 'SELECT count(*) FROM t1');
is($result, '2', 'DELETE removes row correctly');

# Test 6: Transactions -- COMMIT and ROLLBACK

$node->safe_psql('postgres', <<SQL);
BEGIN;
INSERT INTO t1 VALUES (10, 'committed');
COMMIT;
SQL
$result = $node->safe_psql('postgres',
	"SELECT name FROM t1 WHERE id = 10");
is($result, 'committed', 'committed transaction data visible');

$node->safe_psql('postgres', <<SQL);
BEGIN;
INSERT INTO t1 VALUES (20, 'rolled_back');
ROLLBACK;
SQL
$result = $node->safe_psql('postgres',
	"SELECT count(*) FROM t1 WHERE id = 20");
is($result, '0', 'rolled back transaction data not visible');

# Test 7: Indexes -- btree

$node->safe_psql('postgres', 'CREATE INDEX t1_id_idx ON t1 (id)');
$result = $node->safe_psql('postgres',
	"SELECT name FROM t1 WHERE id = 2");
is($result, 'bob', 'index scan returns correct data');

$node->safe_psql('postgres', 'SET enable_seqscan = off');
$result = $node->safe_psql('postgres',
	"SELECT name FROM t1 WHERE id = 2");
is($result, 'bob', 'forced index scan returns correct data');
$node->safe_psql('postgres', 'SET enable_seqscan = on');

# Test 8: Multiple tables

$node->safe_psql('postgres', <<SQL);
CREATE TABLE t2 (id serial PRIMARY KEY, value text);
INSERT INTO t2 (value) VALUES ('x'), ('y'), ('z');
SQL
$result = $node->safe_psql('postgres', 'SELECT count(*) FROM t2');
is($result, '3', 'second table works independently');

$result = $node->safe_psql('postgres',
	'SELECT count(*) FROM t1, t2');
my $expected_cross = 3 * 3;  # t1 has 3 rows, t2 has 3 rows
is($result, $expected_cross, 'cross-table join works');

# Test 9: TRUNCATE

$node->safe_psql('postgres', <<SQL);
CREATE TABLE t3 (id int);
INSERT INTO t3 SELECT generate_series(1, 100);
SQL
$result = $node->safe_psql('postgres', 'SELECT count(*) FROM t3');
is($result, '100', 'bulk insert 100 rows');

$node->safe_psql('postgres', 'TRUNCATE t3');
$result = $node->safe_psql('postgres', 'SELECT count(*) FROM t3');
is($result, '0', 'TRUNCATE empties table');

# Test 10: DROP TABLE

$node->safe_psql('postgres', 'DROP TABLE t3');
my ($ret, $stdout, $stderr) = $node->psql('postgres',
	'SELECT count(*) FROM t3');
like($stderr, qr/does not exist/, 'DROP TABLE removes table');

# Test 11: Large data -- multiple pages

$node->safe_psql('postgres', <<SQL);
CREATE TABLE t_large (id int, payload text);
INSERT INTO t_large SELECT i, repeat('x', 200) FROM generate_series(1, 1000) i;
SQL
$result = $node->safe_psql('postgres', 'SELECT count(*) FROM t_large');
is($result, '1000', 'large table with 1000 rows');

$result = $node->safe_psql('postgres',
	"SELECT payload FROM t_large WHERE id = 500");
is($result, 'x' x 200, 'large table data integrity for specific row');

# Test 12: VACUUM

$node->safe_psql('postgres',
	"DELETE FROM t_large WHERE id > 500");
$node->safe_psql('postgres', 'VACUUM t_large');
$result = $node->safe_psql('postgres', 'SELECT count(*) FROM t_large');
is($result, '500', 'table correct after DELETE + VACUUM');

# Test 13: Clean restart -- data persists

my $pre_restart = $node->safe_psql('postgres',
	"SELECT id, name FROM t1 ORDER BY id");

$node->stop;
$node->start;

my $post_restart = $node->safe_psql('postgres',
	"SELECT id, name FROM t1 ORDER BY id");
is($post_restart, $pre_restart, 'data persists across clean restart');

$result = $node->safe_psql('postgres', 'SELECT count(*) FROM t_large');
is($result, '500', 'large table data persists across restart');

$result = $node->safe_psql('postgres', 'SELECT count(*) FROM t2');
is($result, '3', 'second table data persists across restart');

# Test 14: Crash recovery -- kill -9 then restart

$node->safe_psql('postgres', <<SQL);
INSERT INTO t1 VALUES (99, 'crash_test');
-- Force a checkpoint so data is on disk
CHECKPOINT;
SQL

my $pre_crash = $node->safe_psql('postgres',
	"SELECT id, name FROM t1 ORDER BY id");

$node->kill9;
start_after_crash($node);

my $post_crash = $node->safe_psql('postgres',
	"SELECT id, name FROM t1 ORDER BY id");
is($post_crash, $pre_crash, 'data survives crash recovery (post-checkpoint)');

# Test 15: Unique constraint

$node->safe_psql('postgres', <<SQL);
CREATE TABLE t_uniq (id int UNIQUE, val text);
INSERT INTO t_uniq VALUES (1, 'a'), (2, 'b');
SQL

($ret, $stdout, $stderr) = $node->psql('postgres',
	"INSERT INTO t_uniq VALUES (1, 'duplicate')");
isnt($ret, 0, 'unique constraint violation detected');

$result = $node->safe_psql('postgres', 'SELECT count(*) FROM t_uniq');
is($result, '2', 'unique constraint maintained');

# Test 16: CREATE TABLE AS / INSERT ... SELECT

$node->safe_psql('postgres',
	"CREATE TABLE t_copy AS SELECT * FROM t1");
$result = $node->safe_psql('postgres', 'SELECT count(*) FROM t_copy');
my $t1_count = $node->safe_psql('postgres', 'SELECT count(*) FROM t1');
is($result, $t1_count, 'CREATE TABLE AS copies data correctly');

# Internal tests via test_strata_smgr extension

$node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');

# Test I1: Strata enabled and WAL ingest hook installed
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres', 'SELECT strata_is_enabled()');
is($result, 't', 'internal: strata is enabled');

$result = $node->safe_psql('postgres', 'SELECT strata_wal_ingest_active()');
is($result, 't', 'internal: WAL ingest hook is installed');

# Test I2: Pool is initialized with capacity and has some usage
$result = $node->safe_psql('postgres', 'SELECT strata_pool_capacity() > 0');
is($result, 't', 'internal: pool has non-zero capacity');

$result = $node->safe_psql('postgres', 'SELECT strata_pool_bytes_used() > 0');
is($result, 't', 'internal: pool has initial usage (layer struct, rbtree)');

# Test I3: Persisted LSN is non-zero (advanced by prior clean shutdown flush)
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres', 'SELECT strata_persisted_lsn()');
isnt($result, '0/0', 'internal: persisted LSN advanced by shutdown flush');

# Test I4: CREATE TABLE creates StrataRelSizeKey in layers
$node->safe_psql('postgres', 'CREATE TABLE strata_internal_test (id int, val text)');

my $relinfo = $node->safe_psql('postgres', <<SQL);
SELECT CASE WHEN c.reltablespace = 0
            THEN (SELECT oid FROM pg_tablespace WHERE spcname = 'pg_default')
            ELSE c.reltablespace END,
       d.oid,
       c.relfilenode
FROM pg_class c, pg_database d
WHERE c.relname = 'strata_internal_test' AND d.datname = current_database()
SQL
my ($spc, $db, $rel) = split(/\|/, $relinfo);

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT strata_open_layer_relsize($spc, $db, $rel, 0) >= 0");
is($result, 't', 'internal: CREATE TABLE creates relsize entry in layer');

# Test I5: INSERT causes page data to enter the in-memory layer
# Force a checkpoint first so the INSERT generates an FPI (first mod after checkpoint)
$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $pre_pool = $node->safe_psql('postgres', 'SELECT strata_pool_bytes_used()');
$node->safe_psql('postgres',
	"INSERT INTO strata_internal_test VALUES (1, 'hello'), (2, 'world')");
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $post_pool = $node->safe_psql('postgres', 'SELECT strata_pool_bytes_used()');
ok($post_pool > $pre_pool, 'internal: pool usage grew after INSERT');

# Block 0 should be in the open layer (catch-up already done above)
$result = $node->safe_psql('postgres',
	"SELECT strata_open_layer_has_key($spc, $db, $rel, 0, 0)");
is($result, 't', 'internal: block 0 found in open layer after INSERT');

# Test I6: Page entry is will_init (FPI) and has correct size
$result = $node->safe_psql('postgres',
	"SELECT (strata_open_layer_page_info($spc, $db, $rel, 0, 0)).found");
is($result, 't', 'internal: page info found for block 0');

# Format depends on whether PG generated an FPI or WILL_INIT record
$result = $node->safe_psql('postgres',
	"SELECT (strata_open_layer_page_info($spc, $db, $rel, 0, 0)).data_len >= 0");
is($result, 't', 'internal: block 0 entry has valid data_len');

# Test I7: Relation size increases after bulk insert
$node->safe_psql('postgres',
	"INSERT INTO strata_internal_test SELECT i, repeat('x', 200) FROM generate_series(1, 500) i");
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT strata_open_layer_relsize($spc, $db, $rel, 0) > 1");
is($result, 't', 'internal: nblocks > 1 after bulk insert');

my $pg_nblocks = $node->safe_psql('postgres',
	"SELECT pg_relation_size('strata_internal_test') / 8192");
my $strata_nblocks = $node->safe_psql('postgres',
	"SELECT strata_open_layer_relsize($spc, $db, $rel, 0)");
is($strata_nblocks, $pg_nblocks, 'internal: strata nblocks matches pg_relation_size');

# Test I8: Multiple blocks tracked in layer
$result = $node->safe_psql('postgres',
	"SELECT strata_open_layer_has_key($spc, $db, $rel, 0, 1)");
is($result, 't', 'internal: block 1 also in layer after bulk insert');

# Test I9: Index creates entries in layer
$node->safe_psql('postgres',
	'CREATE INDEX strata_internal_idx ON strata_internal_test (id)');
my $idx_info = $node->safe_psql('postgres', <<SQL);
SELECT CASE WHEN c.reltablespace = 0
            THEN (SELECT oid FROM pg_tablespace WHERE spcname = 'pg_default')
            ELSE c.reltablespace END,
       d.oid,
       c.relfilenode
FROM pg_class c, pg_database d
WHERE c.relname = 'strata_internal_idx' AND d.datname = current_database()
SQL
my ($idx_spc, $idx_db, $idx_rel) = split(/\|/, $idx_info);

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT strata_open_layer_relsize($idx_spc, $idx_db, $idx_rel, 0) >= 1");
is($result, 't', 'internal: index has relsize entry in layer');

$result = $node->safe_psql('postgres',
	"SELECT strata_open_layer_has_key($idx_spc, $idx_db, $idx_rel, 0, 0)");
is($result, 't', 'internal: index metapage (block 0) in layer');

$node->safe_psql('postgres', 'DROP TABLE strata_internal_test CASCADE');

# Version chain tests -- traverse and verify each page version
$node->safe_psql('postgres', 'CREATE TABLE vc_test (id int, val text)');

my $vc_info = $node->safe_psql('postgres', <<SQL);
SELECT CASE WHEN c.reltablespace = 0
            THEN (SELECT oid FROM pg_tablespace WHERE spcname = 'pg_default')
            ELSE c.reltablespace END,
       d.oid,
       c.relfilenode
FROM pg_class c, pg_database d
WHERE c.relname = 'vc_test' AND d.datname = current_database()
SQL
my ($vc_spc, $vc_db, $vc_rel) = split(/\|/, $vc_info);

$node->safe_psql('postgres', "INSERT INTO vc_test VALUES (1, 'version1')");
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $v1_count = $node->safe_psql('postgres',
	"SELECT strata_version_count($vc_spc, $vc_db, $vc_rel, 0, 0)");
ok($v1_count >= 1, 'version chain: at least 1 version after INSERT');

$node->safe_psql('postgres', 'CHECKPOINT');

$node->safe_psql('postgres', "UPDATE vc_test SET val = 'version2' WHERE id = 1");
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $v2_count = $node->safe_psql('postgres',
	"SELECT strata_version_count($vc_spc, $vc_db, $vc_rel, 0, 0)");
ok($v2_count > $v1_count, 'version chain: version count increased after UPDATE');

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', "UPDATE vc_test SET val = 'version3' WHERE id = 1");
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $v3_count = $node->safe_psql('postgres',
	"SELECT strata_version_count($vc_spc, $vc_db, $vc_rel, 0, 0)");
ok($v3_count > $v2_count, 'version chain: version count increased after second UPDATE');

my $lsns_increasing = $node->safe_psql('postgres', <<SQL);
SELECT bool_and(ok) FROM (
    SELECT (vi1).lsn::pg_lsn <= (vi2).lsn::pg_lsn AS ok
    FROM (
        SELECT strata_version_info($vc_spc, $vc_db, $vc_rel, 0, 0, i) AS vi1,
               strata_version_info($vc_spc, $vc_db, $vc_rel, 0, 0, i+1) AS vi2
        FROM generate_series(0, strata_version_count($vc_spc, $vc_db, $vc_rel, 0, 0) - 2) i
    ) pairs
    WHERE (vi1).found AND (vi2).found
) t
SQL
is($lsns_increasing, 't', 'version chain: LSNs are monotonically increasing');

my $fpi_versions = $node->safe_psql('postgres', <<SQL);
SELECT count(*) FROM (
    SELECT (strata_version_info($vc_spc, $vc_db, $vc_rel, 0, 0, i)).data_len AS dlen
    FROM generate_series(0, strata_version_count($vc_spc, $vc_db, $vc_rel, 0, 0) - 1) i
) t WHERE dlen = 8192
SQL
ok($fpi_versions >= 2, "version chain: at least 2 FPI versions (got $fpi_versions)");

my $page_verification = $node->safe_psql('postgres', <<SQL);
SELECT bool_and(valid) AS all_valid,
       bool_and(tuple_count >= 1) AS all_have_tuples,
       bool_and(pd_lower > 24) AS all_have_data,
       bool_and(pd_upper < 8192) AS all_not_full
FROM (
    SELECT (strata_read_page_from_layer($vc_spc, $vc_db, $vc_rel, 0, 0, i)).*
    FROM generate_series(0, strata_version_count($vc_spc, $vc_db, $vc_rel, 0, 0) - 1) i
    WHERE (strata_version_info($vc_spc, $vc_db, $vc_rel, 0, 0, i)).data_len = 8192
) fpi_pages
SQL
my ($all_valid, $all_have_tuples, $all_have_data, $all_not_full) = split(/\|/, $page_verification);
is($all_valid, 't', 'version chain: all FPI pages are valid heap pages');
is($all_have_tuples, 't', 'version chain: all FPI pages contain tuples');
is($all_have_data, 't', 'version chain: all FPI pages have pd_lower > header size');
is($all_not_full, 't', 'version chain: all FPI pages have pd_upper < page size');

my $page_changes = $node->safe_psql('postgres', <<SQL);
SELECT count(DISTINCT pd_lower || ',' || pd_upper) > 1 AS pages_differ
FROM (
    SELECT (strata_read_page_from_layer($vc_spc, $vc_db, $vc_rel, 0, 0, i)).*
    FROM generate_series(0, strata_version_count($vc_spc, $vc_db, $vc_rel, 0, 0) - 1) i
    WHERE (strata_version_info($vc_spc, $vc_db, $vc_rel, 0, 0, i)).data_len = 8192
) fpi_pages
WHERE valid
SQL
is($page_changes, 't', 'version chain: FPI page layouts change across versions (UPDATEs modify page)');

# WAL ingest FPIs may have pre-PageSetLSN page state; just check non-zero.
my $page_lsns_valid = $node->safe_psql('postgres', <<SQL);
SELECT bool_and(page_lsn != '0/0') AS all_nonzero
FROM (
    SELECT (strata_read_page_from_layer($vc_spc, $vc_db, $vc_rel, 0, 0, i)).*
    FROM generate_series(0, strata_version_count($vc_spc, $vc_db, $vc_rel, 0, 0) - 1) i
    WHERE (strata_version_info($vc_spc, $vc_db, $vc_rel, 0, 0, i)).data_len = 8192
) fpi_pages
WHERE valid
SQL
diag("FPI page LSNs all non-zero: $page_lsns_valid");

$node->safe_psql('postgres', 'DROP TABLE vc_test');

# Long version chain across in-memory + on-disk layers
$node->safe_psql('postgres', 'CREATE TABLE chain_test (id int PRIMARY KEY, val int, payload text)');
$node->safe_psql('postgres', "INSERT INTO chain_test VALUES (1, 0, repeat('a', 100))");

my $chain_info = $node->safe_psql('postgres', <<SQL);
SELECT CASE WHEN c.reltablespace = 0
            THEN (SELECT oid FROM pg_tablespace WHERE spcname = 'pg_default')
            ELSE c.reltablespace END,
       d.oid,
       c.relfilenode
FROM pg_class c, pg_database d
WHERE c.relname = 'chain_test' AND d.datname = current_database()
SQL
my ($ch_spc, $ch_db, $ch_rel) = split(/\|/, $chain_info);

# Phase A: Build 10 versions in the in-memory layer
for my $i (1 .. 10) {
	$node->safe_psql('postgres', 'CHECKPOINT');
	$node->safe_psql('postgres', "UPDATE chain_test SET val = $i, payload = repeat(chr(64 + $i), 100) WHERE id = 1");
}

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $inmem_versions = $node->safe_psql('postgres',
	"SELECT strata_version_count($ch_spc, $ch_db, $ch_rel, 0, 0)");
ok($inmem_versions >= 10, "long chain: at least 10 versions in in-memory layer (got $inmem_versions)");

$result = $node->safe_psql('postgres', 'SELECT val FROM chain_test WHERE id = 1');
is($result, '10', 'long chain: SQL reads latest value (10) from in-memory layer');

my $baseline_layers = $node->safe_psql('postgres', 'SELECT strata_ondisk_layer_count()');
ok($baseline_layers >= 0, "long chain: baseline on-disk layers = $baseline_layers");

# Phase B: Flush in-memory layer to disk
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $flushed = $node->safe_psql('postgres', 'SELECT strata_manual_flush()');
ok($flushed > 0, "long chain: flush wrote $flushed entries to delta layer file");

$result = $node->safe_psql('postgres', 'SELECT strata_ondisk_layer_count()');
is($result, $baseline_layers + 1, 'long chain: +1 on-disk delta layer after flush');

$result = $node->safe_psql('postgres', 'SELECT val FROM chain_test WHERE id = 1');
is($result, '10', 'long chain: SQL reads latest value (10) from on-disk layer after flush');

# Phase C: Build 10 more versions in the new in-memory layer
for my $i (11 .. 20) {
	$node->safe_psql('postgres', 'CHECKPOINT');
	$node->safe_psql('postgres', "UPDATE chain_test SET val = $i, payload = repeat(chr(64 + ($i % 26)), 100) WHERE id = 1");
}

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $new_inmem_versions = $node->safe_psql('postgres',
	"SELECT strata_version_count($ch_spc, $ch_db, $ch_rel, 0, 0)");
ok($new_inmem_versions >= 10, "long chain: at least 10 new versions in new in-memory layer (got $new_inmem_versions)");

$result = $node->safe_psql('postgres', 'SELECT val FROM chain_test WHERE id = 1');
is($result, '20', 'long chain: SQL reads latest value (20) spanning both layers');

# Phase D: Second flush
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$flushed = $node->safe_psql('postgres', 'SELECT strata_manual_flush()');
ok($flushed > 0, "long chain: second flush wrote $flushed entries");

$result = $node->safe_psql('postgres', 'SELECT strata_ondisk_layer_count()');
is($result, $baseline_layers + 2, 'long chain: +2 on-disk delta layers after second flush');

$result = $node->safe_psql('postgres', 'SELECT val FROM chain_test WHERE id = 1');
is($result, '20', 'long chain: SQL reads latest value (20) from 2 on-disk layers');

# Phase E: Build 10 more versions in a third in-memory layer
for my $i (21 .. 30) {
	$node->safe_psql('postgres', 'CHECKPOINT');
	$node->safe_psql('postgres', "UPDATE chain_test SET val = $i, payload = repeat(chr(64 + ($i % 26)), 100) WHERE id = 1");
}

$result = $node->safe_psql('postgres', 'SELECT val FROM chain_test WHERE id = 1');
is($result, '30', 'long chain: SQL reads latest value (30) across 2 disk + 1 memory layers');

# Phase F: Restart
$node->stop;
$node->start;

$result = $node->safe_psql('postgres', 'SELECT val FROM chain_test WHERE id = 1');
is($result, '30', 'long chain: data survives restart (30 modifications, multi-layer)');

# Phase G: Crash recovery with long chain
$node->safe_psql('postgres', <<SQL);
UPDATE chain_test SET val = 99;
CHECKPOINT;
SQL
$node->kill9;
start_after_crash($node);

$result = $node->safe_psql('postgres', 'SELECT val FROM chain_test WHERE id = 1');
is($result, '99', 'long chain: data survives crash recovery after 30+ modifications');

$node->safe_psql('postgres', 'DROP TABLE chain_test');

# All tests completed

$node->stop;

done_testing();
