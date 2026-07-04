# Copyright (c) 2026, pgStrata Contributors
#
# Test: Crash recovery WITHOUT prior checkpoint.
#
# The existing crash tests (001, 002, 003) always issue CHECKPOINT before
# kill9.  This test verifies recovery when the in-memory layer contains
# un-flushed data that only exists in WAL -- the most critical recovery
# path for strata.
#
# Exercises WAL re-ingestion from persisted_lsn after crash with no
# checkpoint, including relsize cache rebuild and mixed DML.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use StrataTest qw(start_after_crash);

# Setup

my $node = PostgreSQL::Test::Cluster->new('crashnochk');
$node->init;
$node->append_conf('postgresql.conf', <<EOF);
strata_enabled = on
strata_verify_reads = error
io_method = sync
checkpoint_timeout = 30min
EOF
$node->start;

$node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');

# Phase 1: Establish baseline with checkpoint + flush

$node->safe_psql('postgres', <<SQL);
CREATE TABLE crash_test (id int PRIMARY KEY, val text, batch int);
INSERT INTO crash_test SELECT i, repeat('A', 200), 0
    FROM generate_series(1, 100) i;
CHECKPOINT;
SQL

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $flushed = $node->safe_psql('postgres', 'SELECT strata_manual_flush()');
ok($flushed > 0, "Phase 1: flushed $flushed entries to establish baseline");

my $baseline_lsn = $node->safe_psql('postgres',
	'SELECT strata_persisted_lsn()');
isnt($baseline_lsn, '0/0', "Phase 1: baseline persisted_lsn = $baseline_lsn");

my $baseline_layers = $node->safe_psql('postgres',
	'SELECT strata_ondisk_layer_count()');
ok($baseline_layers >= 1, "Phase 1: $baseline_layers on-disk layers at baseline");

# Verify baseline data
my $result = $node->safe_psql('postgres', 'SELECT count(*) FROM crash_test');
is($result, '100', 'Phase 1: 100 rows at baseline');

# Phase 2: Write data WITHOUT checkpoint or flush
# Data exists only in shared buffers + WAL + in-memory layer.
$node->safe_psql('postgres', <<SQL);
INSERT INTO crash_test SELECT i, repeat('B', 200), 1
    FROM generate_series(101, 200) i;
SQL

$node->safe_psql('postgres', <<SQL);
UPDATE crash_test SET val = repeat('C', 200), batch = 2 WHERE id <= 50;
SQL

$node->safe_psql('postgres', <<SQL);
DELETE FROM crash_test WHERE id BETWEEN 51 AND 75;
SQL

$node->safe_psql('postgres', <<SQL);
CREATE TABLE crash_test2 (id int, data text);
INSERT INTO crash_test2 SELECT i, repeat('D', 300)
    FROM generate_series(1, 50) i;
SQL

$node->safe_psql('postgres',
	'CREATE INDEX crash_test_idx ON crash_test (val)');

my $pre_crash_count = $node->safe_psql('postgres',
	'SELECT count(*) FROM crash_test');
is($pre_crash_count, '175',
	"Phase 2: 175 rows before crash (100 - 25 deleted + 100 inserted)");

my $pre_crash_updated = $node->safe_psql('postgres',
	"SELECT count(*) FROM crash_test WHERE batch = 2");
is($pre_crash_updated, '50', 'Phase 2: 50 rows updated to batch=2');

my $pre_crash_t2 = $node->safe_psql('postgres',
	'SELECT count(*) FROM crash_test2');
is($pre_crash_t2, '50', 'Phase 2: 50 rows in second table');

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $pre_crash_lsn = $node->safe_psql('postgres',
	'SELECT strata_persisted_lsn()');
is($pre_crash_lsn, $baseline_lsn,
	"Phase 2: persisted_lsn unchanged (no flush since baseline)");

my $pool_used = $node->safe_psql('postgres',
	'SELECT strata_pool_bytes_used()');
ok($pool_used > 0, "Phase 2: pool has $pool_used bytes (un-flushed data)");

# Phase 3: CRASH -- kill9 without checkpoint

$node->kill9;

# Phase 4: Restart and verify recovery

start_after_crash($node);

$node->safe_psql('postgres',
	'CREATE EXTENSION IF NOT EXISTS test_strata_smgr');

# 4a: Verify all committed data survived via SQL
$result = $node->safe_psql('postgres', 'SELECT count(*) FROM crash_test');
is($result, '175', 'Phase 4: all 175 rows survived crash (no checkpoint)');

$result = $node->safe_psql('postgres',
	"SELECT count(*) FROM crash_test WHERE batch = 2");
is($result, '50', 'Phase 4: 50 updated rows survived');

$result = $node->safe_psql('postgres',
	"SELECT count(*) FROM crash_test WHERE batch = 1");
is($result, '100', 'Phase 4: 100 inserted rows survived');

$result = $node->safe_psql('postgres',
	"SELECT count(*) FROM crash_test WHERE id BETWEEN 51 AND 75");
is($result, '0', 'Phase 4: deleted rows stayed deleted');

# 4b: Second table survived
$result = $node->safe_psql('postgres', 'SELECT count(*) FROM crash_test2');
is($result, '50', 'Phase 4: second table survived crash');

# 4c: Index survived and is usable
$node->safe_psql('postgres', 'SET enable_seqscan = off');
$result = $node->safe_psql('postgres',
	"SELECT count(*) FROM crash_test WHERE val = repeat('C', 200)");
is($result, '50', 'Phase 4: index scan works after crash recovery');
$node->safe_psql('postgres', 'SET enable_seqscan = on');

# 4d: Strata internal state is consistent
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $post_crash_pool = $node->safe_psql('postgres',
	'SELECT strata_pool_bytes_used()');
ok($post_crash_pool > 0,
	"Phase 4: pool rebuilt by WAL re-ingestion ($post_crash_pool bytes)");

my $post_crash_layers = $node->safe_psql('postgres',
	'SELECT strata_ondisk_layer_count()');
ok($post_crash_layers >= $baseline_layers,
	"Phase 4: on-disk layers preserved ($post_crash_layers >= $baseline_layers)");

# Phase 5: Writes work after crash recovery

$node->safe_psql('postgres', <<SQL);
INSERT INTO crash_test VALUES (999, repeat('Z', 200), 99);
UPDATE crash_test SET batch = 3 WHERE id = 1;
SQL

$result = $node->safe_psql('postgres',
	"SELECT left(val,1), length(val) FROM crash_test WHERE id = 999");
is($result, 'Z|200', 'Phase 5: writes work after crash recovery');

$result = $node->safe_psql('postgres',
	"SELECT batch FROM crash_test WHERE id = 1");
is($result, '3', 'Phase 5: updates work after crash recovery');

# Phase 6: Second crash -- persisted_lsn from previous recovery, not clean shutdown

$node->safe_psql('postgres', <<SQL);
INSERT INTO crash_test SELECT i, repeat('E', 200), 4
    FROM generate_series(1001, 1050) i;
SQL

my $pre_crash2_count = $node->safe_psql('postgres',
	'SELECT count(*) FROM crash_test');

$node->kill9;
start_after_crash($node);

$result = $node->safe_psql('postgres', 'SELECT count(*) FROM crash_test');
is($result, $pre_crash2_count,
	"Phase 6: all rows survive second crash ($result rows)");

$result = $node->safe_psql('postgres',
	"SELECT count(*) FROM crash_test WHERE batch = 4");
is($result, '50', 'Phase 6: second-crash inserted rows survived');

$result = $node->safe_psql('postgres', 'SELECT count(*) FROM crash_test2');
is($result, '50', 'Phase 6: second table survives second crash');

# Phase 7: Verify data integrity after double crash

$result = $node->safe_psql('postgres',
	"SELECT left(val,1), length(val) FROM crash_test WHERE id = 999");
is($result, 'Z|200', 'Phase 7: post-first-crash data intact');

$result = $node->safe_psql('postgres',
	"SELECT batch FROM crash_test WHERE id = 1");
is($result, '3', 'Phase 7: post-first-crash update intact');

$result = $node->safe_psql('postgres', <<SQL);
SELECT count(*) FROM crash_test
WHERE length(val) = 200
  AND batch IN (0, 1, 2, 3, 4, 99)
SQL
is($result, $pre_crash2_count,
	'Phase 7: all rows pass integrity check (correct val length + batch)');

$node->stop;
done_testing();
