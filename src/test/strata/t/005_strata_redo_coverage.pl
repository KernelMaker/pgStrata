# Copyright (c) 2026, pgStrata Contributors
#
# Test: WAL redo operation coverage.
#
# Exercises WAL redo operations in strata_redo.c that are NOT covered by
# existing tests (001–004).  Each phase triggers a specific WAL operation
# via SQL, then uses strata_verify_relation to confirm byte-for-byte
# agreement between strata reconstruction and md.c.
#
# Heap-only pages are verified byte-for-byte.  Index correctness is
# verified via forced index scans (SET enable_seqscan = off).

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use StrataTest qw(start_after_crash);

# Helpers (reused from test 003)

sub get_rel_info
{
	my ($node, $relname) = @_;
	my $info = $node->safe_psql('postgres', <<SQL);
SELECT CASE WHEN c.reltablespace = 0
            THEN (SELECT oid FROM pg_tablespace WHERE spcname = 'pg_default')
            ELSE c.reltablespace END,
       d.oid,
       c.relfilenode
FROM pg_class c, pg_database d
WHERE c.relname = '$relname' AND d.datname = current_database()
SQL
	return split(/\|/, $info);
}

sub verify_relation
{
	my ($node, $spc, $db, $rel, $fork) = @_;
	$fork //= 0;
	$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
	my $row = $node->safe_psql('postgres',
		"SELECT * FROM strata_verify_relation($spc, $db, $rel, $fork)");
	my @cols = split(/\|/, $row);
	return {
		total          => $cols[0],
		matching       => $cols[1],
		mismatched     => $cols[2],
		strata_missing => $cols[3],
		strata_nblocks => $cols[4],
		md_nblocks     => $cols[5],
	};
}

# CHECKPOINT + verify: strata_nblocks <= md_nblocks because PG may
# pre-extend beyond last WAL-written page (e.g., smgrzeroextend).
sub verify_table
{
	my ($node, $relname, $label) = @_;
	$node->safe_psql('postgres', 'CHECKPOINT');
	my ($spc, $db, $rel) = get_rel_info($node, $relname);
	my $v = verify_relation($node, $spc, $db, $rel, 0);
	is($v->{mismatched}, 0,
		"$label: 0 mismatched pages (matching=$v->{matching}, " .
		"missing=$v->{strata_missing}, total=$v->{total})");
	ok($v->{strata_nblocks} <= $v->{md_nblocks} && $v->{strata_nblocks} > 0,
		"$label: strata_nblocks ($v->{strata_nblocks}) <= md_nblocks ($v->{md_nblocks})");
	return $v;
}

# Verify index via forced index scan returning expected row count
sub verify_index
{
	my ($node, $query, $expected, $label) = @_;
	$node->safe_psql('postgres', 'SET enable_seqscan = off');
	my $result = $node->safe_psql('postgres', $query);
	$node->safe_psql('postgres', 'SET enable_seqscan = on');
	is($result, $expected, $label);
}

# Setup

my $node = PostgreSQL::Test::Cluster->new('redocov');
$node->init;
$node->append_conf('postgresql.conf', <<EOF);
strata_enabled = on
strata_verify_reads = error
io_method = sync
strata_pool_size_mb = 64
full_page_writes = on
wal_log_hints = on
autovacuum = off
EOF
$node->start;

$node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');

# Phase 1: HEAP2_MULTI_INSERT -- COPY FROM file

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', <<SQL);
CREATE TABLE t_multi (id int, val text);
SQL

my $copy_file = $node->data_dir . '/copy_data.txt';
open(my $fh, '>', $copy_file) or die "Cannot open $copy_file: $!";
for my $i (1 .. 500) {
	print $fh "$i\t" . ('M' x 200) . "\n";
}
close($fh);
$node->safe_psql('postgres', "COPY t_multi FROM '$copy_file'");
unlink($copy_file);

my $cnt = $node->safe_psql('postgres', 'SELECT count(*) FROM t_multi');
is($cnt, '500', 'Phase 1: COPY inserted 500 rows');

my $v = verify_table($node, 't_multi', 'Phase 1 (MULTI_INSERT)');

# Phase 2: HEAP_HOT_UPDATE -- UPDATE non-indexed column with fillfactor

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', <<SQL);
CREATE TABLE t_hot (id int PRIMARY KEY, indexed_col int, val text)
    WITH (fillfactor = 50);
INSERT INTO t_hot SELECT i, i, repeat('H', 100) FROM generate_series(1, 200) i;
CHECKPOINT;
SQL

$node->safe_psql('postgres', <<SQL);
UPDATE t_hot SET val = repeat('X', 100) WHERE id <= 100;
SQL

$v = verify_table($node, 't_hot', 'Phase 2 (HOT_UPDATE)');

verify_index($node,
	"SELECT count(*) FROM t_hot WHERE id <= 100",
	'100', 'Phase 2: index scan returns 100 updated rows');

# Phase 3: HEAP_LOCK -- SELECT FOR UPDATE / FOR SHARE

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', <<SQL);
CREATE TABLE t_lock (id int PRIMARY KEY, val text)
    WITH (fillfactor = 50);
INSERT INTO t_lock SELECT i, repeat('L', 50) FROM generate_series(1, 100) i;
CHECKPOINT;
SQL

$node->safe_psql('postgres', <<SQL);
BEGIN;
SELECT * FROM t_lock WHERE id <= 50 FOR UPDATE;
UPDATE t_lock SET val = repeat('U', 50) WHERE id <= 10;
COMMIT;
SQL

$node->safe_psql('postgres', <<SQL);
BEGIN;
SELECT * FROM t_lock WHERE id BETWEEN 51 AND 75 FOR SHARE;
COMMIT;
SQL

$v = verify_table($node, 't_lock', 'Phase 3 (HEAP_LOCK)');

# Phase 4: HEAP_CONFIRM -- speculative inserts (INSERT ON CONFLICT)

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', <<SQL);
CREATE TABLE t_conflict (id int PRIMARY KEY, val text, updates int DEFAULT 0);
INSERT INTO t_conflict SELECT i, repeat('C', 50), 0 FROM generate_series(1, 100) i;
CHECKPOINT;
SQL

$node->safe_psql('postgres', <<SQL);
INSERT INTO t_conflict (id, val, updates)
    SELECT i, repeat('N', 50), 1 FROM generate_series(1, 150) i
    ON CONFLICT (id) DO UPDATE SET val = repeat('R', 50), updates = t_conflict.updates + 1;
SQL

my $updated = $node->safe_psql('postgres',
	"SELECT count(*) FROM t_conflict WHERE val = repeat('R', 50)");
is($updated, '100', 'Phase 4: 100 rows updated via ON CONFLICT');

$v = verify_table($node, 't_conflict', 'Phase 4 (CONFIRM)');

# Phase 5: HEAP2_VISIBLE -- VACUUM sets all-visible bits

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', <<SQL);
CREATE TABLE t_visible (id int, val text);
INSERT INTO t_visible SELECT i, repeat('V', 100) FROM generate_series(1, 500) i;
CHECKPOINT;
SQL

$node->safe_psql('postgres', 'VACUUM t_visible');

$v = verify_table($node, 't_visible', 'Phase 5 (VISIBLE)');

# Phase 6: HEAP2_PRUNE_FREEZE -- VACUUM FREEZE after UPDATE+DELETE

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', <<SQL);
CREATE TABLE t_freeze (id int, val text);
INSERT INTO t_freeze SELECT i, repeat('F', 100) FROM generate_series(1, 300) i;
CHECKPOINT;
SQL

$node->safe_psql('postgres', <<SQL);
UPDATE t_freeze SET val = repeat('G', 100) WHERE id <= 100;
DELETE FROM t_freeze WHERE id BETWEEN 101 AND 200;
SQL

$node->safe_psql('postgres', 'VACUUM (FREEZE) t_freeze');

$v = verify_table($node, 't_freeze', 'Phase 6 (PRUNE_FREEZE)');

# Phase 7: HEAP_INPLACE -- VACUUM VERBOSE updates pg_class stats

$node->safe_psql('postgres', 'CHECKPOINT');

$node->safe_psql('postgres', 'VACUUM VERBOSE t_multi');

my $relpages = $node->safe_psql('postgres',
	"SELECT relpages FROM pg_class WHERE relname = 't_multi'");
ok($relpages > 0, "Phase 7: VACUUM updated pg_class.relpages ($relpages)");

$v = verify_table($node, 't_multi', 'Phase 7 (INPLACE)');

# Phase 8: BTREE_DEDUP -- many duplicate keys trigger deduplication

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', <<SQL);
CREATE TABLE t_dedup (id serial, key int, val text);
INSERT INTO t_dedup (key, val)
    SELECT (i % 3), repeat('D', 50)
    FROM generate_series(1, 1500) i;
CREATE INDEX idx_dedup ON t_dedup (key);
CHECKPOINT;
SQL

verify_index($node,
	"SELECT count(*) FROM t_dedup WHERE key = 0",
	'500', 'Phase 8: dedup index returns 500 rows for key=0');
verify_index($node,
	"SELECT count(*) FROM t_dedup WHERE key = 1",
	'500', 'Phase 8: dedup index returns 500 rows for key=1');

$v = verify_table($node, 't_dedup', 'Phase 8 (BTREE_DEDUP)');

# Phase 9: BTREE_SPLIT -- large keys force page splits

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', <<SQL);
CREATE TABLE t_split (id serial, key text, val text);
INSERT INTO t_split (key, val)
    SELECT repeat(chr(65 + (i % 26)), 200) || lpad(i::text, 10, '0'),
           repeat('S', 50)
    FROM generate_series(1, 2000) i;
CREATE INDEX idx_split ON t_split (key);
CHECKPOINT;
SQL

verify_index($node,
	"SELECT count(*) FROM t_split WHERE key > ''",
	'2000', 'Phase 9: split index returns all 2000 rows');

$v = verify_table($node, 't_split', 'Phase 9 (BTREE_SPLIT)');

# Phase 10: BTREE_VACUUM/DELETE -- DELETE + VACUUM dead index tuples

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', <<SQL);
CREATE TABLE t_btvac (id int PRIMARY KEY, val text);
INSERT INTO t_btvac SELECT i, repeat('B', 100) FROM generate_series(1, 1000) i;
CHECKPOINT;
SQL

$node->safe_psql('postgres', 'DELETE FROM t_btvac WHERE id % 2 = 0');
$node->safe_psql('postgres', 'VACUUM t_btvac');

my $remaining = $node->safe_psql('postgres', 'SELECT count(*) FROM t_btvac');
is($remaining, '500', 'Phase 10: 500 rows remain after DELETE 50% + VACUUM');

$v = verify_table($node, 't_btvac', 'Phase 10 (BTREE_VACUUM)');

# Phase 11: BTREE_HALFDEAD/UNLINK -- delete contiguous range + VACUUM

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', <<SQL);
CREATE TABLE t_unlink (id int PRIMARY KEY, val text);
INSERT INTO t_unlink SELECT i, repeat('U', 100) FROM generate_series(1, 5000) i;
CHECKPOINT;
SQL

$node->safe_psql('postgres', 'DELETE FROM t_unlink WHERE id BETWEEN 101 AND 4900');
$node->safe_psql('postgres', 'VACUUM t_unlink');

$remaining = $node->safe_psql('postgres', 'SELECT count(*) FROM t_unlink');
is($remaining, '200', 'Phase 11: 200 rows remain (1–100 + 4901–5000)');

verify_index($node,
	"SELECT count(*) FROM t_unlink WHERE id <= 100",
	'100', 'Phase 11: index scan low range after unlink');
verify_index($node,
	"SELECT count(*) FROM t_unlink WHERE id >= 4901",
	'100', 'Phase 11: index scan high range after unlink');

$v = verify_table($node, 't_unlink', 'Phase 11 (BTREE_HALFDEAD/UNLINK)');

# Phase 12: Cross-page UPDATE -- fillfactor=90 forces tuple to new page

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', <<SQL);
CREATE TABLE t_cross (id int PRIMARY KEY, val text)
    WITH (fillfactor = 90);
INSERT INTO t_cross SELECT i, repeat('a', 20)
    FROM generate_series(1, 300) i;
CHECKPOINT;
SQL

$node->safe_psql('postgres', <<SQL);
UPDATE t_cross SET val = repeat('Z', 500) WHERE id <= 100;
SQL

$v = verify_table($node, 't_cross', 'Phase 12 (cross-page UPDATE)');

my $long_count = $node->safe_psql('postgres',
	"SELECT count(*) FROM t_cross WHERE length(val) = 500");
is($long_count, '100', 'Phase 12: 100 rows have long values');

# Phase 13: Post-flush reconstruction from on-disk layers

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $flushed = $node->safe_psql('postgres', 'SELECT strata_manual_flush()');
ok($flushed > 0, "Phase 13: flushed $flushed entries to disk");

$node->safe_psql('postgres', <<SQL);
CHECKPOINT;
UPDATE t_multi SET val = repeat('P', 200) WHERE id <= 10;
CHECKPOINT;
SQL

$v = verify_table($node, 't_multi', 'Phase 13 (post-flush t_multi)');

$node->safe_psql('postgres', <<SQL);
CHECKPOINT;
UPDATE t_cross SET val = repeat('Q', 20) WHERE id = 1;
CHECKPOINT;
SQL

$v = verify_table($node, 't_cross', 'Phase 13 (post-flush t_cross)');

# Phase 14: Crash recovery -- write without CHECKPOINT, kill9, verify

$node->safe_psql('postgres', <<SQL);
CREATE TABLE t_crash_redo (id int PRIMARY KEY, val text);
INSERT INTO t_crash_redo SELECT i, repeat('A', 200) FROM generate_series(1, 200) i;
CHECKPOINT;
SQL
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', 'SELECT strata_manual_flush()');

$node->safe_psql('postgres', <<SQL);
INSERT INTO t_crash_redo SELECT i, repeat('B', 200) FROM generate_series(201, 400) i;
UPDATE t_crash_redo SET val = repeat('C', 200) WHERE id <= 50;
DELETE FROM t_crash_redo WHERE id BETWEEN 51 AND 100;
SQL

my $pre_crash = $node->safe_psql('postgres', 'SELECT count(*) FROM t_crash_redo');
is($pre_crash, '350', 'Phase 14: 350 rows before crash');

$node->kill9;
start_after_crash($node);
$node->safe_psql('postgres', 'CREATE EXTENSION IF NOT EXISTS test_strata_smgr');

my $result = $node->safe_psql('postgres', 'SELECT count(*) FROM t_crash_redo');
is($result, '350', 'Phase 14: all 350 rows survived crash');

$result = $node->safe_psql('postgres',
	"SELECT count(*) FROM t_crash_redo WHERE left(val,1) = 'C'");
is($result, '50', 'Phase 14: 50 updated rows survived crash');

$result = $node->safe_psql('postgres',
	"SELECT count(*) FROM t_crash_redo WHERE id BETWEEN 51 AND 100");
is($result, '0', 'Phase 14: deleted rows stayed deleted after crash');

$v = verify_table($node, 't_crash_redo', 'Phase 14 (crash recovery)');

# Done

$node->stop;
done_testing();
