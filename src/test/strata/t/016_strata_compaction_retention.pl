# Copyright (c) 2026, pgStrata Contributors
#
# Compaction verification: L0->L1 correctness, byte-for-byte page match,
# version chain preservation, CLOG/TT/ts-lsn survival, crash recovery
# from manifest, second-round compaction, and auto-triggered pipeline.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

# Helpers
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
	# CHECKPOINT flushes dirty buffers to md.c so mdreadv sees real pages
	$node->safe_psql('postgres', "CHECKPOINT");
	$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
	my $row = $node->safe_psql('postgres',
		"SELECT * FROM strata_verify_relation($spc, $db, $rel, $fork)");
	my @cols = split(/\|/, $row);
	return {
		total     => $cols[0],
		matching  => $cols[1],
		mismatched => $cols[2],
		strata_missing => $cols[3],
		strata_nblocks => $cols[4],
		md_nblocks     => $cols[5],
	};
}

my $node = PostgreSQL::Test::Cluster->new('compaction');
$node->init;
$node->append_conf('postgresql.conf', qq{
strata_enabled = on
strata_verify_reads = error
shared_preload_libraries = 'test_strata_smgr'
strata_pool_size_mb = 64
strata_num_pools = 4
strata_l0_compaction_trigger = 0
io_method = sync
});
$node->start;

$node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');

# Section 1: Basic compaction

$node->safe_psql('postgres',
	'CREATE TABLE compact_test (id int PRIMARY KEY, val int, payload text)');

# Insert data and flush 5 times to produce L0 files
for my $round (1 .. 5)
{
	$node->safe_psql('postgres', qq{
		INSERT INTO compact_test
		SELECT i, $round * 1000 + i, repeat('x', 200)
		FROM generate_series(($round - 1) * 20 + 1, $round * 20) AS i
		ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, payload = EXCLUDED.payload;
	});
	$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
	$node->safe_psql('postgres', "SELECT strata_flush()");
}

my $l0_before = $node->safe_psql('postgres', 'SELECT strata_l0_count()');
my $l1_before = $node->safe_psql('postgres', 'SELECT strata_l1_count()');

ok($l0_before >= 5, "S1: at least 5 L0 files before compaction (got $l0_before)");
is($l1_before, '0', "S1: no L1 files before compaction");

my $count_before = $node->safe_psql('postgres', 'SELECT count(*) FROM compact_test');
my $sum_before = $node->safe_psql('postgres', 'SELECT sum(val) FROM compact_test');

my $compact_result = $node->safe_psql('postgres', 'SELECT strata_compact()');
ok($compact_result > 0, "S1: compaction produced $compact_result L1 files");

my $l0_after = $node->safe_psql('postgres', 'SELECT strata_l0_count()');
my $l1_after = $node->safe_psql('postgres', 'SELECT strata_l1_count()');

is($l0_after, '0', "S1: all L0 files consumed by compaction");
ok($l1_after > 0, "S1: L1 files created (got $l1_after)");

my $count_after = $node->safe_psql('postgres', 'SELECT count(*) FROM compact_test');
my $sum_after = $node->safe_psql('postgres', 'SELECT sum(val) FROM compact_test');
is($count_after, $count_before, "S1: row count unchanged after compaction");
is($sum_after, $sum_before, "S1: data values unchanged after compaction");

# Section 2: Byte-for-byte page verification after compaction

my ($spc, $db, $rel) = get_rel_info($node, 'compact_test');
my $v = verify_relation($node, $spc, $db, $rel, 0);
is($v->{mismatched}, 0, "S2: zero mismatched pages after compaction ($v->{total} total)");
is($v->{strata_missing}, 0, "S2: no missing pages after compaction");
is($v->{strata_nblocks}, $v->{md_nblocks},
	"S2: nblocks matches (strata=$v->{strata_nblocks}, md=$v->{md_nblocks})");

# Also verify the btree index
my ($ispc, $idb, $irel) = get_rel_info($node, 'compact_test_pkey');
my $iv = verify_relation($node, $ispc, $idb, $irel, 0);
is($iv->{mismatched}, 0, "S2: zero mismatched index pages ($iv->{total} total)");

# Section 3: Version chain preservation

# Update the same row across multiple flush cycles, then compact and verify
$node->safe_psql('postgres', "UPDATE compact_test SET val = 1 WHERE id = 1");
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', "SELECT strata_flush()");

$node->safe_psql('postgres', "UPDATE compact_test SET val = 2 WHERE id = 1");
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', "SELECT strata_flush()");

$node->safe_psql('postgres', "UPDATE compact_test SET val = 3 WHERE id = 1");
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', "SELECT strata_flush()");

my $versions_before = $node->safe_psql('postgres',
	"SELECT strata_total_versions($spc, $db, $rel, 0, 0)");

$node->safe_psql('postgres', 'SELECT strata_compact()');

my $versions_after = $node->safe_psql('postgres',
	"SELECT strata_total_versions($spc, $db, $rel, 0, 0)");
ok($versions_after >= $versions_before,
	"S3: version count preserved (before=$versions_before, after=$versions_after)");

my $val_now = $node->safe_psql('postgres', 'SELECT val FROM compact_test WHERE id = 1');
is($val_now, '3', "S3: latest version correct after compaction");

# Section 4: Multiple tables and indexes

$node->safe_psql('postgres', qq{
	CREATE TABLE multi_a (id serial PRIMARY KEY, data text);
	CREATE TABLE multi_b (id serial PRIMARY KEY, num int);
	CREATE INDEX multi_b_num_idx ON multi_b (num);
});

for my $round (1 .. 3)
{
	$node->safe_psql('postgres', qq{
		INSERT INTO multi_a (data) SELECT repeat('a', 100) FROM generate_series(1, 30);
		INSERT INTO multi_b (num) SELECT i FROM generate_series(($round-1)*50+1, $round*50) AS i;
	});
	$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
	$node->safe_psql('postgres', "SELECT strata_flush()");
}

my $a_count_pre = $node->safe_psql('postgres', 'SELECT count(*) FROM multi_a');
my $b_sum_pre = $node->safe_psql('postgres', 'SELECT sum(num) FROM multi_b');

$node->safe_psql('postgres', 'SELECT strata_compact()');
is($node->safe_psql('postgres', 'SELECT strata_l0_count()'), '0',
	"S4: L0=0 after compaction with multiple tables");

is($node->safe_psql('postgres', 'SELECT count(*) FROM multi_a'),
	$a_count_pre, "S4: multi_a row count preserved");
is($node->safe_psql('postgres', 'SELECT sum(num) FROM multi_b'),
	$b_sum_pre, "S4: multi_b sum preserved");

# Byte-for-byte verify all tables and indexes
my ($sa, $da, $ra) = get_rel_info($node, 'multi_a');
my $va = verify_relation($node, $sa, $da, $ra, 0);
is($va->{mismatched}, 0, "S4: multi_a zero mismatched pages ($va->{total} total)");

my ($sb, $dbi, $rb) = get_rel_info($node, 'multi_b');
my $vb = verify_relation($node, $sb, $dbi, $rb, 0);
is($vb->{mismatched}, 0, "S4: multi_b zero mismatched pages ($vb->{total} total)");

my ($si, $di, $ri) = get_rel_info($node, 'multi_b_num_idx');
my $vi = verify_relation($node, $si, $di, $ri, 0);
is($vi->{mismatched}, 0, "S4: multi_b_num_idx zero mismatched pages ($vi->{total} total)");

# Section 5: Overlapping updates across L0 files

$node->safe_psql('postgres',
	'CREATE TABLE overlap_test (id int PRIMARY KEY, counter int)');
$node->safe_psql('postgres',
	'INSERT INTO overlap_test SELECT i, 0 FROM generate_series(1, 10) AS i');
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', "SELECT strata_flush()");

for my $round (1 .. 5)
{
	$node->safe_psql('postgres',
		"UPDATE overlap_test SET counter = $round");
	$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
	$node->safe_psql('postgres', "SELECT strata_flush()");
}

$node->safe_psql('postgres', 'SELECT strata_compact()');

is($node->safe_psql('postgres',
	'SELECT count(*) FROM overlap_test WHERE counter = 5'),
	'10', "S5: all overlapping updates correctly merged (counter=5)");

my ($os, $od, $or_) = get_rel_info($node, 'overlap_test');
my $ov = verify_relation($node, $os, $od, $or_, 0);
is($ov->{mismatched}, 0, "S5: overlap_test zero mismatched pages");

# Section 6: CLOG visibility after compaction

$node->safe_psql('postgres', 'CREATE TABLE clog_test (id int)');
my $committed_xid = $node->safe_psql('postgres',
	"SELECT txid_current(); INSERT INTO clog_test VALUES (1)");

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', "SELECT strata_flush()");
$node->safe_psql('postgres', 'SELECT strata_compact()');

is($node->safe_psql('postgres', 'SELECT count(*) FROM clog_test'),
	'1', "S6: CLOG visibility correct after compaction");

is($node->safe_psql('postgres',
	"SELECT strata_clog_xid_status('$committed_xid')"),
	'committed', "S6: committed xid status preserved after compaction");

# Section 7: Time Travel at multiple historical points

$node->safe_psql('postgres',
	'CREATE TABLE tt_test (id int PRIMARY KEY, val text)');
$node->safe_psql('postgres',
	"INSERT INTO tt_test VALUES (1, 'version_a')");

my $ts1 = $node->safe_psql('postgres', "SELECT now()");
$node->safe_psql('postgres', "SELECT pg_sleep(0.1)");

$node->safe_psql('postgres',
	"UPDATE tt_test SET val = 'version_b' WHERE id = 1");
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', "SELECT strata_flush()");

my $ts2 = $node->safe_psql('postgres', "SELECT now()");
$node->safe_psql('postgres', "SELECT pg_sleep(0.1)");

$node->safe_psql('postgres',
	"UPDATE tt_test SET val = 'version_c' WHERE id = 1");
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', "SELECT strata_flush()");

my $ts3 = $node->safe_psql('postgres', "SELECT now()");
$node->safe_psql('postgres', "SELECT pg_sleep(0.1)");

$node->safe_psql('postgres',
	"UPDATE tt_test SET val = 'version_d' WHERE id = 1");
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', "SELECT strata_flush()");

# Compact all into L1
$node->safe_psql('postgres', 'SELECT strata_compact()');

is($node->safe_psql('postgres', 'SELECT val FROM tt_test WHERE id = 1'),
	'version_d', "S7: current value correct after compaction");

# Time Travel to each historical point (SET + query in same session)
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts1'; SELECT val FROM tt_test WHERE id = 1"),
	'version_a', "S7: TT to ts1 returns version_a after compaction");

is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts2'; SELECT val FROM tt_test WHERE id = 1"),
	'version_b', "S7: TT to ts2 returns version_b after compaction");

is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts3'; SELECT val FROM tt_test WHERE id = 1"),
	'version_c', "S7: TT to ts3 returns version_c after compaction");

# Section 8: ts-lsn index entries survive compaction

my $lsn1 = $node->safe_psql('postgres',
	"SELECT strata_ts_lsn_lookup('$ts1'::timestamptz)");
my $lsn2 = $node->safe_psql('postgres',
	"SELECT strata_ts_lsn_lookup('$ts2'::timestamptz)");
my $lsn3 = $node->safe_psql('postgres',
	"SELECT strata_ts_lsn_lookup('$ts3'::timestamptz)");

ok(defined $lsn1 && $lsn1 ne '', "S8: ts-lsn lookup for ts1 returns LSN after compaction");
ok(defined $lsn2 && $lsn2 ne '', "S8: ts-lsn lookup for ts2 returns LSN after compaction");
ok(defined $lsn3 && $lsn3 ne '', "S8: ts-lsn lookup for ts3 returns LSN after compaction");

# LSNs must be in ascending order
ok($lsn1 lt $lsn2, "S8: ts-lsn LSN order: lsn1 < lsn2");
ok($lsn2 lt $lsn3, "S8: ts-lsn LSN order: lsn2 < lsn3");

# Section 9: Crash recovery -- L1 reloaded from manifest

my $l1_pre_crash = $node->safe_psql('postgres', 'SELECT strata_l1_count()');
my $data_pre_crash = $node->safe_psql('postgres',
	'SELECT sum(val::int) FROM (
		SELECT val FROM compact_test
		UNION ALL SELECT counter FROM overlap_test
	) t');

$node->stop('immediate');
$node->start;
$node->safe_psql('postgres', 'CREATE EXTENSION IF NOT EXISTS test_strata_smgr');

my $l1_post_crash = $node->safe_psql('postgres', 'SELECT strata_l1_count()');
my $data_post_crash = $node->safe_psql('postgres',
	'SELECT sum(val::int) FROM (
		SELECT val FROM compact_test
		UNION ALL SELECT counter FROM overlap_test
	) t');

is($l1_post_crash, $l1_pre_crash, "S9: L1 count preserved after crash ($l1_pre_crash)");
is($data_post_crash, $data_pre_crash, "S9: data correct after crash recovery");

# TT still works after crash + manifest reload
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts2'; SELECT val FROM tt_test WHERE id = 1"),
	'version_b', "S9: TT works after crash + manifest reload");

# Section 10: Second compaction (new L0 merged with existing L1)

# CHECKPOINT flushes hint-bit WAL from post-crash reads so ingest worker can catch up
$node->safe_psql('postgres', "CHECKPOINT");
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");

for my $round (1 .. 3)
{
	$node->safe_psql('postgres', qq{
		INSERT INTO compact_test
		SELECT i, 9000 + i, repeat('y', 100)
		FROM generate_series(100 + ($round - 1) * 10 + 1, 100 + $round * 10) AS i
		ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, payload = EXCLUDED.payload;
	});
	$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
	$node->safe_psql('postgres', "SELECT strata_flush()");
}

my $l0_before2 = $node->safe_psql('postgres', 'SELECT strata_l0_count()');
ok($l0_before2 >= 3, "S10: new L0 files after more writes (got $l0_before2)");

my $data_before2 = $node->safe_psql('postgres', 'SELECT sum(val) FROM compact_test');

$node->safe_psql('postgres', 'SELECT strata_compact()');

is($node->safe_psql('postgres', 'SELECT strata_l0_count()'), '0',
	"S10: all L0 consumed by second compaction");
ok($node->safe_psql('postgres', 'SELECT strata_l1_count()') > 0,
	"S10: L1 files exist after second compaction");
is($node->safe_psql('postgres', 'SELECT sum(val) FROM compact_test'),
	$data_before2, "S10: data unchanged after second compaction");

# Byte-for-byte verify after second compaction
($spc, $db, $rel) = get_rel_info($node, 'compact_test');
$v = verify_relation($node, $spc, $db, $rel, 0);
is($v->{mismatched}, 0, "S10: zero mismatched pages after second compaction");

# Section 11: Many L0 files -- stress test with 10 flushes

$node->safe_psql('postgres',
	'CREATE TABLE stress_test (id int PRIMARY KEY, val int)');
$node->safe_psql('postgres',
	'INSERT INTO stress_test SELECT i, 0 FROM generate_series(1, 100) AS i');

for my $round (1 .. 10)
{
	$node->safe_psql('postgres',
		"UPDATE stress_test SET val = $round WHERE id <= 50");
	$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
	$node->safe_psql('postgres', "SELECT strata_flush()");
}

my $l0_stress = $node->safe_psql('postgres', 'SELECT strata_l0_count()');
ok($l0_stress >= 10, "S11: at least 10 L0 files before stress compaction (got $l0_stress)");

$node->safe_psql('postgres', 'SELECT strata_compact()');

is($node->safe_psql('postgres', 'SELECT strata_l0_count()'), '0',
	"S11: all L0 consumed by stress compaction");

my $stress_check = $node->safe_psql('postgres', qq{
	SELECT
		(SELECT count(*) FROM stress_test WHERE id <= 50 AND val = 10),
		(SELECT count(*) FROM stress_test WHERE id > 50 AND val = 0)
});
is($stress_check, '50|50', "S11: all stress data correct after compaction");

# Byte-for-byte verify
my ($ss, $sd, $sr) = get_rel_info($node, 'stress_test');
my $vs = verify_relation($node, $ss, $sd, $sr, 0);
is($vs->{mismatched}, 0, "S11: stress_test zero mismatched pages ($vs->{total} total)");

# Section 12: End-to-end auto-triggered compaction (3-worker pipeline)
#
# Exercises the full pipeline without any manual strata_wal_catch_up(),
# strata_flush(), or strata_compact() calls:
#   ingest worker fills pool → flush worker writes L0 → compact worker merges
#
# Uses a tiny pool (1MB) so the ingest worker hits pool-full quickly,
# triggering natural freeze+enqueue → flush → L0 accumulation → compaction.

$node->stop;

my $auto_node = PostgreSQL::Test::Cluster->new('auto_compact');
$auto_node->init;
$auto_node->append_conf('postgresql.conf', qq{
strata_enabled = on
strata_verify_reads = error
shared_preload_libraries = 'test_strata_smgr'
strata_pool_size_mb = 1
strata_num_pools = 6
strata_l0_compaction_trigger = 3
io_method = sync
});
$auto_node->start;
$auto_node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');

# Create a table and write enough data to fill the 1MB pool several times.
# Each round inserts ~200 rows with 200-byte payloads, plus UPDATE WAL
# overhead.  With a 1MB pool, each round should fill at least one pool,
# producing a natural flush → L0 file.  6 rounds should exceed the
# trigger (3) and cause the compact worker to auto-fire.
$auto_node->safe_psql('postgres',
	'CREATE TABLE auto_test (id int PRIMARY KEY, val int, payload text)');

for my $round (1 .. 6)
{
	$auto_node->safe_psql('postgres', qq{
		INSERT INTO auto_test
		SELECT i, $round, repeat('r', 200)
		FROM generate_series(($round - 1) * 200 + 1, $round * 200) AS i
		ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, payload = EXCLUDED.payload;
	});
}

# Wait for the full pipeline: ingest → flush → compact.
# Poll until L1 appears (compact worker has run).
my $waited = 0;
my $auto_l1 = 0;
while ($waited < 60)
{
	$auto_l1 = $auto_node->safe_psql('postgres', 'SELECT strata_l1_count()');
	last if $auto_l1 > 0;
	sleep(1);
	$waited++;
}

ok($auto_l1 > 0,
	"S12: compact worker auto-triggered, L1 created (L1=$auto_l1 after ${waited}s)");

my $auto_l0 = $auto_node->safe_psql('postgres', 'SELECT strata_l0_count()');
ok($auto_l0 < 3,
	"S12: L0 count below trigger after compaction (L0=$auto_l0)");

# Verify data correctness -- last round wrote val=6 for ids 1..200
is($auto_node->safe_psql('postgres', 'SELECT count(*) FROM auto_test'),
	'1200', "S12: total row count correct (1200)");
is($auto_node->safe_psql('postgres',
	'SELECT count(*) FROM auto_test WHERE val = 6'),
	'200', "S12: last round values correct (200 rows with val=6)");

# Byte-for-byte page verification
my ($as, $ad, $ar) = get_rel_info($auto_node, 'auto_test');
# CHECKPOINT to flush dirty PG buffers so md.c has current pages
$auto_node->safe_psql('postgres', "CHECKPOINT");
# Wait for ingest worker to catch up to the checkpoint WAL
$auto_node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $av = verify_relation($auto_node, $as, $ad, $ar, 0);
is($av->{mismatched}, 0,
	"S12: zero mismatched pages after auto-compaction ($av->{total} total)");

$auto_node->stop;

diag("Final state: auto-compact test completed");

done_testing();
