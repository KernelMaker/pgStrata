# Copyright (c) 2026, pgStrata Contributors
#
# Time Travel edge cases: version chains, delete+reinsert same PK,
# write blocking completeness, concurrent writes, future tables, empty
# tables, CTEs, prepared statements, views, rapid timestamp switching,
# pg_relation_size / nblocks / dbsize, flush and crash recovery.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('tt_edge');
$node->init;
$node->append_conf('postgresql.conf', <<EOF);
strata_enabled = on
strata_verify_reads = error
io_method = sync
EOF
$node->start;

$node->safe_psql('postgres',
	'CREATE EXTENSION test_strata_smgr');

my $result;
my ($ret, $stdout, $stderr);


# T1: Version chain -- multiple updates to same row
# Update a single row 4 times across 4 timestamps.
# TT to each intermediate timestamp should see the correct version.

$node->safe_psql('postgres', q{
	CREATE TABLE version_chain (id int PRIMARY KEY, val text, ver int);
	INSERT INTO version_chain VALUES (1, 'v0', 0);
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_v0 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres',
	q{UPDATE version_chain SET val = 'v1', ver = 1 WHERE id = 1});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_v1 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres',
	q{UPDATE version_chain SET val = 'v2', ver = 2 WHERE id = 1});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_v2 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres',
	q{UPDATE version_chain SET val = 'v3', ver = 3 WHERE id = 1});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_v3 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_v0';
	SELECT val, ver FROM version_chain WHERE id = 1;
});
is($result, 'v0|0', 'T1: TT@v0 sees original version');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_v1';
	SELECT val, ver FROM version_chain WHERE id = 1;
});
is($result, 'v1|1', 'T1: TT@v1 sees first update');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_v2';
	SELECT val, ver FROM version_chain WHERE id = 1;
});
is($result, 'v2|2', 'T1: TT@v2 sees second update');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_v3';
	SELECT val, ver FROM version_chain WHERE id = 1;
});
is($result, 'v3|3', 'T1: TT@v3 sees third update');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_v2';
	SELECT count(*) FROM version_chain;
});
is($result, '1', 'T1: exactly 1 row at intermediate version');


# T2: DELETE + re-INSERT same PK
# Row deleted then re-inserted with same PK but different data.
# Each timestamp should see the correct state.

$node->safe_psql('postgres', q{
	CREATE TABLE reinsert_test (id int PRIMARY KEY, val text);
	INSERT INTO reinsert_test VALUES (1, 'original');
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_ri1 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres',
	q{DELETE FROM reinsert_test WHERE id = 1});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_ri2 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres',
	q{INSERT INTO reinsert_test VALUES (1, 'reinserted')});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_ri3 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_ri1';
	SELECT val FROM reinsert_test WHERE id = 1;
});
is($result, 'original', 'T2: TT@ts1 sees original row');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_ri2';
	SELECT count(*) FROM reinsert_test WHERE id = 1;
});
is($result, '0', 'T2: TT@ts2 row deleted');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_ri3';
	SELECT val FROM reinsert_test WHERE id = 1;
});
is($result, 'reinserted', 'T2: TT@ts3 sees re-inserted row');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_ri3';
	SELECT count(*) FROM reinsert_test;
});
is($result, '1', 'T2: TT@ts3 exactly 1 row (no ghost)');


# T3: Write blocking completeness
# Verify that all write operations are blocked in TT mode,
# not just INSERT and CREATE TABLE.

$node->safe_psql('postgres', q{
	CREATE TABLE block_test (id int PRIMARY KEY, val text);
	INSERT INTO block_test VALUES (1, 'a'), (2, 'b');
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_block = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

($ret, $stdout, $stderr) = $node->psql('postgres', qq{
	SET strata.travel_time = '$ts_block';
	UPDATE block_test SET val = 'fail' WHERE id = 1;
});
ok($ret != 0, 'T3: UPDATE blocked in TT mode');
like($stderr, qr/read-only/, 'T3: UPDATE error mentions read-only');

($ret, $stdout, $stderr) = $node->psql('postgres', qq{
	SET strata.travel_time = '$ts_block';
	DELETE FROM block_test WHERE id = 1;
});
ok($ret != 0, 'T3: DELETE blocked in TT mode');

($ret, $stdout, $stderr) = $node->psql('postgres', qq{
	SET strata.travel_time = '$ts_block';
	TRUNCATE block_test;
});
ok($ret != 0, 'T3: TRUNCATE blocked in TT mode');

($ret, $stdout, $stderr) = $node->psql('postgres', qq{
	SET strata.travel_time = '$ts_block';
	CREATE INDEX block_idx ON block_test (val);
});
ok($ret != 0, 'T3: CREATE INDEX blocked in TT mode');

($ret, $stdout, $stderr) = $node->psql('postgres', qq{
	SET strata.travel_time = '$ts_block';
	COPY block_test FROM STDIN;
});
ok($ret != 0, 'T3: COPY FROM blocked in TT mode');

($ret, $stdout, $stderr) = $node->psql('postgres', qq{
	SET strata.travel_time = '$ts_block';
	DROP TABLE block_test;
});
ok($ret != 0, 'T3: DROP TABLE blocked in TT mode');

($ret, $stdout, $stderr) = $node->psql('postgres', qq{
	SET strata.travel_time = '$ts_block';
	ALTER TABLE block_test ADD COLUMN extra int;
});
ok($ret != 0, 'T3: ALTER TABLE blocked in TT mode');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_block';
	SELECT count(*) FROM block_test;
});
is($result, '2', 'T3: SELECT still works in TT mode');


# T4: Concurrent writes during TT session
# One session is in TT mode; another session writes new data.
# The TT session should be completely isolated from the writes.

$node->safe_psql('postgres', q{
	CREATE TABLE concurrent_test (id int PRIMARY KEY, val text);
	INSERT INTO concurrent_test VALUES (1, 'initial');
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_conc = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

# Start TT session
my $bg_tt = $node->background_psql('postgres');
$bg_tt->query_safe("SET client_min_messages = warning");
$bg_tt->query_safe("SET strata.travel_time = '$ts_conc'");

my $r = $bg_tt->query_safe("SELECT count(*) FROM concurrent_test");
chomp $r;
is($r, '1', 'T4: TT session initially sees 1 row');

# Normal session inserts more data
$node->safe_psql('postgres',
	q{INSERT INTO concurrent_test VALUES (2, 'concurrent_insert')});
$node->safe_psql('postgres',
	q{UPDATE concurrent_test SET val = 'modified' WHERE id = 1});
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

$r = $bg_tt->query_safe("SELECT count(*) FROM concurrent_test");
chomp $r;
is($r, '1', 'T4: TT session still sees 1 row after concurrent insert');

$r = $bg_tt->query_safe("SELECT val FROM concurrent_test WHERE id = 1");
chomp $r;
is($r, 'initial', 'T4: TT session sees original value despite concurrent update');

$bg_tt->quit;

$result = $node->safe_psql('postgres',
	'SELECT count(*) FROM concurrent_test');
is($result, '2', 'T4: normal session sees 2 rows');


# T5: Table created after TT target -- should not exist

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_before_create = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres', q{
	CREATE TABLE future_table (id int PRIMARY KEY, val text);
	INSERT INTO future_table VALUES (1, 'future');
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

($ret, $stdout, $stderr) = $node->psql('postgres', qq{
	SET strata.travel_time = '$ts_before_create';
	SELECT * FROM future_table;
});
ok($ret != 0, 'T5: table created after TT target does not exist');
like($stderr, qr/does not exist/,
	'T5: error mentions table does not exist');


# T6: Empty table at historical timestamp

$node->safe_psql('postgres', q{
	CREATE TABLE empty_test (id int PRIMARY KEY, val text);
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_empty = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres', q{
	INSERT INTO empty_test VALUES (1, 'data'), (2, 'more');
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_notempty = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_empty';
	SELECT count(*) FROM empty_test;
});
is($result, '0', 'T6: TT sees empty table (0 rows)');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_notempty';
	SELECT count(*) FROM empty_test;
});
is($result, '2', 'T6: TT sees 2 rows at later timestamp');


# T7: CTEs (WITH queries) in TT mode
# Common Table Expressions exercise a different executor path.

$node->safe_psql('postgres', q{
	CREATE TABLE cte_test (id int PRIMARY KEY, val int, grp text);
	INSERT INTO cte_test VALUES
		(1, 10, 'A'), (2, 20, 'A'), (3, 30, 'B'),
		(4, 40, 'B'), (5, 50, 'B');
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_cte1 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres', q{
	INSERT INTO cte_test VALUES (6, 60, 'A'), (7, 70, 'C');
	DELETE FROM cte_test WHERE id = 3;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_cte2 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_cte1';
	WITH totals AS (
		SELECT grp, sum(val)::text AS total
		FROM cte_test GROUP BY grp
	)
	SELECT grp, total FROM totals ORDER BY grp;
});
is($result, "A|30\nB|120", 'T7: CTE GROUP BY at ts1 correct');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_cte1';
	WITH RECURSIVE nums AS (
		SELECT 1 AS n
		UNION ALL
		SELECT n + 1 FROM nums WHERE n < 5
	)
	SELECT count(*) FROM cte_test t
	JOIN nums ON t.id = nums.n;
});
is($result, '5', 'T7: recursive CTE join at ts1 returns 5 rows');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_cte2';
	WITH grp_counts AS (
		SELECT grp, count(*) AS cnt
		FROM cte_test GROUP BY grp
	)
	SELECT grp, cnt::text FROM grp_counts ORDER BY grp;
});
is($result, "A|3\nB|2\nC|1", 'T7: CTE at ts2 sees changes (A:3, B:2, C:1)');


# T8: Prepared statements in TT mode
# PREPARE + EXECUTE exercises plan caching with the TT snapshot.

my $bg_prep = $node->background_psql('postgres');
$bg_prep->query_safe("SET client_min_messages = warning");

# Prepare a statement in normal mode
$bg_prep->query_safe(
	"PREPARE tt_query(int) AS SELECT val FROM version_chain WHERE id = \$1");

$bg_prep->query_safe("SET strata.travel_time = '$ts_v1'");
$r = $bg_prep->query_safe("EXECUTE tt_query(1)");
chomp $r;
is($r, 'v1', 'T8: EXECUTE prepared stmt at TT@v1 returns v1');

$bg_prep->query_safe("SET strata.travel_time = '$ts_v0'");
$r = $bg_prep->query_safe("EXECUTE tt_query(1)");
chomp $r;
is($r, 'v0', 'T8: EXECUTE prepared stmt at TT@v0 returns v0');

$bg_prep->query_safe("RESET strata.travel_time");
$r = $bg_prep->query_safe("EXECUTE tt_query(1)");
chomp $r;
is($r, 'v3', 'T8: EXECUTE prepared stmt in normal mode returns current (v3)');

$bg_prep->quit;


# T9: Views at historical timestamps
# A view defined at one timestamp should resolve correctly
# in TT mode.  Also test a view created AFTER the TT target.

$node->safe_psql('postgres', q{
	CREATE TABLE view_base (id int PRIMARY KEY, val text, score int);
	INSERT INTO view_base VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30);
	CREATE VIEW high_scores AS
		SELECT id, val, score FROM view_base WHERE score >= 20;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_view1 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres', q{
	INSERT INTO view_base VALUES (4, 'd', 40);
	UPDATE view_base SET score = 5 WHERE id = 2;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_view2 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_view1';
	SELECT id FROM high_scores ORDER BY id;
});
is($result, "2\n3", 'T9: view at ts1 shows ids 2,3 (score >= 20)');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_view2';
	SELECT id FROM high_scores ORDER BY id;
});
is($result, "3\n4", 'T9: view at ts2 shows ids 3,4 (id=2 dropped, id=4 added)');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_view1';
	SELECT count(*) FROM high_scores;
});
is($result, '2', 'T9: view count at ts1 is 2');


# T10: Rapid timestamp switching (stress local buffer flush)
# Switch timestamps many times in a single session to stress-test
# StrataTimeTravelFlushLocalBuffers().

$node->safe_psql('postgres', q{
	CREATE TABLE rapid_test (id int PRIMARY KEY, val text);
	INSERT INTO rapid_test VALUES (1, 'stable');
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_rapid_base = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

# Add rows one at a time with timestamps between each
my @ts_rapid;
for my $i (2 .. 6) {
	$node->safe_psql('postgres',
		"INSERT INTO rapid_test VALUES ($i, 'row_$i')");
	$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
	my $ts = $node->safe_psql('postgres',
		"SELECT clock_timestamp()::timestamptz::text");
	push @ts_rapid, $ts;
	sleep 1;
}

my $bg_rapid = $node->background_psql('postgres');
$bg_rapid->query_safe("SET client_min_messages = warning");

# 35-39. Rapidly cycle through timestamps, verifying row count at each
my $all_ok = 1;
for my $i (0 .. $#ts_rapid) {
	my $expected = $i + 2;  # base has 1 row, each ts adds 1 more
	$bg_rapid->query_safe("SET strata.travel_time = '$ts_rapid[$i]'");
	$r = $bg_rapid->query_safe("SELECT count(*) FROM rapid_test");
	chomp $r;
	if ($r ne "$expected") {
		$all_ok = 0;
		diag("rapid cycle $i: expected $expected, got $r");
	}
}
ok($all_ok, 'T10: rapid switching -- all 5 timestamp cycles correct');

$all_ok = 1;
for my $i (reverse 0 .. $#ts_rapid) {
	my $expected = $i + 2;
	$bg_rapid->query_safe("SET strata.travel_time = '$ts_rapid[$i]'");
	$r = $bg_rapid->query_safe("SELECT count(*) FROM rapid_test");
	chomp $r;
	if ($r ne "$expected") {
		$all_ok = 0;
		diag("rapid reverse $i: expected $expected, got $r");
	}
}
ok($all_ok, 'T10: rapid switching -- reverse cycle correct');

$bg_rapid->query_safe("SET strata.travel_time = '$ts_rapid_base'");
$r = $bg_rapid->query_safe("SELECT count(*) FROM rapid_test");
chomp $r;
is($r, '1', 'T10: rapid switching -- base timestamp still shows 1 row');

$bg_rapid->query_safe("RESET strata.travel_time");
$r = $bg_rapid->query_safe("SELECT count(*) FROM rapid_test");
chomp $r;
is($r, '6', 'T10: normal mode after rapid switching shows all 6 rows');

$bg_rapid->quit;


# T11: pg_relation_size / nblocks at historical timestamps
# Verify that table size (nblocks) is correct at historical
# timestamps.  A table that grows between timestamps should
# report its historical size.

$node->safe_psql('postgres', q{
	CREATE TABLE nblocks_test (id int, payload text);
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_nblk_empty = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

# Insert 500 rows with wide payload to span multiple pages
$node->safe_psql('postgres', q{
	INSERT INTO nblocks_test
	SELECT g, repeat('A', 300) FROM generate_series(1, 500) g;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_nblk_500 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

# Insert 500 more rows
$node->safe_psql('postgres', q{
	INSERT INTO nblocks_test
	SELECT g, repeat('B', 300) FROM generate_series(501, 1000) g;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_nblk_1000 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

# Get current sizes for comparison
my $size_current = $node->safe_psql('postgres',
	"SELECT pg_relation_size('nblocks_test')::bigint");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_nblk_500';
	SELECT pg_relation_size('nblocks_test')::bigint;
});
ok($result > 0 && $result < $size_current,
	"T11: pg_relation_size at 500 rows ($result) < current ($size_current)");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_nblk_500';
	SELECT count(*) FROM nblocks_test;
});
is($result, '500', 'T11: TT@500rows sees 500 rows');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_nblk_1000';
	SELECT count(*) FROM nblocks_test;
});
is($result, '1000', 'T11: TT@1000rows sees 1000 rows');

my $size_500 = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_nblk_500';
	SELECT pg_relation_size('nblocks_test')::bigint;
});
my $size_1000 = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_nblk_1000';
	SELECT pg_relation_size('nblocks_test')::bigint;
});
ok($size_1000 >= $size_500,
	"T11: size at 1000 rows ($size_1000) >= size at 500 rows ($size_500)");


# T11b: pg_database_size / pg_tablespace_size in TT mode
# These functions compute sizes from the historical catalog in TT mode
# (scanning pg_class at the target LSN) instead of using stat() on
# filesystem directories.
#
# Proof strategy: the database size difference between the 500-row and
# 1000-row timestamps must equal the relation size difference, because
# nblocks_test is the only table that changed between the two timestamps.

my $dbsize_500 = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_nblk_500';
	SELECT pg_database_size(current_database())::bigint;
});
my $dbsize_1000 = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_nblk_1000';
	SELECT pg_database_size(current_database())::bigint;
});
my $dbsize_diff = $dbsize_1000 - $dbsize_500;
my $relsize_diff = $size_1000 - $size_500;
is($dbsize_diff, $relsize_diff,
	"T11b: pg_database_size diff ($dbsize_diff) == pg_relation_size diff ($relsize_diff)");

# pg_tablespace_size: same cross-check
my $tblspc_500 = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_nblk_500';
	SELECT pg_tablespace_size('pg_default')::bigint;
});
my $tblspc_1000 = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_nblk_1000';
	SELECT pg_tablespace_size('pg_default')::bigint;
});
my $tblspc_diff = $tblspc_1000 - $tblspc_500;
is($tblspc_diff, $relsize_diff,
	"T11b: pg_tablespace_size diff ($tblspc_diff) == pg_relation_size diff ($relsize_diff)");

# pg_database_size for other database errors in TT mode
($ret, $stdout, $stderr) = $node->psql('postgres', qq{
	SET strata.travel_time = '$ts_nblk_500';
	SELECT pg_database_size('template1');
});
ok($ret != 0,
	'T11b: pg_database_size for other database errors in TT mode');
like($stderr, qr/not supported in Time Travel mode/,
	'T11b: pg_database_size cross-db error message correct');


# T12: Flush + crash recovery with edge-case data

$node->safe_psql('postgres', 'SELECT strata_flush()');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_v2';
	SELECT val, ver FROM version_chain WHERE id = 1;
});
is($result, 'v2|2', 'T12: after flush -- version chain v2 correct');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_ri3';
	SELECT val FROM reinsert_test WHERE id = 1;
});
is($result, 'reinserted', 'T12: after flush -- re-inserted row correct');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_view1';
	SELECT count(*) FROM high_scores;
});
is($result, '2', 'T12: after flush -- view count at ts1 correct');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_nblk_500';
	SELECT count(*) FROM nblocks_test;
});
is($result, '500', 'T12: after flush -- nblocks_test has 500 rows');

# Crash and recover
$node->stop('immediate');
$node->start;

$node->safe_psql('postgres',
	'CREATE EXTENSION IF NOT EXISTS test_strata_smgr');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

$result = $node->safe_psql('postgres',
	"SELECT strata_ts_lsn_lookup('$ts_v1')");
ok($result ne '',
	"T12: ts-lsn lookup works after crash (LSN: $result)");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_v1';
	SELECT val, ver FROM version_chain WHERE id = 1;
});
is($result, 'v1|1', 'T12: after crash -- version chain v1 correct');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_ri2';
	SELECT count(*) FROM reinsert_test WHERE id = 1;
});
is($result, '0', 'T12: after crash -- deleted row still invisible at ts2');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_cte1';
	WITH totals AS (
		SELECT grp, sum(val)::text AS total
		FROM cte_test GROUP BY grp
	)
	SELECT grp, total FROM totals ORDER BY grp;
});
is($result, "A|30\nB|120", 'T12: after crash -- CTE at ts1 correct');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_view2';
	SELECT id FROM high_scores ORDER BY id;
});
is($result, "3\n4", 'T12: after crash -- view at ts2 correct');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_rapid_base';
	SELECT count(*) FROM rapid_test;
});
is($result, '1', 'T12: after crash -- rapid_test base has 1 row');


# Done

$node->stop;
done_testing();
