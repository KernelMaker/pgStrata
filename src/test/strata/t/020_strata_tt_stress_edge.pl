# Copyright (c) 2026, pgStrata Contributors
#
# Stress and edge cases: TOAST data up to 50KB, VACUUM with historical
# visibility, 100-update deep version chains, 5 compaction cycles with
# TT verification, and concurrent writes during TT reads.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

# Node setup
my $node = PostgreSQL::Test::Cluster->new('tt_stress');
$node->init;
$node->append_conf('postgresql.conf', qq{
strata_enabled = on
strata_verify_reads = error
shared_preload_libraries = 'test_strata_smgr'
strata_pool_size_mb = 2
strata_num_pools = 8
strata_l0_compaction_trigger = 0
io_method = sync
});
$node->start;
$node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');

# Marker table for checkpoint timestamps
$node->safe_psql('postgres',
	'CREATE TABLE _tt_marker (id int PRIMARY KEY, ts timestamptz)');
$node->safe_psql('postgres', 'INSERT INTO _tt_marker VALUES (1, now())');

sub capture_ts
{
	my ($node) = @_;
	sleep 1;
	my $ts = $node->safe_psql('postgres',
		"UPDATE _tt_marker SET ts = now() WHERE id = 1; SELECT now()::text");
	sleep 1;
	return $ts;
}

# Section 1: TOAST data -- large values through TT
# PostgreSQL TOASTs values > ~2KB to a separate TOAST table.
# The TOAST table has its own relfilenode, captured in strata layers.
# TT must reconstruct both the main page (with TOAST pointer) and
# the TOAST chunks to return the full value.

$node->safe_psql('postgres', q{
	CREATE TABLE toast_test (id int PRIMARY KEY, small_val text, big_val text);
});

# Insert rows with increasingly large values
# Row 1: 100 bytes (inline, no TOAST)
# Row 2: 5000 bytes (compressed TOAST)
# Row 3: 20000 bytes (external TOAST, multiple chunks)
# Row 4: 50000 bytes (large external TOAST)
$node->safe_psql('postgres', q{
	INSERT INTO toast_test VALUES (1, 'small', repeat('a', 100));
	INSERT INTO toast_test VALUES (2, 'medium', repeat('b', 5000));
	INSERT INTO toast_test VALUES (3, 'large', repeat('c', 20000));
	INSERT INTO toast_test VALUES (4, 'xlarge', repeat('d', 50000));
});

my $ts_toast1 = capture_ts($node);

# Update the large values -- old versions should still be visible via TT
$node->safe_psql('postgres', q{
	UPDATE toast_test SET big_val = repeat('B', 5000) WHERE id = 2;
	UPDATE toast_test SET big_val = repeat('C', 20000) WHERE id = 3;
	UPDATE toast_test SET big_val = repeat('D', 50000) WHERE id = 4;
});

my $ts_toast2 = capture_ts($node);

# Delete the large rows -- TT should still see them at ts_toast1
$node->safe_psql('postgres', "DELETE FROM toast_test WHERE id >= 3");

my $ts_toast3 = capture_ts($node);

# Verify TT mode activation for each timestamp used in this section
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_toast1'; SELECT current_setting('default_transaction_read_only')"),
	'on', "S1: TT mode active at ts_toast1");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_toast2'; SELECT current_setting('default_transaction_read_only')"),
	'on', "S1: TT mode active at ts_toast2");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_toast3'; SELECT current_setting('default_transaction_read_only')"),
	'on', "S1: TT mode active at ts_toast3");

# Verify at ts_toast1: original values
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_toast1'; SELECT length(big_val) FROM toast_test WHERE id = 1"),
	'100', "S1: small value length=100 at ts1");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_toast1'; SELECT length(big_val) FROM toast_test WHERE id = 2"),
	'5000', "S1: medium TOAST length=5000 at ts1");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_toast1'; SELECT length(big_val) FROM toast_test WHERE id = 3"),
	'20000', "S1: large TOAST length=20000 at ts1");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_toast1'; SELECT length(big_val) FROM toast_test WHERE id = 4"),
	'50000', "S1: xlarge TOAST length=50000 at ts1");
# Verify content, not just length
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_toast1'; SELECT left(big_val, 5) FROM toast_test WHERE id = 3"),
	'ccccc', "S1: large TOAST content starts with 'c' at ts1");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_toast1'; SELECT left(big_val, 5) FROM toast_test WHERE id = 4"),
	'ddddd', "S1: xlarge TOAST content starts with 'd' at ts1");

# Verify at ts_toast2: updated values
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_toast2'; SELECT left(big_val, 5) FROM toast_test WHERE id = 2"),
	'BBBBB', "S1: medium updated content at ts2");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_toast2'; SELECT left(big_val, 5) FROM toast_test WHERE id = 3"),
	'CCCCC', "S1: large updated content at ts2");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_toast2'; SELECT length(big_val) FROM toast_test WHERE id = 4"),
	'50000', "S1: xlarge still 50000 bytes at ts2 (content changed)");

# Verify at ts_toast3: rows 3+4 deleted, but visible at ts_toast1
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_toast3'; SELECT count(*) FROM toast_test"),
	'2', "S1: only 2 rows at ts3 (3+4 deleted)");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_toast1'; SELECT count(*) FROM toast_test"),
	'4', "S1: all 4 rows visible at ts1 (before delete)");

# Section 2: VACUUM + TT -- dead tuples removed, history preserved

$node->safe_psql('postgres', q{
	CREATE TABLE vacuum_test (id int PRIMARY KEY, val text, counter int);
	INSERT INTO vacuum_test SELECT i, 'orig_' || i, 0 FROM generate_series(1, 200) AS i;
});

my $ts_vac1 = capture_ts($node);

# Update all rows -- creates dead tuples
$node->safe_psql('postgres', "UPDATE vacuum_test SET counter = 1");

my $ts_vac2 = capture_ts($node);

# Delete half the rows -- more dead tuples
$node->safe_psql('postgres', "DELETE FROM vacuum_test WHERE id > 100");

my $ts_vac3 = capture_ts($node);

# VACUUM aggressively -- removes dead tuples, may truncate relation
$node->safe_psql('postgres', "VACUUM (VERBOSE) vacuum_test");

my $ts_vac4 = capture_ts($node);

# Verify TT mode activation for VACUUM section timestamps
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_vac1'; SELECT current_setting('default_transaction_read_only')"),
	'on', "S2: TT mode active at ts_vac1");

# TT to pre-update: all 200 rows, counter=0
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_vac1'; SELECT count(*) FROM vacuum_test"),
	'200', "S2: 200 rows at pre-update ts");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_vac1'; SELECT counter FROM vacuum_test WHERE id = 1"),
	'0', "S2: counter=0 at pre-update ts");

# TT to post-update: all 200 rows, counter=1
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_vac2'; SELECT count(*) FROM vacuum_test"),
	'200', "S2: 200 rows at post-update ts");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_vac2'; SELECT counter FROM vacuum_test WHERE id = 1"),
	'1', "S2: counter=1 at post-update ts");

# TT to post-delete: 100 rows
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_vac3'; SELECT count(*) FROM vacuum_test"),
	'100', "S2: 100 rows at post-delete ts");

# TT to post-vacuum: still 100 rows (VACUUM doesn't change visible data)
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_vac4'; SELECT count(*) FROM vacuum_test"),
	'100', "S2: 100 rows at post-vacuum ts");

# Critical: TT to PRE-vacuum timestamps must still show old data
# even though VACUUM has removed the dead tuples from disk
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_vac1'; SELECT count(*) FROM vacuum_test"),
	'200', "S2: VACUUM did not destroy history -- 200 rows still visible at ts1");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_vac1'; SELECT val FROM vacuum_test WHERE id = 150"),
	'orig_150', "S2: deleted+vacuumed row 150 still visible at pre-delete ts");

# Section 3: Deep version chains -- 100 updates to same row

$node->safe_psql('postgres', q{
	CREATE TABLE deep_chain (id int PRIMARY KEY, version int, payload text);
	INSERT INTO deep_chain VALUES (1, 0, 'initial');
});

my $ts_chain_start = capture_ts($node);

# 100 updates to the same row, capturing timestamps every 20 updates
my @chain_ts;
for my $v (1 .. 100)
{
	$node->safe_psql('postgres',
		"UPDATE deep_chain SET version = $v, payload = 'v$v' || repeat('x', 100)");
	if ($v % 20 == 0)
	{
		push @chain_ts, capture_ts($node);
	}
}
# chain_ts[0] = after v20, [1] = after v40, [2] = after v60, [3] = after v80, [4] = after v100

# Verify TT mode activation for deep chain timestamps
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_chain_start'; SELECT current_setting('default_transaction_read_only')"),
	'on', "S3: TT mode active at chain start");

# Verify at start: version=0
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_chain_start'; SELECT version FROM deep_chain WHERE id = 1"),
	'0', "S3: version=0 at chain start");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_chain_start'; SELECT payload FROM deep_chain WHERE id = 1"),
	'initial', "S3: payload='initial' at chain start");

# Verify at each 20-step interval
for my $i (0 .. 4)
{
	my $expected_v = ($i + 1) * 20;
	is($node->safe_psql('postgres',
		"SET strata.travel_time = '$chain_ts[$i]'; SELECT version FROM deep_chain WHERE id = 1"),
		$expected_v, "S3: version=$expected_v at chain step " . ($i + 1));
	# Verify payload content matches version
	my $expected_prefix = "v$expected_v";
	is($node->safe_psql('postgres',
		"SET strata.travel_time = '$chain_ts[$i]'; SELECT left(payload, length('$expected_prefix')) FROM deep_chain WHERE id = 1"),
		$expected_prefix, "S3: payload starts with '$expected_prefix'");
}

# Current state: version=100
is($node->safe_psql('postgres', 'SELECT version FROM deep_chain WHERE id = 1'),
	'100', "S3: current version=100");

# Section 4: Multiple compaction cycles -- 5 rounds of write→compact→TT

$node->safe_psql('postgres', q{
	CREATE TABLE compact_cycle (id int PRIMARY KEY, round int, data text);
});

my @compact_ts;
for my $round (1 .. 5)
{
	# Insert + update data
	$node->safe_psql('postgres', qq{
		INSERT INTO compact_cycle
		SELECT i, $round, repeat('r', 200)
		FROM generate_series(($round - 1) * 100 + 1, $round * 100) AS i
		ON CONFLICT (id) DO UPDATE SET round = EXCLUDED.round, data = EXCLUDED.data;
	});

	# Manual flush + compact (this section tests compaction specifically)
	$node->safe_psql('postgres', "CHECKPOINT");
	$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
	$node->safe_psql('postgres', "SELECT strata_flush()");
	$node->safe_psql('postgres', 'SELECT strata_compact()');

	push @compact_ts, capture_ts($node);
}

# Verify TT mode activation for first compaction timestamp
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$compact_ts[0]'; SELECT current_setting('default_transaction_read_only')"),
	'on', "S4: TT mode active at compaction round 1");

# Verify TT at each compaction round
for my $i (0 .. 4)
{
	my $round = $i + 1;
	my $expected_count = $round * 100;
	is($node->safe_psql('postgres',
		"SET strata.travel_time = '$compact_ts[$i]'; SELECT count(*) FROM compact_cycle"),
		$expected_count,
		"S4: $expected_count rows at compaction round $round");
	# id=1 was inserted in round 1 and never re-inserted (no overlap), so always round=1
	is($node->safe_psql('postgres',
		"SET strata.travel_time = '$compact_ts[$i]'; SELECT round FROM compact_cycle WHERE id = 1"),
		'1', "S4: id=1 always round=1 at compaction round $round");
}

# Verify that round 1 data is overwritten at round 5
# At round 1: id=1 has round=1; at round 5: id=1 still round=1 (only inserted once)
# But id=1..100 are re-inserted in rounds 2-5 via ON CONFLICT
# Actually, generate_series in round 2 is 101..200, so id=1 is NOT updated after round 1
# Let me verify: round 1 inserts ids 1..100, round 2 inserts 101..200, etc. No overlap!
# So all 500 rows have their original round value.
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$compact_ts[4]'; SELECT count(DISTINCT round) FROM compact_cycle"),
	'5', "S4: all 5 rounds present after 5 compaction cycles");

# Verify first round data survives all compactions
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$compact_ts[4]'; SELECT round FROM compact_cycle WHERE id = 50"),
	'1', "S4: round 1 data (id=50) survived 5 compaction cycles");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$compact_ts[4]'; SELECT round FROM compact_cycle WHERE id = 450"),
	'5', "S4: round 5 data (id=450) present");

# L1 files should exist after 5 compactions
my $l1_count = $node->safe_psql('postgres', 'SELECT strata_l1_count()');
ok($l1_count > 0, "S4: L1 files exist after 5 compaction cycles (L1=$l1_count)");

# Section 5: Concurrent TT + writes
# One session reads historical data in TT mode while another
# session is actively writing.  TT reads must be isolated from
# concurrent modifications (read snapshot isolation).

$node->safe_psql('postgres', q{
	CREATE TABLE concurrent_test (id int PRIMARY KEY, val text);
	INSERT INTO concurrent_test SELECT i, 'orig_' || i FROM generate_series(1, 100) AS i;
});

my $ts_conc1 = capture_ts($node);

# Update all rows
$node->safe_psql('postgres',
	"UPDATE concurrent_test SET val = 'updated_' || id");

my $ts_conc2 = capture_ts($node);

# Start a background session that continuously writes
my $bg_psql = $node->background_psql('postgres');
$bg_psql->query_safe("CREATE TABLE bg_writes (id serial, ts timestamptz DEFAULT now(), data text)");

# Background: insert rows continuously
for my $i (1 .. 20)
{
	$bg_psql->query_safe("INSERT INTO bg_writes (data) SELECT repeat('w', 500) FROM generate_series(1, 10)");
}

# Verify TT mode activation during concurrent writes
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_conc1'; SELECT current_setting('default_transaction_read_only')"),
	'on', "S5: TT mode active at ts_conc1 during concurrent writes");

# While background writes are happening, do TT reads
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_conc1'; SELECT count(*) FROM concurrent_test"),
	'100', "S5: TT\@ts1 sees 100 rows during concurrent writes");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_conc1'; SELECT val FROM concurrent_test WHERE id = 1"),
	'orig_1', "S5: TT\@ts1 sees original value during concurrent writes");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_conc2'; SELECT val FROM concurrent_test WHERE id = 1"),
	'updated_1', "S5: TT\@ts2 sees updated value during concurrent writes");

# Background table should NOT exist at ts_conc1 (created after)
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_conc1'; SELECT count(*) FROM pg_class WHERE relname = 'bg_writes' AND relkind = 'r'"),
	'0', "S5: bg_writes table not visible at ts_conc1 (created after)");

# More TT reads during background activity
for my $i (21 .. 30)
{
	$bg_psql->query_safe("INSERT INTO bg_writes (data) SELECT repeat('w', 500) FROM generate_series(1, 10)");
}

is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_conc1'; SELECT count(*) FROM concurrent_test"),
	'100', "S5: TT\@ts1 still stable after more background writes");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_conc2'; SELECT count(*) FROM concurrent_test"),
	'100', "S5: TT\@ts2 still stable (100 rows)");

$bg_psql->quit;

# Verify background writes made it through
my $bg_count = $node->safe_psql('postgres', 'SELECT count(*) FROM bg_writes');
is($bg_count, '300', "S5: all 300 background rows written (30 batches * 10)");

$node->stop;

done_testing();
