# Copyright (c) 2026, pgStrata Contributors
#
# Time Travel end-to-end: ts-lsn resolution, GUC activation, write
# blocking, historical data visibility, CLOG visibility, SET LOCAL
# scoping, flush and crash recovery.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('phase4');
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


# Setup: Create table and establish timestamps at known states

$node->safe_psql('postgres',
	'CREATE TABLE tt_data (id int PRIMARY KEY, val text)');

# State 1: Insert initial data
$node->safe_psql('postgres',
	q{INSERT INTO tt_data VALUES (1, 'original_1'), (2, 'original_2'), (3, 'original_3')});

# Record timestamp AFTER state 1 commit
# (Sleep briefly to ensure subsequent commits get different timestamps)
my $ts1 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

# State 2: Update some data
$node->safe_psql('postgres',
	q{UPDATE tt_data SET val = 'updated_1' WHERE id = 1});
$node->safe_psql('postgres',
	q{INSERT INTO tt_data VALUES (4, 'new_4')});

my $ts2 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

# State 3: Delete a row
$node->safe_psql('postgres',
	q{DELETE FROM tt_data WHERE id = 2});

my $ts3 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

# Ensure WAL is fully ingested
$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');


# T1: Timestamp-to-LSN resolution

$result = $node->safe_psql('postgres',
	"SELECT strata_ts_lsn_count()");
ok($result > 0, "T1: ts-lsn index has $result entries after WAL catch-up");

$result = $node->safe_psql('postgres',
	"SELECT strata_ts_lsn_lookup('$ts1')");
ok($result ne '', "T1: ts-lsn lookup at ts1 returns LSN: $result");

my $lsn1 = $node->safe_psql('postgres',
	"SELECT strata_ts_lsn_lookup('$ts1')");
my $lsn2 = $node->safe_psql('postgres',
	"SELECT strata_ts_lsn_lookup('$ts2')");
ok($lsn2 ge $lsn1, "T1: LSN at ts2 ($lsn2) >= LSN at ts1 ($lsn1)");

$result = $node->safe_psql('postgres',
	"SELECT strata_ts_lsn_lookup('2000-01-01')",
	on_error_die => 0);
is($result, '', "T1: lookup before any commit returns empty");


# T2: GUC activation + write blocking

$node->safe_psql('postgres',
	"SET strata.travel_time = '$ts1'; SELECT 1");
pass('T2: SET strata.travel_time succeeds');

my ($ret, $stdout, $stderr) = $node->psql('postgres',
	"SET strata.travel_time = '$ts1'; INSERT INTO tt_data VALUES (99, 'should_fail')");
ok($ret != 0, 'T2: INSERT blocked in Time Travel mode');
like($stderr, qr/read-only/, 'T2: INSERT error mentions read-only');

($ret, $stdout, $stderr) = $node->psql('postgres',
	"SET strata.travel_time = '$ts1'; CREATE TABLE tt_fail (x int)");
ok($ret != 0, 'T2: CREATE TABLE blocked in Time Travel mode');

$result = $node->safe_psql('postgres',
	"SET strata.travel_time = '$ts1'; RESET strata.travel_time; SELECT 'ok'");
is($result, 'ok', 'T2: RESET strata.travel_time succeeds');

$node->safe_psql('postgres',
	q{INSERT INTO tt_data VALUES (99, 'after_reset')});
pass('T2: INSERT succeeds in normal mode');

# Cleanup the test insert
$node->safe_psql('postgres',
	q{DELETE FROM tt_data WHERE id = 99});


# T3: Historical data visibility
#
# State 1 (ts1): rows (1,'original_1'), (2,'original_2'), (3,'original_3')
# State 2 (ts2): rows (1,'updated_1'), (2,'original_2'), (3,'original_3'), (4,'new_4')
# State 3 (ts3): rows (1,'updated_1'), (3,'original_3'), (4,'new_4')

# Ensure WAL catch-up after the cleanup above
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts1';
	SELECT val FROM tt_data WHERE id = 1;
});
is($result, 'original_1', 'T3: TT@ts1 sees original value for id=1');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts1';
	SELECT count(*) FROM tt_data WHERE id = 2;
});
is($result, '1', 'T3: TT@ts1 sees row id=2 (not yet deleted)');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts1';
	SELECT count(*) FROM tt_data;
});
is($result, '3', 'T3: TT@ts1 has 3 rows total');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts2';
	SELECT val FROM tt_data WHERE id = 1;
});
is($result, 'updated_1', 'T3: TT@ts2 sees updated value for id=1');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts2';
	SELECT count(*) FROM tt_data;
});
is($result, '4', 'T3: TT@ts2 has 4 rows (including new row 4)');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts3';
	SELECT count(*) FROM tt_data WHERE id = 2;
});
is($result, '0', 'T3: TT@ts3 does not see deleted row id=2');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts3';
	SELECT count(*) FROM tt_data;
});
is($result, '3', 'T3: TT@ts3 has 3 rows');

$result = $node->safe_psql('postgres', qq{
	SELECT count(*) FROM tt_data;
});
is($result, '3', 'T3: after RESET, current state has 3 rows');


# T4: CLOG-based visibility across transactions
#
# Create two separate transactions at known times.
# TT to between them should see only the first.

$node->safe_psql('postgres',
	'CREATE TABLE tt_clog (id int, val text)');
$node->safe_psql('postgres',
	q{INSERT INTO tt_clog VALUES (1, 'txn1')});

my $ts_between = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres',
	q{INSERT INTO tt_clog VALUES (2, 'txn2')});

$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

my $ts_after_both = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_between';
	SELECT count(*) FROM tt_clog;
});
is($result, '1', 'T4: TT between two commits sees only first transaction');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_between';
	SELECT val FROM tt_clog;
});
is($result, 'txn1', 'T4: TT between commits shows txn1 data');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_after_both';
	SELECT count(*) FROM tt_clog;
});
is($result, '2', 'T4: TT after both commits sees both rows');


# T5: SET LOCAL scoping

$result = $node->safe_psql('postgres', qq{
	BEGIN;
	SET LOCAL strata.travel_time = '$ts1';
	SELECT val FROM tt_data WHERE id = 1;
	COMMIT;
});
is($result, 'original_1', 'T5: SET LOCAL TT shows historical data');

$node->safe_psql('postgres',
	q{INSERT INTO tt_data VALUES (88, 'local_test')});
pass('T5: INSERT succeeds after SET LOCAL transaction ends');

$node->safe_psql('postgres',
	q{DELETE FROM tt_data WHERE id = 88});


# T6: Flush + crash recovery

# Flush layers to disk
$node->safe_psql('postgres', 'SELECT strata_flush()');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts1';
	SELECT val FROM tt_data WHERE id = 1;
});
is($result, 'original_1', 'T6: TT works from flushed delta layers');

$node->stop('immediate');
$node->start;

# Re-create extension (needed after crash)
$node->safe_psql('postgres',
	'CREATE EXTENSION IF NOT EXISTS test_strata_smgr');

# Wait for WAL catch-up to rebuild layers
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

$result = $node->safe_psql('postgres',
	"SELECT strata_ts_lsn_lookup('$ts1')");
ok($result ne '', "T6: ts-lsn lookup works after crash (LSN: $result)");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts1';
	SELECT val FROM tt_data WHERE id = 1;
});
is($result, 'original_1', 'T6: TT works after crash recovery');


# Done

$node->stop;
done_testing();
