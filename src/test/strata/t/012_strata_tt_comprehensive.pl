# Copyright (c) 2026, pgStrata Contributors
#
# Time Travel across PostgreSQL features: JOINs, index scans, rollback
# invisibility, SAVEPOINTs, aggregates, bulk data, VACUUM, TRUNCATE,
# session cycling, concurrent TT sessions, data types, TOAST, boundary
# conditions, flush and crash recovery.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('tt_comprehensive');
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


# T1: Multi-table JOINs in TT mode
# Verify that queries spanning multiple tables return correct
# historical state at each timestamp.

$node->safe_psql('postgres', q{
	CREATE TABLE customers (id int PRIMARY KEY, name text);
	CREATE TABLE orders (id int PRIMARY KEY, customer_id int, amount numeric);
});

# State 1: 2 customers, 3 orders
$node->safe_psql('postgres', q{
	INSERT INTO customers VALUES (1, 'Alice'), (2, 'Bob');
	INSERT INTO orders VALUES (100, 1, 50.00), (101, 1, 75.00), (102, 2, 30.00);
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_join1 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

# State 2: add customer Charlie + 2 more orders
$node->safe_psql('postgres', q{
	INSERT INTO customers VALUES (3, 'Charlie');
	INSERT INTO orders VALUES (103, 3, 100.00), (104, 1, 25.00);
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_join2 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_join1';
	SELECT count(*) FROM customers c JOIN orders o ON c.id = o.customer_id;
});
is($result, '3', 'T1: TT@ts1 JOIN returns 3 rows');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_join1';
	SELECT c.name, sum(o.amount)::text
	FROM customers c JOIN orders o ON c.id = o.customer_id
	GROUP BY c.name ORDER BY c.name;
});
is($result, "Alice|125.00\nBob|30.00",
	'T1: TT@ts1 JOIN GROUP BY correct');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_join1';
	SELECT count(*) FROM customers WHERE name = 'Charlie';
});
is($result, '0', 'T1: TT@ts1 Charlie not yet added');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_join2';
	SELECT count(*) FROM customers c JOIN orders o ON c.id = o.customer_id;
});
is($result, '5', 'T1: TT@ts2 JOIN returns 5 rows');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_join2';
	SELECT name FROM customers WHERE id = 3;
});
is($result, 'Charlie', 'T1: TT@ts2 Charlie visible');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_join2';
	SELECT c.name, count(o.id)::text
	FROM customers c LEFT JOIN orders o ON c.id = o.customer_id
	GROUP BY c.name ORDER BY c.name;
});
is($result, "Alice|3\nBob|1\nCharlie|1",
	'T1: TT@ts2 LEFT JOIN counts correct');


# T2: Index scans at historical timestamps
# Force index scans to verify btree pages are correctly
# reconstructed at historical LSN.

$node->safe_psql('postgres', q{
	CREATE TABLE idx_test (id int PRIMARY KEY, val text, score int);
	CREATE INDEX idx_test_score ON idx_test (score);
});

# 200 rows: score = id * 10
$node->safe_psql('postgres', q{
	INSERT INTO idx_test
	SELECT g, 'row_' || g, g * 10 FROM generate_series(1, 200) g;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_idx1 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

# Update ids 1-50: score += 5000.  Delete ids 151-200.
$node->safe_psql('postgres', q{
	UPDATE idx_test SET score = score + 5000 WHERE id <= 50;
	DELETE FROM idx_test WHERE id > 150;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_idx2 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_idx1';
	SET enable_seqscan = off;
	SELECT count(*) FROM idx_test WHERE score > 0;
});
is($result, '200', 'T2: TT@ts1 index scan returns all 200 rows');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_idx1';
	SET enable_seqscan = off;
	SELECT count(*) FROM idx_test WHERE score BETWEEN 100 AND 500;
});
is($result, '41', 'T2: TT@ts1 index range scan (score 100-500)');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_idx1';
	SELECT val FROM idx_test WHERE id = 100;
});
is($result, 'row_100', 'T2: TT@ts1 PK lookup returns correct value');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_idx2';
	SELECT count(*) FROM idx_test;
});
is($result, '150', 'T2: TT@ts2 has 150 rows (50 deleted)');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_idx2';
	SET enable_seqscan = off;
	SELECT count(*) FROM idx_test WHERE score > 4000;
});
is($result, '50', 'T2: TT@ts2 index scan sees 50 updated high scores');


# T3: Rollback (aborted transaction) invisibility

$node->safe_psql('postgres',
	'CREATE TABLE abort_test (id int, val text)');
$node->safe_psql('postgres',
	q{INSERT INTO abort_test VALUES (1, 'committed')});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_pre_abort = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->psql('postgres', q{
	BEGIN;
	INSERT INTO abort_test VALUES (2, 'aborted');
	ROLLBACK;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_post_abort = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_post_abort';
	SELECT count(*) FROM abort_test;
});
is($result, '1', 'T3: TT after abort sees only committed row');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_post_abort';
	SELECT val FROM abort_test;
});
is($result, 'committed', 'T3: TT after abort shows committed value');

$result = $node->safe_psql('postgres',
	'SELECT count(*) FROM abort_test');
is($result, '1', 'T3: normal mode sees only committed row');


# T4: Subtransactions with SAVEPOINTs

$node->safe_psql('postgres',
	'CREATE TABLE savepoint_test (id int, val text)');

$node->safe_psql('postgres', q{
	BEGIN;
	INSERT INTO savepoint_test VALUES (1, 'before_sp');
	SAVEPOINT sp1;
	INSERT INTO savepoint_test VALUES (2, 'in_savepoint');
	ROLLBACK TO sp1;
	INSERT INTO savepoint_test VALUES (3, 'after_rollback_sp');
	COMMIT;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_savepoint = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_savepoint';
	SELECT count(*) FROM savepoint_test;
});
is($result, '2', 'T4: TT sees 2 rows (savepoint-rolled-back row excluded)');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_savepoint';
	SELECT count(*) FROM savepoint_test WHERE id = 2;
});
is($result, '0', 'T4: TT does not see rolled-back savepoint row');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_savepoint';
	SELECT val FROM savepoint_test WHERE id = 3;
});
is($result, 'after_rollback_sp',
	'T4: TT sees correct value after savepoint rollback');

$node->safe_psql('postgres', q{
	BEGIN;
	INSERT INTO savepoint_test VALUES (10, 'outer');
	SAVEPOINT sp_a;
	INSERT INTO savepoint_test VALUES (11, 'inner_a');
	SAVEPOINT sp_b;
	INSERT INTO savepoint_test VALUES (12, 'inner_b');
	ROLLBACK TO sp_b;
	INSERT INTO savepoint_test VALUES (13, 'after_b');
	RELEASE sp_a;
	COMMIT;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_nested = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_nested';
	SELECT count(*) FROM savepoint_test WHERE id = 12;
});
is($result, '0', 'T4: nested -- rolled-back id=12 not visible');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_nested';
	SELECT val FROM savepoint_test WHERE id = 13;
});
is($result, 'after_b', 'T4: nested -- id=13 visible after sp_b rollback');


# T5: Aggregates and complex queries

$node->safe_psql('postgres', q{
	CREATE TABLE agg_test (grp text, val numeric);
	INSERT INTO agg_test VALUES
		('A', 10), ('A', 20), ('B', 30), ('B', 40), ('B', 50);
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_agg1 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres', q{
	INSERT INTO agg_test VALUES ('A', 100), ('C', 200);
	UPDATE agg_test SET val = val * 2 WHERE grp = 'B';
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_agg2 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_agg1';
	SELECT sum(val)::text FROM agg_test;
});
is($result, '150', 'T5: TT@ts1 SUM = 150');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_agg1';
	SELECT grp, sum(val)::text FROM agg_test GROUP BY grp ORDER BY grp;
});
is($result, "A|30\nB|120", 'T5: TT@ts1 GROUP BY correct');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_agg2';
	SELECT sum(val)::text FROM agg_test;
});
is($result, '570', 'T5: TT@ts2 SUM = 570');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_agg1';
	SELECT grp FROM agg_test GROUP BY grp HAVING count(*) >= 3 ORDER BY grp;
});
is($result, 'B', 'T5: TT@ts1 HAVING count>=3 returns B only');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_agg1';
	SELECT count(*) FROM agg_test
	WHERE val > (SELECT avg(val) FROM agg_test);
});
is($result, '2', 'T5: TT@ts1 subquery (val > avg) returns 2 rows');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_agg1';
	SELECT val::text FROM agg_test ORDER BY val DESC LIMIT 3;
});
is($result, "50\n40\n30", 'T5: TT@ts1 ORDER BY DESC LIMIT 3');


# T6: Multi-page tables (bulk data)

$node->safe_psql('postgres',
	'CREATE TABLE bulk_test (id int PRIMARY KEY, payload text)');

$node->safe_psql('postgres', q{
	INSERT INTO bulk_test
	SELECT g, repeat('X', 200) FROM generate_series(1, 500) g;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_bulk1 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres', q{
	INSERT INTO bulk_test
	SELECT g, repeat('Y', 200) FROM generate_series(501, 1000) g;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_bulk2 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_bulk1';
	SELECT count(*) FROM bulk_test;
});
is($result, '500', 'T6: TT@ts1 bulk table has 500 rows');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_bulk2';
	SELECT count(*) FROM bulk_test;
});
is($result, '1000', 'T6: TT@ts2 bulk table has 1000 rows');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_bulk1';
	SELECT max(id) FROM bulk_test;
});
is($result, '500', 'T6: TT@ts1 max id = 500');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_bulk1';
	SELECT DISTINCT left(payload, 1) FROM bulk_test;
});
is($result, 'X', 'T6: TT@ts1 all payloads are X');


# T7: VACUUM does not destroy historical visibility

$node->safe_psql('postgres',
	'CREATE TABLE vacuum_test (id int PRIMARY KEY, val text)');
$node->safe_psql('postgres', q{
	INSERT INTO vacuum_test
	SELECT g, 'v_' || g FROM generate_series(1, 100) g;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_pre_vacuum = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres',
	'DELETE FROM vacuum_test WHERE id > 50');
$node->safe_psql('postgres', 'VACUUM vacuum_test');

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_post_vacuum = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_pre_vacuum';
	SELECT count(*) FROM vacuum_test;
});
is($result, '100', 'T7: TT@pre_vacuum sees all 100 rows');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_post_vacuum';
	SELECT count(*) FROM vacuum_test;
});
is($result, '50', 'T7: TT@post_vacuum sees 50 rows');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_pre_vacuum';
	SELECT val FROM vacuum_test WHERE id = 75;
});
is($result, 'v_75', 'T7: TT@pre_vacuum sees deleted row id=75');

$result = $node->safe_psql('postgres',
	'SELECT count(*) FROM vacuum_test');
is($result, '50', 'T7: current mode has 50 rows');


# T8: TRUNCATE between timestamps

$node->safe_psql('postgres',
	'CREATE TABLE trunc_test (id int, val text)');
$node->safe_psql('postgres', q{
	INSERT INTO trunc_test VALUES (1, 'old_1'), (2, 'old_2'), (3, 'old_3');
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_pre_trunc = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres', 'TRUNCATE trunc_test');
$node->safe_psql('postgres', q{
	INSERT INTO trunc_test VALUES (10, 'new_10'), (20, 'new_20');
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_post_trunc = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_pre_trunc';
	SELECT count(*) FROM trunc_test;
});
is($result, '3', 'T8: TT@pre_truncate sees 3 old rows');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_pre_trunc';
	SELECT val FROM trunc_test WHERE id = 1;
});
is($result, 'old_1', 'T8: TT@pre_truncate sees old value');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_post_trunc';
	SELECT count(*) FROM trunc_test;
});
is($result, '2', 'T8: TT@post_truncate sees 2 new rows');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_post_trunc';
	SELECT val FROM trunc_test WHERE id = 10;
});
is($result, 'new_10', 'T8: TT@post_truncate sees new value');


# T9: Repeated SET/RESET cycling in one session

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_join1';
	SELECT count(*) FROM customers;
});
is($result, '2', 'T9: cycle 1 -- TT@ts_join1 sees 2 customers');

$node->safe_psql('postgres',
	q{INSERT INTO customers VALUES (99, 'Temp')});

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_join2';
	SELECT count(*) FROM customers;
});
is($result, '3', 'T9: cycle 2 -- TT@ts_join2 sees 3 (not Temp)');

$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_with_temp = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_with_temp';
	SELECT count(*) FROM customers;
});
is($result, '4', 'T9: cycle 3 -- TT@now sees 4 (with Temp)');

$node->safe_psql('postgres',
	'DELETE FROM customers WHERE id = 99');
$result = $node->safe_psql('postgres',
	'SELECT count(*) FROM customers');
is($result, '3', 'T9: normal mode after cycling sees 3');


# T10: Concurrent TT sessions at different timestamps

my $bg1 = $node->background_psql('postgres');
my $bg2 = $node->background_psql('postgres');

$bg1->query_safe("SET client_min_messages = warning");
$bg2->query_safe("SET client_min_messages = warning");

$bg1->query_safe("SET strata.travel_time = '$ts_join1'");
$bg2->query_safe("SET strata.travel_time = '$ts_join2'");

my $r1 = $bg1->query_safe("SELECT count(*) FROM orders");
chomp $r1;
is($r1, '3', 'T10: concurrent session 1 @ts1 sees 3 orders');

my $r2 = $bg2->query_safe("SELECT count(*) FROM orders");
chomp $r2;
is($r2, '5', 'T10: concurrent session 2 @ts2 sees 5 orders');

$r1 = $bg1->query_safe("SELECT count(*) FROM customers");
chomp $r1;
is($r1, '2', 'T10: session 1 sees 2 customers');

$r2 = $bg2->query_safe("SELECT count(*) FROM customers");
chomp $r2;
is($r2, '3', 'T10: session 2 sees 3 customers');

$bg1->quit;
$bg2->quit;


# T11: Multiple data types including TOAST

$node->safe_psql('postgres', q{
	CREATE TABLE types_test (
		id       int PRIMARY KEY,
		t_big    bigint,
		t_num    numeric(12,4),
		t_text   text,
		t_bool   boolean,
		t_ts     timestamp,
		t_bytea  bytea,
		t_arr    int[]
	);
	INSERT INTO types_test VALUES (
		1, 9223372036854775807, 123456.7890,
		'hello world', true,
		'2026-01-15 10:30:00', decode('DEADBEEF', 'hex'),
		ARRAY[1,2,3,4,5]
	);
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_types1 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres', q{
	UPDATE types_test SET
		t_big = -1,
		t_num = 0.0001,
		t_text = 'updated',
		t_bool = false,
		t_ts = '2099-12-31 23:59:59',
		t_bytea = decode('CAFEBABE', 'hex'),
		t_arr = ARRAY[10,20]
	WHERE id = 1;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_types2 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_types1';
	SELECT t_big, t_num, t_text, t_bool, t_ts, t_bytea, t_arr
	FROM types_test WHERE id = 1;
});
is($result,
	'9223372036854775807|123456.7890|hello world|t|2026-01-15 10:30:00|\\xdeadbeef|{1,2,3,4,5}',
	'T11: TT@ts1 all data types preserved');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_types2';
	SELECT t_big, t_num, t_text, t_bool
	FROM types_test WHERE id = 1;
});
is($result, '-1|0.0001|updated|f', 'T11: TT@ts2 updated values visible');

$node->safe_psql('postgres', q{
	INSERT INTO types_test (id, t_text)
	VALUES (2, repeat('TOAST_ME_', 10000));
});
$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_toast = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_toast';
	SELECT length(t_text) FROM types_test WHERE id = 2;
});
is($result, '90000', 'T11: TT reads TOASTed value (90000 chars)');


# T12: Boundary conditions and error cases

my ($ret, $stdout, $stderr) = $node->psql('postgres',
	"SET strata.travel_time = '1970-01-01 00:00:00+00'");
ok($ret != 0, 'T12: TT at epoch fails (no commits that early)');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '2099-12-31 23:59:59+00';
	SELECT count(*) FROM types_test;
});
ok($result > 0,
	"T12: TT at future timestamp sees current data ($result rows)");

($ret, $stdout, $stderr) = $node->psql('postgres',
	"SET strata.travel_time = 'not-a-timestamp'");
ok($ret != 0, 'T12: invalid timestamp rejected');

$node->safe_psql('postgres',
	q{INSERT INTO abort_test VALUES (99, 'later')});
$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_later = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_pre_abort';
	SELECT count(*) FROM abort_test WHERE id = 99;
});
is($result, '0', 'T12: TT@earlier does not see later insert');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_later';
	SELECT count(*) FROM abort_test WHERE id = 99;
});
is($result, '1', 'T12: TT@later sees the insert');

$node->safe_psql('postgres',
	'DELETE FROM abort_test WHERE id = 99');


# Flush + crash recovery with accumulated test data

$node->safe_psql('postgres', 'SELECT strata_flush()');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_join1';
	SELECT count(*)
	FROM customers c JOIN orders o ON c.id = o.customer_id;
});
is($result, '3', 'T13: after flush -- JOIN@ts1 returns 3');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_agg1';
	SELECT sum(val)::text FROM agg_test;
});
is($result, '150', 'T13: after flush -- SUM@ts1 = 150');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_bulk1';
	SELECT count(*) FROM bulk_test;
});
is($result, '500', 'T13: after flush -- bulk@ts1 has 500 rows');

# Crash and recover
$node->stop('immediate');
$node->start;

$node->safe_psql('postgres',
	'CREATE EXTENSION IF NOT EXISTS test_strata_smgr');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

$result = $node->safe_psql('postgres',
	"SELECT strata_ts_lsn_lookup('$ts_join1')");
ok($result ne '',
	"T13: ts-lsn lookup works after crash (LSN: $result)");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_join1';
	SELECT count(*)
	FROM customers c JOIN orders o ON c.id = o.customer_id;
});
is($result, '3', 'T13: after crash -- JOIN@ts1 returns 3');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_agg1';
	SELECT sum(val)::text FROM agg_test;
});
is($result, '150', 'T13: after crash -- SUM@ts1 = 150');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_pre_vacuum';
	SELECT count(*) FROM vacuum_test;
});
is($result, '100', 'T13: after crash -- vacuum@pre sees 100 rows');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_savepoint';
	SELECT count(*) FROM savepoint_test WHERE id = 2;
});
is($result, '0',
	'T13: after crash -- savepoint visibility preserved');


# Done

$node->stop;
done_testing();
