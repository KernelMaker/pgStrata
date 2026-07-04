# Copyright (c) 2026, pgStrata Contributors
#
# Time Travel DDL: verifies schema changes are correctly reflected at
# historical timestamps.  Covers ADD/DROP/ALTER/RENAME column, RENAME
# table, DROP TABLE, constraints, indexes, sequential DDLs on one
# table, same-connection cycling, flush and crash recovery.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('tt_ddl');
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


# T1: ALTER TABLE ADD COLUMN
# Historical query at pre-ADD timestamp should see fewer columns.
# The new column should not be queryable at the old timestamp.

$node->safe_psql('postgres', q{
	CREATE TABLE add_col_test (id int PRIMARY KEY, val text);
	INSERT INTO add_col_test VALUES (1, 'one'), (2, 'two');
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_add1 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres', q{
	ALTER TABLE add_col_test ADD COLUMN extra text;
	UPDATE add_col_test SET extra = 'filled' WHERE id = 1;
	INSERT INTO add_col_test VALUES (3, 'three', 'new_row');
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_add2 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_add1';
	SELECT count(*) FROM pg_attribute
	WHERE attrelid = 'add_col_test'::regclass
	AND attnum > 0 AND NOT attisdropped;
});
is($result, '2', 'T1: TT@pre-ADD-COLUMN sees 2 user columns');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_add1';
	SELECT id, val FROM add_col_test ORDER BY id;
});
is($result, "1|one\n2|two", 'T1: TT@pre-ADD-COLUMN data correct');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_add2';
	SELECT count(*) FROM pg_attribute
	WHERE attrelid = 'add_col_test'::regclass
	AND attnum > 0 AND NOT attisdropped;
});
is($result, '3', 'T1: TT@post-ADD-COLUMN sees 3 user columns');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_add2';
	SELECT id, extra FROM add_col_test WHERE id = 3;
});
is($result, '3|new_row', 'T1: TT@post-ADD-COLUMN sees new column value');

($ret, $stdout, $stderr) = $node->psql('postgres', qq{
	SET strata.travel_time = '$ts_add1';
	SELECT extra FROM add_col_test;
});
ok($ret != 0, 'T1: SELECT new column at pre-ADD-COLUMN fails');
like($stderr, qr/column "extra" does not exist/,
	'T1: error mentions column does not exist');


# T2: ALTER TABLE DROP COLUMN
# Dropped column should still be visible at pre-DROP timestamp
# and invisible at post-DROP timestamp.

$node->safe_psql('postgres', q{
	CREATE TABLE drop_col_test (id int PRIMARY KEY, val text, extra text);
	INSERT INTO drop_col_test VALUES (1, 'one', 'e1'), (2, 'two', 'e2');
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_drop1 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres', q{
	ALTER TABLE drop_col_test DROP COLUMN extra;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_drop2 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_drop1';
	SELECT id, extra FROM drop_col_test WHERE id = 1;
});
is($result, '1|e1', 'T2: TT@pre-DROP-COLUMN sees dropped column');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_drop1';
	SELECT count(*) FROM pg_attribute
	WHERE attrelid = 'drop_col_test'::regclass
	AND attnum > 0 AND NOT attisdropped;
});
is($result, '3', 'T2: TT@pre-DROP-COLUMN has 3 user columns');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_drop2';
	SELECT count(*) FROM pg_attribute
	WHERE attrelid = 'drop_col_test'::regclass
	AND attnum > 0 AND NOT attisdropped;
});
is($result, '2', 'T2: TT@post-DROP-COLUMN has 2 user columns');

($ret, $stdout, $stderr) = $node->psql('postgres', qq{
	SET strata.travel_time = '$ts_drop2';
	SELECT extra FROM drop_col_test;
});
ok($ret != 0, 'T2: SELECT dropped column at post-DROP fails');


# T3: ALTER TABLE ALTER TYPE (table rewrite)
# Changing column type from text to integer causes a table rewrite
# (new relfilenode).  Historical query should see the old type.

$node->safe_psql('postgres', q{
	CREATE TABLE alter_type_test (id int PRIMARY KEY, val text);
	INSERT INTO alter_type_test VALUES (1, '100'), (2, '200'), (3, '300');
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_type1 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres', q{
	ALTER TABLE alter_type_test ALTER COLUMN val TYPE integer USING val::integer;
	INSERT INTO alter_type_test VALUES (4, 400);
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_type2 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_type1';
	SELECT pg_typeof(val)::text FROM alter_type_test LIMIT 1;
});
is($result, 'text', 'T3: TT@pre-ALTER-TYPE sees text column');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_type1';
	SELECT id, val FROM alter_type_test ORDER BY id;
});
is($result, "1|100\n2|200\n3|300",
	'T3: TT@pre-ALTER-TYPE data correct');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_type2';
	SELECT pg_typeof(val)::text FROM alter_type_test LIMIT 1;
});
is($result, 'integer', 'T3: TT@post-ALTER-TYPE sees integer column');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_type2';
	SELECT count(*) FROM alter_type_test;
});
is($result, '4', 'T3: TT@post-ALTER-TYPE has 4 rows');


# T4: ALTER TABLE RENAME COLUMN
# Old column name should work at pre-RENAME, new name at post-RENAME.

$node->safe_psql('postgres', q{
	CREATE TABLE rename_col_test (id int PRIMARY KEY, old_name text);
	INSERT INTO rename_col_test VALUES (1, 'data1'), (2, 'data2');
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_rencol1 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres', q{
	ALTER TABLE rename_col_test RENAME COLUMN old_name TO new_name;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_rencol2 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_rencol1';
	SELECT old_name FROM rename_col_test WHERE id = 1;
});
is($result, 'data1', 'T4: TT@pre-RENAME old column name works');

($ret, $stdout, $stderr) = $node->psql('postgres', qq{
	SET strata.travel_time = '$ts_rencol1';
	SELECT new_name FROM rename_col_test;
});
ok($ret != 0, 'T4: new column name fails at pre-RENAME timestamp');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_rencol2';
	SELECT new_name FROM rename_col_test WHERE id = 1;
});
is($result, 'data1', 'T4: TT@post-RENAME new column name works');

($ret, $stdout, $stderr) = $node->psql('postgres', qq{
	SET strata.travel_time = '$ts_rencol2';
	SELECT old_name FROM rename_col_test;
});
ok($ret != 0, 'T4: old column name fails at post-RENAME timestamp');


# T5: RENAME TABLE
# Old table name should resolve at pre-RENAME, new name at post-RENAME.

$node->safe_psql('postgres', q{
	CREATE TABLE old_table (id int PRIMARY KEY, val text);
	INSERT INTO old_table VALUES (1, 'alpha'), (2, 'beta');
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_rentbl1 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres', q{
	ALTER TABLE old_table RENAME TO new_table;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_rentbl2 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_rentbl1';
	SELECT val FROM old_table WHERE id = 1;
});
is($result, 'alpha', 'T5: TT@pre-RENAME old table name works');

($ret, $stdout, $stderr) = $node->psql('postgres', qq{
	SET strata.travel_time = '$ts_rentbl1';
	SELECT * FROM new_table;
});
ok($ret != 0, 'T5: new table name fails at pre-RENAME timestamp');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_rentbl2';
	SELECT val FROM new_table WHERE id = 1;
});
is($result, 'alpha', 'T5: TT@post-RENAME new table name works');

($ret, $stdout, $stderr) = $node->psql('postgres', qq{
	SET strata.travel_time = '$ts_rentbl2';
	SELECT * FROM old_table;
});
ok($ret != 0, 'T5: old table name fails at post-RENAME timestamp');


# T6: DROP TABLE + time travel back
# A dropped table should be fully queryable at a pre-DROP timestamp.

$node->safe_psql('postgres', q{
	CREATE TABLE will_drop (id int PRIMARY KEY, val text);
	INSERT INTO will_drop VALUES (1, 'keep_me'), (2, 'and_me'), (3, 'me_too');
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_predrop = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres', 'DROP TABLE will_drop');

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_postdrop = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_predrop';
	SELECT count(*) FROM will_drop;
});
is($result, '3', 'T6: TT@pre-DROP sees 3 rows in dropped table');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_predrop';
	SELECT val FROM will_drop WHERE id = 1;
});
is($result, 'keep_me', 'T6: TT@pre-DROP data correct');

($ret, $stdout, $stderr) = $node->psql('postgres', qq{
	SET strata.travel_time = '$ts_postdrop';
	SELECT * FROM will_drop;
});
ok($ret != 0, 'T6: table not found at post-DROP timestamp');
like($stderr, qr/does not exist/,
	'T6: error mentions table does not exist');


# T7: ADD/DROP CONSTRAINT
# CHECK constraint visibility in pg_constraint at different timestamps.

$node->safe_psql('postgres', q{
	CREATE TABLE constraint_test (id int PRIMARY KEY, val int);
	INSERT INTO constraint_test VALUES (1, 10), (2, 20);
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_con1 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres', q{
	ALTER TABLE constraint_test ADD CONSTRAINT val_positive CHECK (val > 0);
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_con2 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres', q{
	ALTER TABLE constraint_test DROP CONSTRAINT val_positive;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_con3 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_con1';
	SELECT count(*) FROM pg_constraint
	WHERE conrelid = 'constraint_test'::regclass
	AND contype = 'c';
});
is($result, '0', 'T7: TT@pre-ADD-CONSTRAINT has no CHECK constraint');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_con2';
	SELECT conname FROM pg_constraint
	WHERE conrelid = 'constraint_test'::regclass
	AND contype = 'c';
});
is($result, 'val_positive', 'T7: TT@post-ADD-CONSTRAINT sees constraint');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_con3';
	SELECT count(*) FROM pg_constraint
	WHERE conrelid = 'constraint_test'::regclass
	AND contype = 'c';
});
is($result, '0', 'T7: TT@post-DROP-CONSTRAINT sees no CHECK');


# T8: CREATE/DROP INDEX visibility
# Index presence in pg_class at different timestamps.

$node->safe_psql('postgres', q{
	CREATE TABLE idx_ddl_test (id int PRIMARY KEY, val text, score int);
	INSERT INTO idx_ddl_test
	SELECT g, 'row_' || g, g * 10 FROM generate_series(1, 100) g;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_idx1 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres', q{
	CREATE INDEX idx_score ON idx_ddl_test (score);
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_idx2 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres', q{
	DROP INDEX idx_score;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_idx3 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_idx1';
	SELECT count(*) FROM pg_class
	WHERE relname = 'idx_score' AND relkind = 'i';
});
is($result, '0', 'T8: TT@pre-CREATE-INDEX sees no index');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_idx2';
	SELECT count(*) FROM pg_class
	WHERE relname = 'idx_score' AND relkind = 'i';
});
is($result, '1', 'T8: TT@post-CREATE-INDEX sees index');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_idx1';
	SELECT count(*) FROM idx_ddl_test WHERE score = 500;
});
is($result, '1', 'T8: TT@pre-CREATE-INDEX data accessible');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_idx3';
	SELECT count(*) FROM pg_class
	WHERE relname = 'idx_score' AND relkind = 'i';
});
is($result, '0', 'T8: TT@post-DROP-INDEX sees no index');


# T9: Multiple sequential DDLs on one table
# Four timestamps tracking a table through: ADD COLUMN, RENAME
# COLUMN, and DROP COLUMN.

$node->safe_psql('postgres', q{
	CREATE TABLE multi_ddl (id int PRIMARY KEY, a text);
	INSERT INTO multi_ddl VALUES (1, 'original');
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_multi1 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

# DDL 1: Add column b
$node->safe_psql('postgres', q{
	ALTER TABLE multi_ddl ADD COLUMN b int;
	UPDATE multi_ddl SET b = 100 WHERE id = 1;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_multi2 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

# DDL 2: Rename column a -> name
$node->safe_psql('postgres', q{
	ALTER TABLE multi_ddl RENAME COLUMN a TO name;
	INSERT INTO multi_ddl VALUES (2, 'second', 200);
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_multi3 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

# DDL 3: Drop column b
$node->safe_psql('postgres', q{
	ALTER TABLE multi_ddl DROP COLUMN b;
});

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_multi4 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_multi1';
	SELECT id, a FROM multi_ddl;
});
is($result, '1|original', 'T9: ts1 -- original schema (id, a)');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_multi2';
	SELECT id, a, b FROM multi_ddl;
});
is($result, '1|original|100', 'T9: ts2 -- schema (id, a, b)');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_multi3';
	SELECT id, name, b FROM multi_ddl ORDER BY id;
});
is($result, "1|original|100\n2|second|200",
	'T9: ts3 -- schema (id, name, b), 2 rows');

($ret, $stdout, $stderr) = $node->psql('postgres', qq{
	SET strata.travel_time = '$ts_multi3';
	SELECT a FROM multi_ddl;
});
ok($ret != 0, 'T9: ts3 -- old column name "a" fails');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_multi4';
	SELECT id, name FROM multi_ddl ORDER BY id;
});
is($result, "1|original\n2|second",
	'T9: ts4 -- schema (id, name), b dropped');

($ret, $stdout, $stderr) = $node->psql('postgres', qq{
	SET strata.travel_time = '$ts_multi4';
	SELECT b FROM multi_ddl;
});
ok($ret != 0, 'T9: ts4 -- dropped column "b" fails');


# T10: Flush + crash recovery with DDL history

# Flush layers to disk
$node->safe_psql('postgres', 'SELECT strata_flush()');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_add1';
	SELECT id, val FROM add_col_test ORDER BY id;
});
is($result, "1|one\n2|two",
	'T10: after flush -- ADD COLUMN pre-DDL correct');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_drop1';
	SELECT id, extra FROM drop_col_test WHERE id = 1;
});
is($result, '1|e1',
	'T10: after flush -- DROP COLUMN pre-DDL correct');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_rentbl1';
	SELECT val FROM old_table WHERE id = 1;
});
is($result, 'alpha',
	'T10: after flush -- old table name works');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_predrop';
	SELECT count(*) FROM will_drop;
});
is($result, '3',
	'T10: after flush -- dropped table still queryable');

# Crash and recover
$node->stop('immediate');
$node->start;

$node->safe_psql('postgres',
	'CREATE EXTENSION IF NOT EXISTS test_strata_smgr');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

$result = $node->safe_psql('postgres',
	"SELECT strata_ts_lsn_lookup('$ts_add1')");
ok($result ne '',
	"T10: ts-lsn lookup works after crash (LSN: $result)");

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_add1';
	SELECT id, val FROM add_col_test ORDER BY id;
});
is($result, "1|one\n2|two",
	'T10: after crash -- ADD COLUMN pre-DDL correct');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_multi2';
	SELECT id, a, b FROM multi_ddl;
});
is($result, '1|original|100',
	'T10: after crash -- multi-DDL ts2 correct');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_predrop';
	SELECT val FROM will_drop WHERE id = 1;
});
is($result, 'keep_me',
	'T10: after crash -- dropped table queryable');

$result = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_type1';
	SELECT pg_typeof(val)::text FROM alter_type_test LIMIT 1;
});
is($result, 'text',
	'T10: after crash -- ALTER TYPE pre-DDL correct');


# T11: Same-connection TT cycling
# Verify SET/RESET/DML cycling within a single persistent connection.
# This exercises the three same-connection fixes:
#   - XactReadOnly restored on RESET (writes work after RESET)
#   - XLogFlush before WAL catch-up (recent commits visible)
#   - SLRU shared buffer bypass (correct CLOG visibility)

my $bg = $node->background_psql('postgres');

# Suppress NOTICE from SET/RESET strata.travel_time so query_safe
# does not treat them as errors.
$bg->query_safe("SET client_min_messages = warning");

# Setup: create table and insert initial data in the persistent session
$bg->query_safe("CREATE TABLE same_conn (id int PRIMARY KEY, val text)");
$bg->query_safe("INSERT INTO same_conn VALUES (1, 'first')");

# Catch up WAL so layers have the data
$bg->query_safe("SELECT strata_wal_catch_up()");
my $ts_sc1 = $bg->query_safe("SELECT clock_timestamp()::timestamptz::text");
chomp $ts_sc1;
$bg->query_safe("SELECT pg_sleep(1)");

$bg->query_safe("INSERT INTO same_conn VALUES (2, 'second')");
$bg->query_safe("SELECT strata_wal_catch_up()");
my $ts_sc2 = $bg->query_safe("SELECT clock_timestamp()::timestamptz::text");
chomp $ts_sc2;
$bg->query_safe("SELECT pg_sleep(1)");

$bg->query_safe("SET strata.travel_time = '$ts_sc1'");
my $r = $bg->query_safe("SELECT count(*) FROM same_conn");
chomp $r;
is($r, '1', 'T11: same-conn TT@ts1 sees 1 row');

$bg->query_safe("RESET strata.travel_time");
$bg->query_safe("INSERT INTO same_conn VALUES (3, 'third')");
pass('T11: INSERT succeeds after RESET in same connection');

$bg->query_safe("SELECT strata_wal_catch_up()");
my $ts_sc3 = $bg->query_safe("SELECT clock_timestamp()::timestamptz::text");
chomp $ts_sc3;

$bg->query_safe("SET strata.travel_time = '$ts_sc3'");
$r = $bg->query_safe("SELECT count(*) FROM same_conn");
chomp $r;
is($r, '3', 'T11: same-conn TT@ts3 sees 3 rows (including post-RESET insert)');

$bg->query_safe("SET strata.travel_time = '$ts_sc1'");
$r = $bg->query_safe("SELECT count(*) FROM same_conn");
chomp $r;
is($r, '1', 'T11: same-conn switch to older ts still sees 1 row');

$bg->query_safe("RESET strata.travel_time");
$bg->query_safe("UPDATE same_conn SET val = 'updated' WHERE id = 1");

$bg->query_safe("SELECT strata_wal_catch_up()");
my $ts_sc4 = $bg->query_safe("SELECT clock_timestamp()::timestamptz::text");
chomp $ts_sc4;

$bg->query_safe("SET strata.travel_time = '$ts_sc1'");
$r = $bg->query_safe("SELECT val FROM same_conn WHERE id = 1");
chomp $r;
is($r, 'first', 'T11: same-conn TT@ts1 sees original value after update');

$bg->query_safe("SET strata.travel_time = '$ts_sc4'");
$r = $bg->query_safe("SELECT val FROM same_conn WHERE id = 1");
chomp $r;
is($r, 'updated', 'T11: same-conn TT@ts4 sees updated value');

$bg->query_safe("RESET strata.travel_time");
$bg->query_safe("DELETE FROM same_conn WHERE id = 2");

$bg->query_safe("SELECT strata_wal_catch_up()");

$bg->query_safe("SET strata.travel_time = '$ts_sc2'");
$r = $bg->query_safe("SELECT count(*) FROM same_conn WHERE id = 2");
chomp $r;
is($r, '1', 'T11: same-conn TT@ts2 still sees deleted row');

$bg->query_safe("RESET strata.travel_time");
$r = $bg->query_safe("SELECT count(*) FROM same_conn WHERE id = 2");
chomp $r;
is($r, '0', 'T11: same-conn current state has no deleted row');

$bg->query_safe("BEGIN");
$bg->query_safe("SET LOCAL strata.travel_time = '$ts_sc1'");
$r = $bg->query_safe("SELECT count(*) FROM same_conn");
chomp $r;
is($r, '1', 'T11: SET LOCAL TT in persistent session works');
$bg->query_safe("COMMIT");

$bg->query_safe("INSERT INTO same_conn VALUES (4, 'after_local')");
pass('T11: INSERT works after SET LOCAL transaction ends');

$bg->quit;


# Done

$node->stop;
done_testing();
