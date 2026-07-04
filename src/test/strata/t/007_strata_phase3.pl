# Copyright (c) 2026, pgStrata Contributors
#
# Phase 3: Full I/O Routing -- CLOG, checkpoint, relmap, dbdir verification.
#
# Tests that the strata engine correctly captures:
#   - CLOG pages (transaction commit/abort status)
#   - Checkpoint state
#   - Relmapper (pg_filenode.map)
#   - Database directory deltas
#   - Multixact (zero pages + create)
#   - Crash recovery re-ingestion of all new record types

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

# Phase 1: CLOG basics -- committed/aborted transaction status

my $node = PostgreSQL::Test::Cluster->new('phase3');
$node->init;
$node->append_conf('postgresql.conf', <<EOF);
strata_enabled = on
strata_verify_reads = error
io_method = sync
EOF
$node->start;

# Create the test extension
$node->safe_psql('postgres',
	'CREATE EXTENSION test_strata_smgr');

my $result;

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres', 'SELECT strata_is_enabled()');
is($result, 't', 'Phase 1: strata enabled');

$node->safe_psql('postgres', 'CREATE TABLE clog_test (id int, val text)');
$node->safe_psql('postgres',
	"INSERT INTO clog_test VALUES (1, 'committed_row')");

# Get the xid of the last committed transaction
my $committed_xid = $node->safe_psql('postgres',
	"SELECT txid_current()");
$node->safe_psql('postgres',
	"INSERT INTO clog_test VALUES (2, 'another')");

$node->safe_psql('postgres', 'CHECKPOINT');

# The committed_xid transaction should show as committed
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT strata_clog_xid_status('$committed_xid'::xid)");
is($result, 'committed', 'Phase 1: committed xid shows as committed in strata CLOG');

$node->safe_psql('postgres', q{
	DO $$
	DECLARE
		v_xid text;
	BEGIN
		INSERT INTO clog_test VALUES (99, 'will_abort');
		v_xid := txid_current()::text;
		RAISE NOTICE 'abort_xid=%', v_xid;
		RAISE EXCEPTION 'deliberate abort';
	EXCEPTION WHEN OTHERS THEN
		-- aborted
		NULL;
	END $$;
});

# The aborted xid is harder to capture directly, but we can verify
# the committed page is correct byte-for-byte

$node->safe_psql('postgres', 'CHECKPOINT');  # flush SLRU to disk
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT valid, matching_bytes, mismatched_bytes FROM strata_verify_clog_page(0)");
my @clog_verify = split(/\|/, $result);
is($clog_verify[0], 't', 'Phase 1: CLOG page 0 verification ran successfully');
note "Phase 1 clog verify: matching=$clog_verify[1], mismatched=$clog_verify[2]";
is($clog_verify[2], '0', 'Phase 1: CLOG page 0 matches PG byte-for-byte');

$node->safe_psql('postgres', q{
	BEGIN;
	INSERT INTO clog_test VALUES (10, 'parent');
	SAVEPOINT sp1;
	INSERT INTO clog_test VALUES (11, 'child1');
	SAVEPOINT sp2;
	INSERT INTO clog_test VALUES (12, 'child2');
	COMMIT;
});

# Verify CLOG page 0 still matches after subxid commit
# CHECKPOINT ensures PG's SLRU buffers are flushed to pg_xact/ files
$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT mismatched_bytes FROM strata_verify_clog_page(0)");
is($result, '0', 'Phase 1: CLOG page 0 matches after subxid commit');


# Phase 2: Checkpoint verification

$node->safe_psql('postgres', 'CHECKPOINT');

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT valid FROM strata_verify_checkpoint()");
is($result, 't', 'Phase 2: checkpoint found in strata');

$result = $node->safe_psql('postgres',
	"SELECT redo_lsn FROM strata_verify_checkpoint()");
isnt($result, '0/0', 'Phase 2: checkpoint redo_lsn is non-zero');

$result = $node->safe_psql('postgres',
	"SELECT next_oid FROM strata_verify_checkpoint()");
my $next_oid = int($result);
ok($next_oid > 0, "Phase 2: checkpoint nextOid=$next_oid > 0");

$result = $node->safe_psql('postgres',
	"SELECT next_xid FROM strata_verify_checkpoint()");
my $next_xid = int($result);
ok($next_xid > 0, "Phase 2: checkpoint nextXid=$next_xid > 0");


# Phase 3: Relmapper verification

# Global tablespace OID = 1664 (GLOBALTABLESPACE_OID)
$result = $node->safe_psql('postgres',
	"SELECT valid, matches_pg FROM strata_verify_relmap(1664, 0)");
my @relmap_global = split(/\|/, $result);
is($relmap_global[0], 't', 'Phase 3: global relmap found in strata');
is($relmap_global[1], 't', 'Phase 3: global relmap matches pg_filenode.map');

my $db_oid = $node->safe_psql('postgres',
	"SELECT oid FROM pg_database WHERE datname = 'postgres'");
$result = $node->safe_psql('postgres',
	"SELECT valid, matches_pg FROM strata_verify_relmap(1663, $db_oid)");
my @relmap_db = split(/\|/, $result);
is($relmap_db[0], 't', 'Phase 3: database relmap found in strata');
is($relmap_db[1], 't', 'Phase 3: database relmap matches pg_filenode.map');


# Phase 4: Database directory deltas

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', 'SELECT strata_manual_flush()');

$node->safe_psql('postgres', 'CREATE DATABASE phase3_testdb');

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT strata_dbdir_delta_count()");
my $delta_count = int($result);
ok($delta_count >= 1, "Phase 4: DbDir has $delta_count deltas after CREATE DATABASE");

$node->safe_psql('postgres', 'DROP DATABASE phase3_testdb');

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT strata_dbdir_delta_count()");
my $delta_count2 = int($result);
ok($delta_count2 > $delta_count,
	"Phase 4: DbDir delta count increased after DROP ($delta_count -> $delta_count2)");


# Phase 5: Multixact (via SELECT FOR SHARE which creates multixacts)

$node->safe_psql('postgres', q{
	CREATE TABLE mx_test (id int PRIMARY KEY, val text);
	INSERT INTO mx_test VALUES (1, 'row1');
});

# Two concurrent sessions locking the same row create a multixact.
# We use a single-backend approach: FOR SHARE + FOR KEY SHARE in subxacts.
$node->safe_psql('postgres', q{
	BEGIN;
	SELECT * FROM mx_test WHERE id = 1 FOR SHARE;
	SAVEPOINT sp1;
	SELECT * FROM mx_test WHERE id = 1 FOR KEY SHARE;
	COMMIT;
});

# Just verify the multixact didn't break anything -- the real test is
# that the multixact WAL records were ingested without errors.
$result = $node->safe_psql('postgres',
	"SELECT count(*) FROM mx_test WHERE id = 1");
is($result, '1', 'Phase 5: multixact operations succeeded');


# Phase 6: Crash recovery -- re-ingestion of Phase 3 records

$node->safe_psql('postgres', q{
	INSERT INTO clog_test VALUES (100, repeat('X', 100));
	INSERT INTO clog_test VALUES (101, repeat('Y', 100));
});

my $pre_crash_xid = $node->safe_psql('postgres',
	"SELECT txid_current()");
$node->safe_psql('postgres',
	"INSERT INTO clog_test VALUES (102, 'pre_crash')");

$node->stop('immediate');

$node->start;

$result = $node->safe_psql('postgres',
	"SELECT count(*) FROM clog_test WHERE id >= 100");
ok(int($result) >= 3, "Phase 6: rows survived crash recovery (count=$result)");

$node->safe_psql('postgres',
	'CREATE EXTENSION IF NOT EXISTS test_strata_smgr');

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT strata_clog_xid_status('$pre_crash_xid'::xid)");
is($result, 'committed',
	'Phase 6: pre-crash xid still shows committed after re-ingestion');

$result = $node->safe_psql('postgres',
	"SELECT mismatched_bytes FROM strata_verify_clog_page(0)");
is($result, '0', 'Phase 6: CLOG page 0 matches after crash recovery');

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT valid FROM strata_verify_checkpoint()");
is($result, 't', 'Phase 6: checkpoint valid after crash recovery');


# Phase 7: CLOG after heavy workload -- verify page with many xids

for my $i (200..249) {
	$node->safe_psql('postgres',
		"INSERT INTO clog_test VALUES ($i, 'batch_$i')");
}

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT mismatched_bytes FROM strata_verify_clog_page(0)");
is($result, '0', 'Phase 7: CLOG page 0 matches after 50 individual inserts');


# Cleanup

$node->stop;
done_testing();
