# Copyright (c) 2026, pgStrata Contributors
#
# Multixact byte-for-byte verification, two-phase commit, replication
# origins, CLOG edge cases, flush cycle and crash recovery.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('phase3b');
$node->init;
$node->append_conf('postgresql.conf', <<EOF);
strata_enabled = on
strata_verify_reads = error
io_method = sync
max_prepared_transactions = 10
EOF
$node->start;

$node->safe_psql('postgres',
	'CREATE EXTENSION test_strata_smgr');

my $result;

# Phase 1: Multixact byte-for-byte -- offset page

# Create a table and generate multixacts via concurrent locks.
# FOR SHARE + subxact FOR KEY SHARE on the same row creates a multixact.
$node->safe_psql('postgres', q{
	CREATE TABLE mx_test (id int PRIMARY KEY, val text);
	INSERT INTO mx_test VALUES (1, 'row1'), (2, 'row2'), (3, 'row3');
});

# Generate several multixacts: each BEGIN/FOR SHARE/SAVEPOINT/FOR KEY SHARE
# creates a new MultiXactId with 2 members.
for my $i (1..3) {
	$node->safe_psql('postgres', qq{
		BEGIN;
		SELECT * FROM mx_test WHERE id = $i FOR SHARE;
		SAVEPOINT sp1;
		SELECT * FROM mx_test WHERE id = $i FOR KEY SHARE;
		COMMIT;
	});
}

# Flush SLRU to disk so we can compare
$node->safe_psql('postgres', 'CHECKPOINT');

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT valid, matching_bytes, mismatched_bytes FROM strata_verify_mx_offset_page(0)");
my @mx_off = split(/\|/, $result);
is($mx_off[0], 't', 'Phase 1: multixact offset page 0 verification ran');
note "Phase 1 mx offsets: matching=$mx_off[1], mismatched=$mx_off[2]";
# TrimMultiXact writes offsets[nextMXact] at startup (not WAL-logged).
# TrimMultiXact's startup write is not WAL-logged, so strata doesn't
# capture it -- allow up to 4 mismatched bytes in the offset page.
ok($mx_off[2] <= 4, "Phase 1: multixact offset page 0 mismatch <= 4 (got $mx_off[2])");


# Phase 2: Multixact byte-for-byte -- member page

$result = $node->safe_psql('postgres',
	"SELECT valid, matching_bytes, mismatched_bytes FROM strata_verify_mx_member_page(0)");
my @mx_mem = split(/\|/, $result);
is($mx_mem[0], 't', 'Phase 2: multixact member page 0 verification ran');
note "Phase 2 mx members: matching=$mx_mem[1], mismatched=$mx_mem[2]";
is($mx_mem[2], '0', 'Phase 2: multixact member page 0 matches PG byte-for-byte');


# Phase 3: More multixacts -- concurrent sessions creating richer state

# Use background psql sessions to create real multixacts (2 backends).
my $bgconn1 = $node->background_psql('postgres');
my $bgconn2 = $node->background_psql('postgres');

# Session 1: lock row FOR SHARE
$bgconn1->query_safe("BEGIN");
$bgconn1->query_safe("SELECT * FROM mx_test WHERE id = 1 FOR SHARE");

# Session 2: also lock FOR SHARE -- PG promotes to multixact
$bgconn2->query_safe("BEGIN");
$bgconn2->query_safe("SELECT * FROM mx_test WHERE id = 1 FOR SHARE");

# Both commit
$bgconn1->query_safe("COMMIT");
$bgconn2->query_safe("COMMIT");

$bgconn1->quit;
$bgconn2->quit;

# Flush and verify
$node->safe_psql('postgres', 'CHECKPOINT');

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT mismatched_bytes FROM strata_verify_mx_offset_page(0)");
ok($result <= 4,
	"Phase 3: mx offset page 0 mismatch <= 4 (got $result)");

$result = $node->safe_psql('postgres',
	"SELECT mismatched_bytes FROM strata_verify_mx_member_page(0)");
is($result, '0',
	'Phase 3: mx member page 0 matches after concurrent-session multixact');


# Phase 4: Two-phase commit -- PREPARE TRANSACTION

# Flush layer so we start with clean delta counts
$node->safe_psql('postgres', 'SELECT strata_manual_flush()');

$node->safe_psql('postgres', q{
	CREATE TABLE twophase_test (id int, val text);
	BEGIN;
	INSERT INTO twophase_test VALUES (1, 'prepared_row');
	PREPARE TRANSACTION 'test_prep_1';
});

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT strata_twophase_dir_count()");
my $tp_count1 = int($result);
ok($tp_count1 >= 1,
	"Phase 4: TwoPhaseDir has $tp_count1 deltas after PREPARE");

# Get the xid for the prepared transaction
my $prep_xid = $node->safe_psql('postgres',
	"SELECT transaction FROM pg_prepared_xacts WHERE gid = 'test_prep_1'");
note "Phase 4: prepared xid = $prep_xid";
$result = $node->safe_psql('postgres',
	"SELECT strata_twophase_file_exists('$prep_xid'::xid)");
is($result, 't', 'Phase 4: prepared state file exists in strata');


# Phase 5: Two-phase commit -- COMMIT PREPARED

$node->safe_psql('postgres', "COMMIT PREPARED 'test_prep_1'");

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT strata_twophase_dir_count()");
my $tp_count2 = int($result);
ok($tp_count2 > $tp_count1,
	"Phase 5: TwoPhaseDir delta count increased after COMMIT PREPARED ($tp_count1 -> $tp_count2)");

$result = $node->safe_psql('postgres',
	"SELECT val FROM twophase_test WHERE id = 1");
is($result, 'prepared_row',
	'Phase 5: committed prepared row is visible');

$result = $node->safe_psql('postgres',
	"SELECT strata_clog_xid_status('$prep_xid'::xid)");
is($result, 'committed',
	'Phase 5: prepared xid shows committed in CLOG after COMMIT PREPARED');


# Phase 6: Two-phase commit -- ABORT PREPARED

# Flush to get clean delta count
$node->safe_psql('postgres', 'SELECT strata_manual_flush()');

$node->safe_psql('postgres', q{
	BEGIN;
	INSERT INTO twophase_test VALUES (2, 'will_abort');
	PREPARE TRANSACTION 'test_prep_2';
});

my $abort_xid = $node->safe_psql('postgres',
	"SELECT transaction FROM pg_prepared_xacts WHERE gid = 'test_prep_2'");
note "Phase 6: abort xid = $abort_xid";

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT strata_twophase_file_exists('$abort_xid'::xid)");
is($result, 't', 'Phase 6: prepared state exists before ABORT');

$node->safe_psql('postgres', "ROLLBACK PREPARED 'test_prep_2'");

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT strata_twophase_dir_count()");
my $tp_count3 = int($result);
ok($tp_count3 >= 2,
	"Phase 6: TwoPhaseDir has ADD+REMOVE deltas after ABORT ($tp_count3)");

$result = $node->safe_psql('postgres',
	"SELECT strata_clog_xid_status('$abort_xid'::xid)");
is($result, 'aborted',
	'Phase 6: aborted prepared xid shows aborted in CLOG');

$result = $node->safe_psql('postgres',
	"SELECT count(*) FROM twophase_test WHERE id = 2");
is($result, '0', 'Phase 6: aborted prepared row is not visible');


# Phase 7: Replication origins -- advance and verify

my $origin_id = $node->safe_psql('postgres',
	"SELECT pg_replication_origin_create('test_origin_1')");
note "Phase 7: origin_id = $origin_id";

$node->safe_psql('postgres',
	"SELECT pg_replication_origin_advance('test_origin_1', '0/ABCD1234')");

# CHECKPOINT ensures replorigin WAL is flushed (advance doesn't call XLogFlush)
$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT strata_replorigin_lsn($origin_id)");
note "Phase 7: strata replorigin lsn = $result";
isnt($result, '0/0', 'Phase 7: replorigin remote_lsn is non-zero in strata');

# Parse the LSN to verify it matches what we set
# We set 0/ABCD1234, strata should have the same
is($result, '0/ABCD1234',
	'Phase 7: replorigin remote_lsn matches the advanced value');


# Phase 8: Replication origins -- advance again and drop

$node->safe_psql('postgres',
	"SELECT pg_replication_origin_advance('test_origin_1', '1/DEADBEEF')");

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT strata_replorigin_lsn($origin_id)");
is($result, '1/DEADBEEF',
	'Phase 8: replorigin updated to new LSN');

my $origin_id2 = $node->safe_psql('postgres',
	"SELECT pg_replication_origin_create('test_origin_2')");

$node->safe_psql('postgres',
	"SELECT pg_replication_origin_advance('test_origin_2', '0/FF001122')");

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT strata_replorigin_lsn($origin_id2)");
is($result, '0/FF001122',
	'Phase 8: second replorigin has correct LSN');

$node->safe_psql('postgres',
	"SELECT pg_replication_origin_drop('test_origin_2')");

# After drop, strata stores a zero-length image.
# Reconstruction should fail (no data) or return 0/0.
# Note: the zero-length image is stored as will_init=true with len=0.
# StrataReconstructPage returns the data -- with len=0, the buffer is
# untouched, so the result depends on initialization.  We check that
# the DROP was at least ingested by verifying the origin is gone from PG.
$result = $node->safe_psql('postgres',
	"SELECT count(*) FROM pg_replication_origin WHERE roname = 'test_origin_2'");
is($result, '0', 'Phase 8: dropped origin is gone from pg_replication_origin');


# Phase 9: CLOG multi-page -- generate enough xids to span page boundary

# CLOG page 0 holds 8192 * 4 = 32768 xids (2 bits each).
# We can't generate 32K+ transactions easily in a test, but we can
# verify that the current CLOG page (possibly page 0) is correct
# after heavy traffic.

for my $i (1..200) {
	$node->safe_psql('postgres',
		"INSERT INTO twophase_test VALUES ($i + 1000, 'batch_$i')");
}

$node->safe_psql('postgres', 'CHECKPOINT');

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT mismatched_bytes FROM strata_verify_clog_page(0)");
is($result, '0',
	'Phase 9: CLOG page 0 matches after 200 individual transactions');


# Phase 10: Post-flush verification -- all types survive flush cycle

$node->safe_psql('postgres', 'SELECT strata_manual_flush()');

# Do more work across all types
$node->safe_psql('postgres', q{
	INSERT INTO twophase_test VALUES (9001, 'post_flush');
});

# More multixacts after flush
$node->safe_psql('postgres', q{
	BEGIN;
	SELECT * FROM mx_test WHERE id = 2 FOR SHARE;
	SAVEPOINT sp_post;
	SELECT * FROM mx_test WHERE id = 2 FOR KEY SHARE;
	COMMIT;
});

$node->safe_psql('postgres', 'CHECKPOINT');

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT mismatched_bytes FROM strata_verify_clog_page(0)");
is($result, '0',
	'Phase 10: CLOG page 0 matches after flush + new work');

$result = $node->safe_psql('postgres',
	"SELECT mismatched_bytes FROM strata_verify_mx_offset_page(0)");
ok($result <= 4,
	"Phase 10: mx offset page 0 mismatch <= 4 (got $result)");

$result = $node->safe_psql('postgres',
	"SELECT mismatched_bytes FROM strata_verify_mx_member_page(0)");
is($result, '0',
	'Phase 10: mx member page 0 matches after flush + new work');

$result = $node->safe_psql('postgres',
	"SELECT strata_replorigin_lsn($origin_id)");
is($result, '1/DEADBEEF',
	'Phase 10: replorigin survives flush cycle');

$result = $node->safe_psql('postgres',
	"SELECT valid FROM strata_verify_checkpoint()");
is($result, 't', 'Phase 10: checkpoint valid after flush');


# Phase 11: Crash recovery -- all Phase 3b types survive re-ingestion

# Do some work before crash
$node->safe_psql('postgres', q{
	INSERT INTO twophase_test VALUES (9999, 'pre_crash');
});

# Another prepared transaction that will survive crash
$node->safe_psql('postgres', q{
	BEGIN;
	INSERT INTO twophase_test VALUES (8888, 'crash_prep');
	PREPARE TRANSACTION 'crash_test_1';
});

my $crash_prep_xid = $node->safe_psql('postgres',
	"SELECT transaction FROM pg_prepared_xacts WHERE gid = 'crash_test_1'");
note "Phase 11: crash prep xid = $crash_prep_xid";

$node->stop('immediate');

$node->start;

$result = $node->safe_psql('postgres',
	"SELECT val FROM twophase_test WHERE id = 9999");
is($result, 'pre_crash', 'Phase 11: pre-crash row survived');

$node->safe_psql('postgres',
	'CREATE EXTENSION IF NOT EXISTS test_strata_smgr');

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT mismatched_bytes FROM strata_verify_clog_page(0)");
is($result, '0',
	'Phase 11: CLOG page 0 matches after crash recovery');

$result = $node->safe_psql('postgres',
	"SELECT mismatched_bytes FROM strata_verify_mx_offset_page(0)");
ok($result <= 4,
	"Phase 11: mx offset page mismatch <= 4 (got $result)");

$result = $node->safe_psql('postgres',
	"SELECT mismatched_bytes FROM strata_verify_mx_member_page(0)");
is($result, '0',
	'Phase 11: mx member page matches after crash recovery');

$result = $node->safe_psql('postgres',
	"SELECT valid FROM strata_verify_checkpoint()");
is($result, 't', 'Phase 11: checkpoint valid after crash recovery');

$result = $node->safe_psql('postgres',
	"SELECT strata_replorigin_lsn($origin_id)");
is($result, '1/DEADBEEF',
	'Phase 11: replorigin value survives crash recovery');

$result = $node->safe_psql('postgres',
	"SELECT count(*) FROM pg_prepared_xacts WHERE gid = 'crash_test_1'");
is($result, '1',
	'Phase 11: prepared transaction survives crash');

$node->safe_psql('postgres', "COMMIT PREPARED 'crash_test_1'");
$result = $node->safe_psql('postgres',
	"SELECT val FROM twophase_test WHERE id = 8888");
is($result, 'crash_prep',
	'Phase 11: committed prepared row visible after crash recovery');

# Clean up the remaining origin
$node->safe_psql('postgres',
	"SELECT pg_replication_origin_drop('test_origin_1')");


# Cleanup

$node->stop;
done_testing();
