# Copyright (c) 2026, pgStrata Contributors
#
# Time Travel read infrastructure: verifies that reconstruction at a
# specific historical LSN returns the correct state for SLRU pages,
# metadata (checkpoint, relmap), relation existence, and page reads.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('pre_phase4');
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

# Get the database OID for later use
my $db_oid = $node->safe_psql('postgres',
	"SELECT oid FROM pg_database WHERE datname = 'postgres'");


# Phase 1: G3 -- strata_exists in Time Travel mode
#
# The G3 fix adds layer search to strata_exists and bypasses the
# shmem cache in TT mode.  A relation found in layers at the target
# LSN returns true; one not yet created at that LSN returns false.

# Record LSN before creating the table
my $before_create_lsn = $node->safe_psql('postgres',
	"SELECT pg_current_wal_insert_lsn()::text");

# Create table and insert data
$node->safe_psql('postgres',
	'CREATE TABLE tt_test (id int, val text)');
$node->safe_psql('postgres',
	q{INSERT INTO tt_test VALUES (1, repeat('A', 100))});

# Catch up WAL so the table's relsize key is in layers
$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

my $after_create_lsn = $node->safe_psql('postgres',
	"SELECT pg_current_wal_insert_lsn()::text");

# Get relation OIDs
my $rel_info = $node->safe_psql('postgres', q{
	SELECT CASE WHEN reltablespace = 0 THEN 1663 ELSE reltablespace END,
	       relfilenode
	FROM pg_class WHERE relname = 'tt_test'
});
my ($spc, $relfilenode) = split(/\|/, $rel_info);

note "Phase 1: spc=$spc db=$db_oid rel=$relfilenode";
note "Phase 1: before=$before_create_lsn after=$after_create_lsn";

$result = $node->safe_psql('postgres',
	"SELECT strata_tt_exists($spc, $db_oid, $relfilenode, 0, '$after_create_lsn')");
is($result, 't', 'G3: relation exists in layers at post-create LSN');

$result = $node->safe_psql('postgres',
	"SELECT strata_tt_exists($spc, $db_oid, $relfilenode, 0, '$before_create_lsn')");
is($result, 'f', 'G3: relation not in layers at pre-create LSN');

$result = $node->safe_psql('postgres',
	"SELECT strata_tt_exists($spc, $db_oid, $relfilenode, 2, '$after_create_lsn')");
is($result, 'f', 'G3: non-existent fork returns false in TT mode');


# Phase 2: G4 -- Page reads in Time Travel mode

$result = $node->safe_psql('postgres',
	"SELECT valid, tuple_count FROM strata_tt_read_page($spc, $db_oid, $relfilenode, 0, 0, '$after_create_lsn')");
my @p2 = split(/\|/, $result);
is($p2[0], 't', 'G4: page 0 read succeeds in TT mode');

is($p2[1], '1', 'G4: page 0 has 1 tuple at post-create LSN');

# Insert more rows -- all fit on page 0 (short tuples)
for my $i (2..10) {
	$node->safe_psql('postgres',
		"INSERT INTO tt_test VALUES ($i, repeat('B', 100))");
}
$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

my $after_inserts_lsn = $node->safe_psql('postgres',
	"SELECT pg_current_wal_insert_lsn()::text");

$result = $node->safe_psql('postgres',
	"SELECT tuple_count FROM strata_tt_read_page($spc, $db_oid, $relfilenode, 0, 0, '$after_inserts_lsn')");
ok($result > 1, "G4: page has $result tuples at later LSN (> 1)");

$result = $node->safe_psql('postgres',
	"SELECT tuple_count FROM strata_tt_read_page($spc, $db_oid, $relfilenode, 0, 0, '$after_create_lsn')");
is($result, '1', 'G4: page at historical LSN still shows 1 tuple');


# Phase 3: G1 -- CLOG reads at historical LSN
#
# The G1 fix adds a hook in SlruPhysicalReadPage that redirects SLRU
# reads to strata layers in TT mode.  We test the reconstruction
# logic directly: at a historical LSN, a committed xid should show
# as committed, but a not-yet-committed xid should show in_progress.

$node->safe_psql('postgres', 'CREATE TABLE clog_tt_test (id int)');

# Helper function: INSERT + return txid in one transaction
$node->safe_psql('postgres', q{
	CREATE FUNCTION insert_and_return_xid(val int) RETURNS bigint AS $$
	BEGIN
		INSERT INTO clog_tt_test VALUES (val);
		RETURN txid_current();
	END;
	$$ LANGUAGE plpgsql;
});

# Commit xid1
my $xid1 = $node->safe_psql('postgres',
	"SELECT insert_and_return_xid(1)");
note "Phase 3: xid1 = $xid1";

$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $mid_lsn = $node->safe_psql('postgres',
	"SELECT pg_current_wal_insert_lsn()::text");

# Commit xid2 (after mid_lsn)
my $xid2 = $node->safe_psql('postgres',
	"SELECT insert_and_return_xid(2)");
note "Phase 3: xid2 = $xid2";

$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $end_lsn = $node->safe_psql('postgres',
	"SELECT pg_current_wal_insert_lsn()::text");

note "Phase 3: mid=$mid_lsn end=$end_lsn";

$result = $node->safe_psql('postgres',
	"SELECT strata_tt_clog_status('$xid1'::xid, '$end_lsn')");
is($result, 'committed', 'G1: xid1 committed at end_lsn');

$result = $node->safe_psql('postgres',
	"SELECT strata_tt_clog_status('$xid2'::xid, '$end_lsn')");
is($result, 'committed', 'G1: xid2 committed at end_lsn');

$result = $node->safe_psql('postgres',
	"SELECT strata_tt_clog_status('$xid1'::xid, '$mid_lsn')");
is($result, 'committed', 'G1: xid1 committed at historical mid_lsn');

$result = $node->safe_psql('postgres',
	"SELECT strata_tt_clog_status('$xid2'::xid, '$mid_lsn')");
is($result, 'in_progress', 'G1: xid2 in_progress at historical mid_lsn');


# Phase 4: G2 -- Checkpoint and relmap at specific LSN
#
# The G2 fix adds hooks in relmapper.c and provides
# StrataReadCheckpointAtLsn / StrataReadRelMapAtLsn for Time Travel
# metadata reads.  We test that these return valid data at a known LSN.

$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

my $cp_lsn = $node->safe_psql('postgres',
	"SELECT pg_current_wal_insert_lsn()::text");
note "Phase 4: checkpoint LSN = $cp_lsn";

$result = $node->safe_psql('postgres',
	"SELECT valid FROM strata_tt_checkpoint('$cp_lsn')");
is($result, 't', 'G2: checkpoint found at current LSN');

$result = $node->safe_psql('postgres',
	"SELECT redo_lsn FROM strata_tt_checkpoint('$cp_lsn')");
isnt($result, '0/0', "G2: checkpoint redo_lsn non-zero ($result)");

$result = $node->safe_psql('postgres',
	"SELECT matches_pg FROM strata_tt_relmap(1663, $db_oid, '$cp_lsn')");
is($result, 't', 'G2: database relmap matches pg_filenode.map');

$result = $node->safe_psql('postgres',
	"SELECT matches_pg FROM strata_tt_relmap(1664, 0, '$cp_lsn')");
is($result, 't', 'G2: global relmap matches pg_filenode.map');


# Phase 5: flush cycle + crash recovery

# Flush in-memory layer to delta layer on disk
$node->safe_psql('postgres', 'SELECT strata_manual_flush()');

$result = $node->safe_psql('postgres',
	"SELECT strata_tt_exists($spc, $db_oid, $relfilenode, 0, '$after_create_lsn')");
is($result, 't', 'Phase 5: relation exists after flush');

$result = $node->safe_psql('postgres',
	"SELECT tuple_count FROM strata_tt_read_page($spc, $db_oid, $relfilenode, 0, 0, '$after_create_lsn')");
is($result, '1', 'Phase 5: historical page from delta layer has 1 tuple');

$result = $node->safe_psql('postgres',
	"SELECT strata_tt_clog_status('$xid2'::xid, '$mid_lsn')");
is($result, 'in_progress', 'Phase 5: CLOG historical view preserved after flush');

# Crash and restart -- forces WAL re-ingestion
$node->stop('immediate');
$node->start;

$node->safe_psql('postgres',
	'CREATE EXTENSION IF NOT EXISTS test_strata_smgr');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

my $recovery_lsn = $node->safe_psql('postgres',
	"SELECT pg_current_wal_insert_lsn()::text");

$result = $node->safe_psql('postgres',
	"SELECT strata_tt_exists($spc, $db_oid, $relfilenode, 0, '$recovery_lsn')");
is($result, 't', 'Phase 5: relation exists after crash recovery');

$result = $node->safe_psql('postgres',
	"SELECT strata_tt_clog_status('$xid1'::xid, '$recovery_lsn')");
is($result, 'committed', 'Phase 5: CLOG xid1 committed after crash recovery');

$result = $node->safe_psql('postgres',
	"SELECT valid FROM strata_tt_checkpoint('$recovery_lsn')");
is($result, 't', 'Phase 5: checkpoint valid after crash recovery');


# Cleanup

$node->stop;
done_testing();
