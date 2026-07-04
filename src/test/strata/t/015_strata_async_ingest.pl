# Copyright (c) 2026, pgStrata Contributors
#
# Test: Async ingest worker -- partial page flushing and prompt ingestion.
#
# Verifies that when a backend commits many small transactions on the
# same WAL page, the ingest worker:
#   1. Gets notified after each XLogFlush (via StrataIngestWakeup)
#   2. Re-reads the partial page with updated flushRecPtr
#   3. Ingests all records promptly (no stuck on page boundary)
#   4. Produces correct page data readable from strata layers
#
# This exercises the B15 fix: GetFlushRecPtr boundary + partial readLen.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

# Helper: get relfilenode info for a table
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

# Setup

my $node = PostgreSQL::Test::Cluster->new('async_ingest');
$node->init;
$node->append_conf('postgresql.conf', <<EOF);
strata_enabled = on
strata_verify_reads = error
io_method = sync
full_page_writes = on
EOF
$node->start;

$node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');

my $result;

# Phase 1: Small serial commits -- each flush touches the same page
#
# INSERT one tiny row per transaction.  Each commit calls XLogFlush,
# which writes the partial WAL page to disk and wakes the ingest
# worker.  The worker must re-read the page each time (partial
# readLen cache miss) and ingest the new record.
#
# After each commit + catch-up, verify that strata has the correct
# data by reading the table's page 0 from the layer store.

$node->safe_psql('postgres',
	'CREATE TABLE async_test (id int, val text)');

# CHECKPOINT so the CREATE TABLE WAL is flushed and a fresh page starts
$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");

my ($spc, $db, $rel) = get_rel_info($node, 'async_test');

my $num_inserts = 20;

for my $i (1 .. $num_inserts)
{
	# Each INSERT is a separate transaction -- commit triggers XLogFlush
	$node->safe_psql('postgres',
		"INSERT INTO async_test VALUES ($i, 'row_$i')");

	# Catch up and verify
	$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");

	$result = $node->safe_psql('postgres',
		"SELECT tuple_count FROM strata_reconstruct_page($spc, $db, $rel, 0, 0)");
	is($result, "$i", "Phase 1: after insert $i, strata page has $i tuples");
}


# Phase 2: Verify page reconstruction from strata layers
#
# Confirm the reconstructed page from strata has correct structure.
# Uses strata_reconstruct_page (not strata_verify_relation which
# requires CHECKPOINT to handle PG's pre-extended empty pages).

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");

$result = $node->safe_psql('postgres',
	"SELECT valid, tuple_count FROM strata_reconstruct_page($spc, $db, $rel, 0, 0)");
my @v = split(/\|/, $result);
is($v[0], 't', "Phase 2: page 0 reconstruction valid");
is($v[1], "$num_inserts", "Phase 2: page 0 has $num_inserts tuples from layers");


# Phase 3: Rapid-fire inserts without per-row catch-up
#
# Insert many rows quickly (each in its own transaction), then do a
# single catch-up.  The ingest worker may batch multiple flushes into
# one read cycle.  Verify everything lands correctly.

my $rapid_count = 50;

for my $i (1 .. $rapid_count)
{
	$node->safe_psql('postgres',
		"INSERT INTO async_test VALUES (100 + $i, 'rapid_$i')");
}

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");

my $expected = $num_inserts + $rapid_count;
$result = $node->safe_psql('postgres',
	"SELECT count(*) FROM async_test");
is($result, "$expected", "Phase 3: table has $expected rows");

# Verify page reconstruction from layers
($spc, $db, $rel) = get_rel_info($node, 'async_test');
$result = $node->safe_psql('postgres',
	"SELECT valid FROM strata_reconstruct_page($spc, $db, $rel, 0, 0)");
is($result, 't', "Phase 3: page 0 reconstruction valid after rapid inserts");


# Phase 4: UPDATE cycle -- same tuples modified repeatedly
#
# Each UPDATE modifies rows on page 0, producing WAL deltas (not FPIs
# since no CHECKPOINT between updates).  The ingest worker must
# consume each delta promptly.

for my $round (1 .. 10)
{
	$node->safe_psql('postgres',
		"UPDATE async_test SET val = 'upd_${round}' WHERE id <= 5");
}

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");

# Verify the updated values are visible via normal SQL
$result = $node->safe_psql('postgres',
	"SELECT val FROM async_test WHERE id = 1");
is($result, 'upd_10', "Phase 4: final update visible via SQL");

# Verify page reconstruction from layers
$result = $node->safe_psql('postgres',
	"SELECT valid FROM strata_reconstruct_page($spc, $db, $rel, 0, 0)");
is($result, 't', "Phase 4: page 0 reconstruction valid after updates");


# Phase 5: Flush + restart -- ingested data survives
#
# Flush layers to disk, restart, re-ingest from WAL, and verify.

$node->safe_psql('postgres', "SELECT strata_manual_flush()");
$node->restart;

$node->safe_psql('postgres', 'CREATE EXTENSION IF NOT EXISTS test_strata_smgr');

$result = $node->safe_psql('postgres',
	"SELECT count(*) FROM async_test");
is($result, "$expected", "Phase 5: all $expected rows survive restart");

$result = $node->safe_psql('postgres',
	"SELECT val FROM async_test WHERE id = 1");
is($result, 'upd_10', "Phase 5: updated value survives restart");

# Verify page reconstruction after restart
($spc, $db, $rel) = get_rel_info($node, 'async_test');
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT valid FROM strata_reconstruct_page($spc, $db, $rel, 0, 0)");
is($result, 't', "Phase 5: page 0 reconstruction valid after restart");


# Phase 6: Crash recovery -- data survives without clean shutdown

# Write more data
for my $i (1 .. 10)
{
	$node->safe_psql('postgres',
		"INSERT INTO async_test VALUES (200 + $i, 'crash_$i')");
}
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");

# Crash (immediate stop)
$node->stop('immediate');
$node->start;

$node->safe_psql('postgres', 'CREATE EXTENSION IF NOT EXISTS test_strata_smgr');

my $post_crash_expected = $expected + 10;
$result = $node->safe_psql('postgres',
	"SELECT count(*) FROM async_test");
is($result, "$post_crash_expected",
	"Phase 6: all $post_crash_expected rows survive crash");

# Verify page reconstruction after crash recovery
($spc, $db, $rel) = get_rel_info($node, 'async_test');
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$result = $node->safe_psql('postgres',
	"SELECT valid FROM strata_reconstruct_page($spc, $db, $rel, 0, 0)");
is($result, 't', "Phase 6: page 0 reconstruction valid after crash recovery");


# Cleanup

$node->stop;
done_testing();
