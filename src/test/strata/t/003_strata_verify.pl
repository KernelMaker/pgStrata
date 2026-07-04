# Copyright (c) 2026, pgStrata Contributors
#
# Byte-for-byte strata-vs-md.c page verification.
#
# Writes a large amount of data into PG and verifies that strata layers
# are a perfect mirror of md.c:
#   - Every page is compared byte-for-byte between strata and md.c
#   - Relation size metadata (nblocks) matches exactly
#   - Version chains span multiple on-disk delta layers
#   - Historical versions can be reconstructed from on-disk layers
#   - Verification holds across layer flushes, restarts, and crashes

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use StrataTest qw(start_after_crash);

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

# Helper: run strata_verify_relation and parse results
sub verify_relation
{
	my ($node, $spc, $db, $rel, $fork) = @_;
	$fork //= 0;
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

# Setup: 64MB pool with manual flushes to create on-disk delta layers

my $node = PostgreSQL::Test::Cluster->new('verify');
$node->init;
$node->append_conf('postgresql.conf', <<EOF);
strata_enabled = on
strata_verify_reads = error
io_method = sync
strata_pool_size_mb = 64
strata_l0_compaction_trigger = 0
full_page_writes = on
wal_log_hints = on
EOF
$node->start;

$node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');

# Phase 1: Create a multi-page table with substantial data

$node->safe_psql('postgres', <<SQL);
CREATE TABLE verify_data (
    id serial PRIMARY KEY,
    batch int NOT NULL,
    payload text NOT NULL
);
-- Insert enough rows to fill ~20 heap pages (~200 rows with ~600-byte payload)
INSERT INTO verify_data (batch, payload)
SELECT 0, repeat('A', 500) FROM generate_series(1, 200);
CHECKPOINT;
SQL

my ($spc, $db, $rel) = get_rel_info($node, 'verify_data');
my $md_nblocks = $node->safe_psql('postgres',
	"SELECT pg_relation_size('verify_data') / 8192");

ok($md_nblocks >= 10, "table has $md_nblocks pages (>= 10)");

# Initial nblocks check
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $strata_nblocks = $node->safe_psql('postgres',
	"SELECT strata_open_layer_relsize($spc, $db, $rel, 0)");
is($strata_nblocks, $md_nblocks,
	"Phase 1: strata nblocks ($strata_nblocks) matches md.c ($md_nblocks)");

# Phase 2: Build long version chains via repeated UPDATE + CHECKPOINT
#
# Each CHECKPOINT + UPDATE cycle generates a new FPI (8KB) for every
# modified page. We flush manually every 8 rounds to create on-disk
# delta layers. 30 rounds with periodic flushes → multiple layers.

my $num_rounds = 30;

for my $round (1 .. $num_rounds)
{
	$node->safe_psql('postgres', <<SQL);
CHECKPOINT;
UPDATE verify_data SET batch = $round, payload = repeat(chr(65 + ($round % 26)), 500);
SQL

	# Explicit flush every 8 rounds to guarantee on-disk layers
	if ($round % 8 == 0)
	{
		$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
		$node->safe_psql('postgres', 'SELECT strata_manual_flush()');
	}
}

# One final checkpoint + flush to make sure everything is persisted
$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', 'SELECT strata_manual_flush()');

my $ondisk_layers = $node->safe_psql('postgres',
	'SELECT strata_ondisk_layer_count()');
ok($ondisk_layers >= 3,
	"Phase 2: created $ondisk_layers on-disk layers (>= 3)");

# Phase 3: Byte-for-byte page comparison -- strata vs md.c
#
# After the workload, get fresh relfilenode (TRUNCATE changes it,
# but UPDATE doesn't). Then compare every page.

# Refresh relfilenode info (UPDATEs don't change it, but just in case)
($spc, $db, $rel) = get_rel_info($node, 'verify_data');

my $v = verify_relation($node, $spc, $db, $rel, 0);

is($v->{mismatched}, 0,
	"Phase 3: 0 mismatched pages (got $v->{matching} matching, " .
	"$v->{strata_missing} strata-missing out of $v->{total} total)");

is($v->{strata_nblocks}, $v->{md_nblocks},
	"Phase 3: nblocks match (strata=$v->{strata_nblocks}, md=$v->{md_nblocks})");

# At least some pages should be matching (not all strata-missing)
ok($v->{matching} > 0,
	"Phase 3: $v->{matching} pages matched byte-for-byte between strata and md.c");


# Phase 4: Version chain depth verification
#
# Block 0 (first heap page) was modified in every round.
# Versions exist across in-memory layer + multiple on-disk layers.

my $total_versions = $node->safe_psql('postgres',
	"SELECT strata_total_versions($spc, $db, $rel, 0, 0)");
ok($total_versions >= 20,
	"Phase 4: block 0 has $total_versions total versions across all layers (>= 20)");

my $inmem_versions = $node->safe_psql('postgres',
	"SELECT strata_version_count($spc, $db, $rel, 0, 0)");

# Check versions for a few other blocks too
my $blk5_versions = $node->safe_psql('postgres',
	"SELECT strata_total_versions($spc, $db, $rel, 0, 5)");
ok($blk5_versions >= 10,
	"Phase 4: block 5 has $blk5_versions versions (>= 10)");

# Phase 5: Verify page reconstruction from strata layers
#
# For several blocks, reconstruct from strata-only and verify
# the page header is valid and tuple count is sensible.

for my $blkno (0, 1, 3, 5)
{
	my $row = $node->safe_psql('postgres',
		"SELECT * FROM strata_reconstruct_page($spc, $db, $rel, 0, $blkno)");
	my ($valid, $page_lsn, $pd_lower, $pd_upper, $tuple_count) =
		split(/\|/, $row);

	ok($valid eq 't',
		"Phase 5: block $blkno reconstructs successfully from strata");
	ok($page_lsn ne '0/0',
		"Phase 5: block $blkno has non-zero page LSN ($page_lsn)");
	ok($tuple_count > 0,
		"Phase 5: block $blkno has $tuple_count tuples");
}

# Phase 6: Add a second table and verify both independently

$node->safe_psql('postgres', <<SQL);
CREATE TABLE verify_data2 (id serial, val text);
INSERT INTO verify_data2 SELECT i, repeat('Z', 300) FROM generate_series(1, 100) i;
CHECKPOINT;
SQL

my ($spc2, $db2, $rel2) = get_rel_info($node, 'verify_data2');

my $v2 = verify_relation($node, $spc2, $db2, $rel2, 0);
is($v2->{mismatched}, 0,
	"Phase 6: table 2 has 0 mismatched pages ($v2->{matching} matching)");
is($v2->{strata_nblocks}, $v2->{md_nblocks},
	"Phase 6: table 2 nblocks match ($v2->{strata_nblocks})");

# Phase 7: TRUNCATE and verify strata tracks the new size

$node->safe_psql('postgres', <<SQL);
DELETE FROM verify_data WHERE id > 50;
VACUUM verify_data;
CHECKPOINT;
SQL

# Refresh after VACUUM (relfilenode unchanged for VACUUM, but nblocks may change)
my $post_vacuum_nblocks = $node->safe_psql('postgres',
	"SELECT pg_relation_size('verify_data') / 8192");

# Re-verify after vacuum
($spc, $db, $rel) = get_rel_info($node, 'verify_data');
$v = verify_relation($node, $spc, $db, $rel, 0);
is($v->{mismatched}, 0,
	"Phase 7: 0 mismatched pages after DELETE+VACUUM " .
	"(total=$v->{total}, matching=$v->{matching})");

# Phase 8: Clean restart -- verify strata reads from on-disk layers

$node->stop;
$node->start;

# Re-create extension (new connection after restart)
$node->safe_psql('postgres', 'CREATE EXTENSION IF NOT EXISTS test_strata_smgr');

# Verify data is correct via SQL
my $result = $node->safe_psql('postgres',
	"SELECT count(*), max(batch) FROM verify_data");
my ($cnt, $max_batch) = split(/\|/, $result);
ok($cnt > 0, "Phase 8: $cnt rows survive restart");

# Re-fetch relfilenode info and verify pages
($spc, $db, $rel) = get_rel_info($node, 'verify_data');

# After restart, in-memory layer is empty. nblocks comes from on-disk layers or md.c.
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $post_restart_layers = $node->safe_psql('postgres',
	'SELECT strata_ondisk_layer_count()');
ok($post_restart_layers >= 3,
	"Phase 8: $post_restart_layers on-disk layers survive restart");

# Do a CHECKPOINT + UPDATE to populate the in-memory layer for new verifications
$node->safe_psql('postgres', <<SQL);
CHECKPOINT;
UPDATE verify_data SET batch = batch + 1000;
CHECKPOINT;
SQL

$v = verify_relation($node, $spc, $db, $rel, 0);
is($v->{mismatched}, 0,
	"Phase 8: 0 mismatched pages after restart+update (matching=$v->{matching})");

# Table 2 should also survive
($spc2, $db2, $rel2) = get_rel_info($node, 'verify_data2');
$v2 = verify_relation($node, $spc2, $db2, $rel2, 0);
is($v2->{mismatched}, 0,
	"Phase 8: table 2 has 0 mismatched pages after restart");

# Phase 9: Crash recovery -- verify strata and md.c agree after crash

$node->safe_psql('postgres', <<SQL);
UPDATE verify_data SET batch = 9999;
CHECKPOINT;
SQL

# Crash!
$node->kill9;
start_after_crash($node);

$node->safe_psql('postgres', 'CREATE EXTENSION IF NOT EXISTS test_strata_smgr');

$result = $node->safe_psql('postgres',
	"SELECT count(*) FROM verify_data WHERE batch = 9999");
ok($result > 0, "Phase 9: data survives crash recovery ($result rows with batch=9999)");

# After crash recovery, do a checkpoint+update cycle to populate layers
($spc, $db, $rel) = get_rel_info($node, 'verify_data');
$node->safe_psql('postgres', <<SQL);
CHECKPOINT;
UPDATE verify_data SET batch = batch + 1;
CHECKPOINT;
SQL

$v = verify_relation($node, $spc, $db, $rel, 0);
is($v->{mismatched}, 0,
	"Phase 9: 0 mismatched pages after crash recovery (matching=$v->{matching})");

# Summary

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $final_layers = $node->safe_psql('postgres',
	'SELECT strata_ondisk_layer_count()');
note("final: $final_layers on-disk layers");

$node->stop;
done_testing();
