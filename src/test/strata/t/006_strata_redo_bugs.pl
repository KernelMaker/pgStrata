# Copyright (c) 2026, pgStrata Contributors
#
# Test: WAL redo bug verification.
#
# Verifies specific bugs in strata_redo.c by exercising the redo engine
# via WAL delta records (second touch on the same page after checkpoint)
# and checking raw page fields from the strata-reconstructed page.
#
# Bug 1: PageSetPrunable missing in DELETE redo (pd_prune_xid not set)
# Bug 2: PageSetPrunable missing in UPDATE redo (pd_prune_xid not set)
# Bug 3: XLH_DELETE_IS_PARTITION_MOVE not handled (t_ctid wrong)
# Bug 4: XLH_INSERT_ALL_FROZEN_SET not handled (PD_ALL_VISIBLE not set)
#         Note: in practice, a subsequent VISIBLE WAL record sets the flag,
#         so this bug is masked.  The MULTI_INSERT redo is still wrong per PG.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

# Helpers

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

sub get_raw_page_header
{
	my ($node, $relname, $blkno) = @_;
	$blkno //= 0;
	my ($spc, $db, $rel) = get_rel_info($node, $relname);
	$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
	my $row = $node->safe_psql('postgres',
		"SELECT * FROM strata_raw_page_header($spc, $db, $rel, 0, $blkno)");
	my @cols = split(/\|/, $row);
	return {
		valid          => $cols[0],
		pd_prune_xid   => $cols[1],
		pd_all_visible => $cols[2],
	};
}

sub get_raw_tuple_ctid
{
	my ($node, $relname, $blkno, $offnum) = @_;
	my ($spc, $db, $rel) = get_rel_info($node, $relname);
	$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
	my $row = $node->safe_psql('postgres',
		"SELECT * FROM strata_raw_tuple_ctid($spc, $db, $rel, 0, $blkno, $offnum)");
	my @cols = split(/\|/, $row);
	return {
		valid              => $cols[0],
		ctid_block         => $cols[1],
		ctid_offset        => $cols[2],
		moved_partitions   => $cols[3],
	};
}

# Setup

my $node = PostgreSQL::Test::Cluster->new('redobugs');
$node->init;
$node->append_conf('postgresql.conf', <<EOF);
strata_enabled = on
strata_verify_reads = error
io_method = sync
strata_pool_size_mb = 64
full_page_writes = on
wal_log_hints = on
autovacuum = off
EOF
$node->start;

$node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');

# Phase 1: Bug -- PageSetPrunable missing in DELETE redo
# INSERT (FPI) then DELETE (delta) on same page.  DELETE redo must call
# PageSetPrunable so pd_prune_xid != 0.

$node->safe_psql('postgres', <<SQL);
CREATE TABLE t_prune_del (id int, val text);
CHECKPOINT;
SQL

$node->safe_psql('postgres',
	"INSERT INTO t_prune_del SELECT i, repeat('D', 100) FROM generate_series(1, 5) i");
$node->safe_psql('postgres', "DELETE FROM t_prune_del WHERE id = 1");

my $hdr = get_raw_page_header($node, 't_prune_del', 0);
is($hdr->{valid}, 't', 'Phase 1: strata page reconstruction valid');
isnt($hdr->{pd_prune_xid}, '0',
	"Phase 1 (DELETE pd_prune_xid): should be nonzero (got $hdr->{pd_prune_xid})");


# Phase 2: Bug -- PageSetPrunable missing in UPDATE redo
# Same pattern as Phase 1 but with UPDATE instead of DELETE.

$node->safe_psql('postgres', <<SQL);
CREATE TABLE t_prune_upd (id int, val text);
CHECKPOINT;
SQL

$node->safe_psql('postgres',
	"INSERT INTO t_prune_upd SELECT i, repeat('U', 100) FROM generate_series(1, 5) i");

$node->safe_psql('postgres',
	"UPDATE t_prune_upd SET val = repeat('V', 100) WHERE id = 1");

$hdr = get_raw_page_header($node, 't_prune_upd', 0);
is($hdr->{valid}, 't', 'Phase 2: strata page reconstruction valid');
isnt($hdr->{pd_prune_xid}, '0',
	"Phase 2 (UPDATE pd_prune_xid): should be nonzero (got $hdr->{pd_prune_xid})");


# Phase 3: Bug -- XLH_DELETE_IS_PARTITION_MOVE not handled
# Cross-partition UPDATE emits DELETE with IS_PARTITION_MOVE flag.
# Redo must call HeapTupleHeaderSetMovedPartitions, not set self-pointer.

$node->safe_psql('postgres', <<SQL);
CREATE TABLE t_partmove (id int, val int) PARTITION BY RANGE (val);
CREATE TABLE t_partmove_lo PARTITION OF t_partmove FOR VALUES FROM (1) TO (100);
CREATE TABLE t_partmove_hi PARTITION OF t_partmove FOR VALUES FROM (100) TO (200);
INSERT INTO t_partmove SELECT i, 10 FROM generate_series(1, 5) i;
CHECKPOINT;
SQL

# First touch (FPI), then cross-partition UPDATE (delta with PARTITION_MOVE)
$node->safe_psql('postgres',
	"INSERT INTO t_partmove VALUES (100, 10)");
$node->safe_psql('postgres',
	"UPDATE t_partmove SET val = 150 WHERE id = 100");
my $ctid = get_raw_tuple_ctid($node, 't_partmove_lo', 0, 6);
is($ctid->{valid}, 't', 'Phase 3: strata tuple read valid');
is($ctid->{moved_partitions}, 't',
	"Phase 3 (PARTITION_MOVE): deleted tuple should have moved_partitions flag");


# Phase 4: XLH_INSERT_ALL_FROZEN_SET in MULTI_INSERT redo
# COPY FREEZE requires PageSetAllVisible in MULTI_INSERT redo.
# Bug is masked by subsequent VISIBLE WAL record; we verify final page.

$node->safe_psql('postgres', 'CHECKPOINT');

my $copy_file = $node->data_dir . '/frozen_data.txt';
open(my $fh, '>', $copy_file) or die "Cannot open $copy_file: $!";
for my $i (1 .. 50) {
	print $fh "$i\t" . ('F' x 100) . "\n";
}
close($fh);

$node->safe_psql('postgres', <<SQL);
BEGIN;
CREATE TABLE t_frozen (id int, val text);
COPY t_frozen FROM '$copy_file' WITH (FREEZE);
COMMIT;
SQL
unlink($copy_file);

my $cnt = $node->safe_psql('postgres', 'SELECT count(*) FROM t_frozen');
is($cnt, '50', 'Phase 4: COPY FREEZE inserted 50 rows');

$hdr = get_raw_page_header($node, 't_frozen', 0);
is($hdr->{valid}, 't', 'Phase 4: strata page reconstruction valid');
is($hdr->{pd_all_visible}, 't',
	"Phase 4 (ALL_FROZEN_SET): page should be all-visible after COPY FREEZE");


# Done

$node->stop;
done_testing();
