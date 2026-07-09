# Copyright (c) 2026, pgStrata Contributors
#
# A Time Travel query must not emit WAL that touches user relations.
#
# TT reads reconstruct historical pages into local buffers.  Opportunistic
# pruning on such a page would XLogInsert a real PRUNE record built from
# historical line pointers: crash recovery would replay it onto the
# current page, and strata would ingest it into layer history.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('tt_no_wal');
$node->init;
$node->append_conf('postgresql.conf', <<EOF);
strata_enabled = on
strata_verify_reads = error
io_method = sync
EOF
$node->start;

$node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');

# Build pages that are deterministically prunable: pack pages full, then
# delete every row.  Free space stays near zero until something prunes,
# and pd_prune_xid (the delete) is committed and removable, so the next
# scan of any page must attempt opportunistic pruning.
$node->safe_psql('postgres', q{
	CREATE TABLE prune_bait (id int PRIMARY KEY, v int)
	    WITH (autovacuum_enabled = off);
	INSERT INTO prune_bait SELECT i, 0 FROM generate_series(1, 1000) i;
	DELETE FROM prune_bait;
});
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
$node->safe_psql('postgres', 'SELECT strata_manual_flush()');
my $t1 = $node->safe_psql('postgres',
	'SELECT clock_timestamp()::timestamptz::text');
sleep 1;

my $lsn_before = $node->safe_psql('postgres',
	'SELECT pg_current_wal_insert_lsn()');

# The TT scan visits every page of the historical table image (all rows
# deleted before T1, so the historical count is 0).
my ($ret, $out, $err) = $node->psql('postgres', qq{
	SET strata.travel_time = '$t1';
	SELECT count(*) FROM prune_bait;
});
is($ret, 0, 'TT scan of prunable pages succeeds') or diag($err);
is($out, '0', 'TT scan returns correct historical count');

my $lsn_after = $node->safe_psql('postgres',
	'SELECT pg_current_wal_insert_lsn()');

# WAL from a plain SELECT is not flushed by anything; force it to disk
# so pg_waldump can see it.
$node->safe_psql('postgres', 'SELECT pg_switch_wal()');

# Nothing in the WAL emitted while the TT query ran may be a prune.
my ($wd_stdout, $wd_stderr) = run_command(
	[ 'pg_waldump', '-p', $node->data_dir . '/pg_wal',
	  '-s', $lsn_before, '-e', $lsn_after ]);
unlike($wd_stdout, qr/PRUNE/,
	'TT query emitted no prune WAL records');

# Control: the same pages ARE prunable — a normal scan does emit a
# prune record — proving both the bait and the pg_waldump check work.
my $lsn_c0 = $node->safe_psql('postgres',
	'SELECT pg_current_wal_insert_lsn()');
$node->safe_psql('postgres', 'SELECT count(*) FROM prune_bait');
my $lsn_c1 = $node->safe_psql('postgres',
	'SELECT pg_current_wal_insert_lsn()');
$node->safe_psql('postgres', 'SELECT pg_switch_wal()');
($wd_stdout, $wd_stderr) = run_command(
	[ 'pg_waldump', '-p', $node->data_dir . '/pg_wal',
	  '-s', $lsn_c0, '-e', $lsn_c1 ]);
like($wd_stdout, qr/PRUNE/,
	'control: normal scan of the same pages emits a prune record')
	or diag("stdout: " . substr($wd_stdout // '', 0, 500) .
			"\nstderr: " . substr($wd_stderr // '', 0, 500));

# And the TT session must not have dirtied anything that later reads
# would trip over: a fresh normal read still verifies cleanly
# (strata_verify_reads = error is active).
($ret, $out, $err) = $node->psql('postgres',
	'SELECT count(*) FROM prune_bait');
is($ret, 0, 'normal verified read succeeds after TT scan') or diag($err);
is($out, '0', 'normal read returns current count');

$node->stop;

done_testing();
