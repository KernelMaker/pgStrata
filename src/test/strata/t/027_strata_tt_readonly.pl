# Copyright (c) 2026, pgStrata Contributors
#
# Time Travel write barrier.
#
# XactReadOnly is advisory: BEGIN READ WRITE / SET transaction_read_only
# = off bypass it, and VACUUM ignores it entirely.  Any write attempt in
# a TT session operates on historical page reconstructions in local
# buffers and would emit real WAL built from historical state.  The
# barrier must be structural: a clean ERROR, no WAL, and the server must
# survive.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('tt_readonly');
$node->init;
$node->append_conf('postgresql.conf', <<EOF);
strata_enabled = on
strata_verify_reads = error
io_method = sync
EOF
$node->start;

$node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');
$node->safe_psql('postgres', q{
	CREATE TABLE ro_test (id int PRIMARY KEY, v int)
	    WITH (autovacuum_enabled = off);
	INSERT INTO ro_test SELECT i, 0 FROM generate_series(1, 100) i;
	CREATE SEQUENCE ro_seq;
});
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
$node->safe_psql('postgres', 'SELECT strata_manual_flush()');
my $t1 = $node->safe_psql('postgres',
	'SELECT clock_timestamp()::timestamptz::text');
sleep 1;

my $lsn_before = $node->safe_psql('postgres',
	'SELECT pg_current_wal_insert_lsn()');

my ($ret, $out, $err);

# Plain DML is rejected (this much worked before too)
($ret, $out, $err) = $node->psql('postgres', qq{
	SET strata.travel_time = '$t1';
	UPDATE ro_test SET v = 1 WHERE id = 1;
});
isnt($ret, 0, 'plain TT UPDATE is rejected');
like($err, qr/read-only transaction|cannot assign a transaction ID during time travel/,
	'plain TT UPDATE fails with the read-only error');

# Bypass 1: BEGIN ... READ WRITE
($ret, $out, $err) = $node->psql('postgres', qq{
	SET strata.travel_time = '$t1';
	BEGIN TRANSACTION READ WRITE;
	UPDATE ro_test SET v = 1 WHERE id = 1;
	COMMIT;
});
isnt($ret, 0, 'TT UPDATE via BEGIN READ WRITE is rejected');
like($err, qr/cannot assign a transaction ID during time travel/,
	'READ WRITE bypass is stopped by the xid barrier');
unlike($err, qr/server closed the connection|PANIC/,
	'READ WRITE bypass dies cleanly, not by crash');

# Bypass 2: SET transaction_read_only = off
($ret, $out, $err) = $node->psql('postgres', qq{
	SET strata.travel_time = '$t1';
	BEGIN;
	SET transaction_read_only = off;
	INSERT INTO ro_test VALUES (1000, 1);
	COMMIT;
});
isnt($ret, 0, 'TT INSERT via transaction_read_only=off is rejected');
like($err, qr/cannot assign a transaction ID during time travel/,
	'read_only=off bypass is stopped by the xid barrier');
unlike($err, qr/server closed the connection|PANIC/,
	'read_only=off bypass dies cleanly, not by crash');

# Bypass 3: VACUUM ignores XactReadOnly and assigns no xid, but its
# page reads route through TT local buffers (historical pages).
($ret, $out, $err) = $node->psql('postgres', qq{
	SET strata.travel_time = '$t1';
	VACUUM ro_test;
});
isnt($ret, 0, 'VACUUM in a TT session is rejected');
like($err, qr/cannot run VACUUM during time travel/,
	'VACUUM is rejected by the time travel check');
unlike($err, qr/server closed the connection|PANIC/,
	'VACUUM dies cleanly, not by crash');

# Bypass 4: nextval writes the sequence page and WAL-logs it.  With the
# read-only flag turned off it reaches the sequence code, which assigns
# an xid before touching the page, so the barrier must catch it there.
($ret, $out, $err) = $node->psql('postgres', qq{
	SET strata.travel_time = '$t1';
	BEGIN;
	SET transaction_read_only = off;
	SELECT nextval('ro_seq');
	COMMIT;
});
isnt($ret, 0, 'nextval in a TT session is rejected');
like($err, qr/cannot assign a transaction ID during time travel/,
	'nextval is stopped by the xid barrier');
unlike($err, qr/server closed the connection|PANIC/,
	'nextval dies cleanly, not by crash');

# The server must have survived all of it
($ret, $out, $err) = $node->psql('postgres', 'SELECT count(*) FROM ro_test');
is($ret, 0, 'server alive after all bypass attempts') or diag($err);
is($out, '100', 'table content unchanged');

# And none of the attempts may have emitted WAL for our objects.  The
# segment switch flushes the range and adds a SWITCH record, so the
# decoded output is never empty and an empty result cannot pass.
$node->safe_psql('postgres', 'SELECT pg_switch_wal()');
my ($wd_stdout, $wd_stderr) = run_command(
	[ 'pg_waldump', '-p', $node->data_dir . '/pg_wal',
	  '-s', $lsn_before ]);
like($wd_stdout, qr/rmgr:/,
	'pg_waldump decoded the WAL range') or diag($wd_stderr);
unlike($wd_stdout, qr/Heap|PRUNE|Sequence/i,
	'no heap/sequence WAL emitted by TT write attempts');

$node->stop;

done_testing();
