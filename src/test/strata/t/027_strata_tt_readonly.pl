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
max_prepared_transactions = 5
EOF
$node->start;

$node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');
$node->safe_psql('postgres', q{
	CREATE TABLE ro_test (id int PRIMARY KEY, v int)
	    WITH (autovacuum_enabled = off);
	INSERT INTO ro_test SELECT i, 0 FROM generate_series(1, 100) i;
	CREATE SEQUENCE ro_seq;
	-- BRIN with unsummarized ranges: the index is built over one page,
	-- then more pages arrive that brin_summarize_new_values would
	-- summarize into the existing regular page's free space.
	CREATE INDEX ro_brin ON ro_test USING brin (id) WITH (pages_per_range = 1);
	INSERT INTO ro_test SELECT i, 0 FROM generate_series(101, 3000) i;
	-- GIN with a non-empty pending list for gin_clean_pending_list.
	CREATE TABLE ro_gin_t (id int, tags int[]) WITH (autovacuum_enabled = off);
	CREATE INDEX ro_gin ON ro_gin_t USING gin (tags) WITH (fastupdate = on);
	INSERT INTO ro_gin_t SELECT i, ARRAY[i, i + 1] FROM generate_series(1, 200) i;
});
# A prepared transaction from outside time travel, for COMMIT PREPARED.
$node->safe_psql('postgres', q{
	BEGIN;
	INSERT INTO ro_test VALUES (5000, 5);
	PREPARE TRANSACTION 'tt_outside';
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

# Bypass 5: BRIN summarization writes index pages without an xid and
# has no read-only check of its own.  The redo engine does not replay
# BRIN yet, so today the historical page cannot even be reconstructed;
# once it can, the exclusive-lock barrier must take over.
($ret, $out, $err) = $node->psql('postgres', qq{
	SET strata.travel_time = '$t1';
	SELECT brin_summarize_new_values('ro_brin');
});
isnt($ret, 0, 'brin_summarize_new_values in a TT session is rejected');
like($err, qr/cannot reconstruct page|cannot modify a historical page during time travel/,
	'BRIN summarization is stopped before modifying a page');
unlike($err, qr/server closed the connection|PANIC/,
	'BRIN summarization dies cleanly, not by crash');

# Bypass 6: GIN pending-list cleanup, same situation.
($ret, $out, $err) = $node->psql('postgres', qq{
	SET strata.travel_time = '$t1';
	SELECT gin_clean_pending_list('ro_gin');
});
isnt($ret, 0, 'gin_clean_pending_list in a TT session is rejected');
like($err, qr/cannot reconstruct page|cannot modify a historical page during time travel/,
	'GIN cleanup is stopped before modifying a page');
unlike($err, qr/server closed the connection|PANIC/,
	'GIN cleanup dies cleanly, not by crash');

# Bypass 7: SELECT FOR UPDATE with the read-only flag off locks the heap
# page exclusively before it asks for an xid, so the page-level barrier
# must fire first, outside any critical section.
($ret, $out, $err) = $node->psql('postgres', qq{
	SET strata.travel_time = '$t1';
	BEGIN;
	SET transaction_read_only = off;
	SELECT * FROM ro_test WHERE id = 1 FOR UPDATE;
	COMMIT;
});
isnt($ret, 0, 'SELECT FOR UPDATE in a TT session is rejected');
like($err, qr/cannot modify a historical page during time travel/,
	'row locking is stopped by the exclusive-lock barrier');
unlike($err, qr/server closed the connection|PANIC/,
	'row locking dies cleanly, not by crash');

# Bypass 8: two-phase commit.  PREPARE needs an xid; COMMIT PREPARED and
# ROLLBACK PREPARED do not, yet both write clog and WAL.
($ret, $out, $err) = $node->psql('postgres', qq{
	SET strata.travel_time = '$t1';
	BEGIN;
	SELECT count(*) FROM ro_test;
	PREPARE TRANSACTION 'tt_inside';
});
isnt($ret, 0, 'PREPARE TRANSACTION in a TT session is rejected');
like($err, qr/cannot assign a transaction ID during time travel/,
	'PREPARE is stopped by the xid barrier');

($ret, $out, $err) = $node->psql('postgres', qq{
	SET strata.travel_time = '$t1';
	COMMIT PREPARED 'tt_outside';
});
isnt($ret, 0, 'COMMIT PREPARED in a TT session is rejected');
like($err, qr/cannot execute COMMIT PREPARED during time travel/,
	'COMMIT PREPARED is rejected by the time travel check');
unlike($err, qr/server closed the connection|PANIC/,
	'COMMIT PREPARED dies cleanly, not by crash');

($ret, $out, $err) = $node->psql('postgres', qq{
	SET strata.travel_time = '$t1';
	ROLLBACK PREPARED 'tt_outside';
});
isnt($ret, 0, 'ROLLBACK PREPARED in a TT session is rejected');
like($err, qr/cannot execute ROLLBACK PREPARED during time travel/,
	'ROLLBACK PREPARED is rejected by the time travel check');

is($node->safe_psql('postgres',
	"SELECT count(*) FROM pg_prepared_xacts WHERE gid = 'tt_outside'"),
	'1', 'the prepared transaction is untouched');

# Read-only sequence functions still work in TT: they read the page
# through the same tuple reader the writers use.
($ret, $out, $err) = $node->psql('postgres', qq{
	SET strata.travel_time = '$t1';
	SELECT pg_sequence_last_value('ro_seq'::regclass) IS NULL;
});
is($ret, 0, 'pg_sequence_last_value works in a TT session') or diag($err);
is($out, 't', 'sequence never advanced as of t1');

# The server must have survived all of it
($ret, $out, $err) = $node->psql('postgres', 'SELECT count(*) FROM ro_test');
is($ret, 0, 'server alive after all bypass attempts') or diag($err);
is($out, '3000', 'table content unchanged');

$node->safe_psql('postgres', "ROLLBACK PREPARED 'tt_outside'");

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
