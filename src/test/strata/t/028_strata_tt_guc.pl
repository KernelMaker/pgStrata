# Copyright (c) 2026, pgStrata Contributors
#
# strata.travel_time GUC contract.
#
# Assign hooks must not fail and must not have side effects beyond
# variable assignment: on transaction abort, AtEOXact_GUC re-runs the
# assign hook to restore the old value, in the middle of abort
# processing.  The rollback of a SET LOCAL must therefore cleanly
# restore the previous time-travel state in both directions
# (inactive -> active -> rolled back, and active -> deactivated ->
# rolled back), even when the transaction aborts for unrelated reasons.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('tt_guc');
$node->init;
$node->append_conf('postgresql.conf', <<EOF);
strata_enabled = on
strata_verify_reads = error
io_method = sync
EOF
$node->start;

$node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');
$node->safe_psql('postgres', q{
	CREATE TABLE guc_test (id int PRIMARY KEY, v int)
	    WITH (autovacuum_enabled = off);
	INSERT INTO guc_test VALUES (1, 100);
});
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
$node->safe_psql('postgres', 'SELECT strata_manual_flush()');
my $t1 = $node->safe_psql('postgres',
	'SELECT clock_timestamp()::timestamptz::text');
sleep 1;
$node->safe_psql('postgres', 'UPDATE guc_test SET v = 200 WHERE id = 1');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

my ($ret, $out, $err);

# Scenario 1: SET LOCAL activation rolled back by an unrelated abort.
# After ROLLBACK the session must be back in normal (non-TT) mode.
($ret, $out, $err) = $node->psql('postgres', qq{
	BEGIN;
	SET LOCAL strata.travel_time = '$t1';
	SELECT 1/0;
	ROLLBACK;
	SELECT v FROM guc_test WHERE id = 1;
}, on_error_stop => 0);
unlike($err, qr/server closed the connection|PANIC|FATAL/,
	'rolled-back activation does not kill the session');
like($out, qr/200/, 'session sees current data after rolled-back activation');

# Scenario 2: session-level TT active; SET LOCAL deactivation rolled
# back by an unrelated abort.  After ROLLBACK the session must still be
# in TT mode at T1.
($ret, $out, $err) = $node->psql('postgres', qq{
	SET strata.travel_time = '$t1';
	BEGIN;
	SET LOCAL strata.travel_time = '';
	SELECT 1/0;
	ROLLBACK;
	SELECT v FROM guc_test WHERE id = 1;
}, on_error_stop => 0);
unlike($err, qr/server closed the connection|PANIC|FATAL/,
	'rolled-back deactivation does not kill the session');
like($out, qr/100/, 'session is back in TT mode after rolled-back deactivation');

# Scenario 3: invalid input must be rejected by validation, not by an
# error thrown mid-assignment.
($ret, $out, $err) = $node->psql('postgres', qq{
	SET strata.travel_time = 'not a timestamp';
	SELECT v FROM guc_test WHERE id = 1;
}, on_error_stop => 0);
like($err, qr/Invalid timestamp: "not a timestamp"/,
	'garbage travel_time is rejected by the check hook');
like($out, qr/200/, 'session unaffected by rejected value');

# Server must have survived everything.
($ret, $out, $err) = $node->psql('postgres', 'SELECT 1');
is($ret, 0, 'server alive after GUC abuse') or diag($err);

$node->stop;

done_testing();
