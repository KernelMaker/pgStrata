# Copyright (c) 2026, pgStrata Contributors
#
# WAL pin and flush triggers.
#
# persisted_lsn pins WAL in KeepLogSeg so crash recovery can re-ingest
# records into the in-memory layer.  Before the first flush the pin must
# cover everything back to segment 1 (catch-up starts there), and under
# light load the freeze triggers (WAL distance, timeout) must advance
# persisted_lsn so the pin stays bounded without a pool ever filling.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(usleep);
use StrataTest qw(start_after_crash);

# ----------------------------------------------------------------
# Part 1: first-startup retention.  persisted_lsn is Invalid until the
# first flush, but restart catch-up reads from segment 1, so checkpoints
# must not recycle early segments in that window.
# ----------------------------------------------------------------

my $node_a = PostgreSQL::Test::Cluster->new('wal_pin_bootstrap');
$node_a->init;
$node_a->append_conf('postgresql.conf', <<EOF);
strata_enabled = on
strata_verify_reads = error
io_method = sync
EOF
$node_a->start;

$node_a->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');
$node_a->safe_psql('postgres', q{
	CREATE TABLE pin_test (id int PRIMARY KEY, val text)
	    WITH (autovacuum_enabled = off);
	INSERT INTO pin_test SELECT i, 'row ' || i FROM generate_series(1, 1000) i;
});
$node_a->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

# No flush has happened: persisted_lsn must still be invalid (0/0)
my $persisted = $node_a->safe_psql('postgres',
	'SELECT persisted_lsn FROM pg_strata_status()');
is($persisted, '0/0', 'no flush yet: persisted_lsn is invalid');

# Push the WAL horizon forward so checkpoints want to recycle old segments
for my $i (1 .. 6)
{
	$node_a->safe_psql('postgres', 'SELECT pg_switch_wal()');
	$node_a->safe_psql('postgres', 'CHECKPOINT');
}

# Segment 1 is where catch-up starts; it must survive the checkpoints
my $seg1 = $node_a->data_dir . '/pg_wal/000000010000000000000001';
ok(-e $seg1, 'first WAL segment retained while persisted_lsn is invalid');

# Crash and restart: the in-memory layer is lost and must be rebuilt
# from segment 1.
$node_a->kill9;
start_after_crash($node_a);

my ($ret, $out, $err);

# Reads are verified against reconstruction; they must work
($ret, $out, $err) = $node_a->psql('postgres',
	'SELECT count(*) FROM pin_test');
is($ret, 0, 'verified read succeeds after crash restart') or diag($err);
is($out, '1000', 'data intact after crash restart');

# Ingest must be able to catch up (fails if early WAL was recycled)
($ret, $out, $err) = $node_a->psql('postgres',
	'SELECT strata_wal_catch_up()');
is($ret, 0, 'WAL catch-up succeeds after crash restart') or diag($err);

# And a flush must now establish a valid persisted_lsn
($ret, $out, $err) = $node_a->psql('postgres',
	'SELECT strata_manual_flush()');
is($ret, 0, 'manual flush succeeds after crash restart') or diag($err);

$persisted = $node_a->safe_psql('postgres',
	'SELECT persisted_lsn FROM pg_strata_status()');
isnt($persisted, '0/0', 'persisted_lsn valid after first flush');

$node_a->stop;

# ----------------------------------------------------------------
# Part 2: freeze triggers.  Under light load (pool never fills),
# persisted_lsn must advance via the timeout and WAL-distance triggers.
# ----------------------------------------------------------------

my $node_b = PostgreSQL::Test::Cluster->new('wal_pin_triggers');
$node_b->init;
$node_b->append_conf('postgresql.conf', <<EOF);
strata_enabled = on
strata_verify_reads = error
io_method = sync
strata_freeze_timeout = 2s
strata_freeze_wal_distance_mb = 0
EOF
$node_b->start;

$node_b->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');

# Establish a valid persisted_lsn so part 2 exercises only the triggers
$node_b->safe_psql('postgres', q{
	CREATE TABLE trig_test (id int PRIMARY KEY, val text)
	    WITH (autovacuum_enabled = off);
});
$node_b->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
$node_b->safe_psql('postgres', 'SELECT strata_manual_flush()');

# --- Timeout trigger ---

$node_b->safe_psql('postgres',
	"INSERT INTO trig_test SELECT i, 'light ' || i FROM generate_series(1, 500) i");
my $insert_lsn = $node_b->safe_psql('postgres',
	'SELECT pg_current_wal_insert_lsn()');
$node_b->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

# Far less than a pool's worth was written, so only the timeout trigger
# can advance persisted_lsn past the insert.
ok( $node_b->poll_query_until('postgres',
		"SELECT persisted_lsn >= '$insert_lsn'::pg_lsn FROM pg_strata_status()"),
	'timeout trigger advances persisted_lsn under light load');

# --- WAL-distance trigger ---

$node_b->safe_psql('postgres', q{
	ALTER SYSTEM SET strata_freeze_timeout = 0;
	ALTER SYSTEM SET strata_freeze_wal_distance_mb = 1;
});
$node_b->safe_psql('postgres', 'SELECT pg_reload_conf()');
# Let the reload land in the ingest worker before relying on it
usleep(500_000);

$node_b->safe_psql('postgres',
	"INSERT INTO trig_test SELECT i, repeat(md5(i::text), 4) FROM generate_series(10001, 40000) i");
$insert_lsn = $node_b->safe_psql('postgres',
	'SELECT pg_current_wal_insert_lsn()');
$node_b->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

ok( $node_b->poll_query_until('postgres',
		"SELECT persisted_lsn >= '$insert_lsn'::pg_lsn FROM pg_strata_status()"),
	'WAL-distance trigger advances persisted_lsn without a full pool');

# --- wal_pinned_mb observability ---

my $pinned = $node_b->safe_psql('postgres',
	'SELECT wal_pinned_mb FROM pg_strata_status()');
cmp_ok($pinned, '>=', 0, 'wal_pinned_mb is reported and non-negative');

# With both triggers just fired, the pin must be small (well under a
# single WAL segment).
cmp_ok($pinned, '<', 16, 'wal_pinned_mb bounded after triggered flushes');

# --- warn-and-hold cap ---

$node_b->safe_psql('postgres', q{
	ALTER SYSTEM SET strata_freeze_wal_distance_mb = 0;
	ALTER SYSTEM SET strata_max_pinned_wal_mb = 1;
});
$node_b->safe_psql('postgres', 'SELECT pg_reload_conf()');
usleep(500_000);

my $log_offset = -s $node_b->logfile;

# Grow the pin past 1MB with both triggers disabled: write data (so the
# pool is non-empty) and switch segments.  Each switch past the first
# puts a full 16MB segment between persisted_lsn and the insert position.
$node_b->safe_psql('postgres',
	"INSERT INTO trig_test SELECT i, 'pin ' || i FROM generate_series(50001, 51000) i");
$node_b->safe_psql('postgres', 'SELECT pg_switch_wal()');
$node_b->safe_psql('postgres',
	"INSERT INTO trig_test SELECT i, 'pin ' || i FROM generate_series(52001, 53000) i");
$node_b->safe_psql('postgres', 'SELECT pg_switch_wal()');
$node_b->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

my $found_warning = 0;
for my $attempt (1 .. 100)
{
	my $log = PostgreSQL::Test::Utils::slurp_file($node_b->logfile, $log_offset);
	if ($log =~ /pinned WAL .* exceeds strata_max_pinned_wal_mb/)
	{
		$found_warning = 1;
		last;
	}
	usleep(100_000);
}
ok($found_warning, 'warning emitted when pinned WAL exceeds the cap');

# The pin is never released: WAL segments back to persisted_lsn must
# still exist even though the cap is exceeded.
$persisted = $node_b->safe_psql('postgres',
	'SELECT persisted_lsn FROM pg_strata_status()');
my $seg_name = $node_b->safe_psql('postgres',
	"SELECT pg_walfile_name('$persisted'::pg_lsn)");
$node_b->safe_psql('postgres', 'CHECKPOINT');
ok(-e $node_b->data_dir . "/pg_wal/$seg_name",
	'segment at persisted_lsn survives checkpoints past the cap');

$node_b->stop;

done_testing();
