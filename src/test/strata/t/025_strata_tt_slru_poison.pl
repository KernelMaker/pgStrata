# Copyright (c) 2026, pgStrata Contributors
#
# Time Travel and the shared SLRU cache.
#
# A TT query that resolves a historical multixact must not install the
# historical SLRU page into the shared cache: entries written after the
# target LSN are zero on that page, and a normal backend resolving a
# newer multixact through the poisoned slot reads offset 0 (assertion
# failure / corruption).  The TT read must use private buffers, and the
# historical resolution itself must be correct even when the multixact
# was the last one created before the target LSN.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use StrataTest qw(start_after_crash);

my $node = PostgreSQL::Test::Cluster->new('tt_slru_poison');
$node->init;
$node->append_conf('postgresql.conf', <<EOF);
strata_enabled = on
strata_verify_reads = error
io_method = sync
EOF
$node->start;

$node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');
$node->safe_psql('postgres', q{
	CREATE TABLE mx_test (id int PRIMARY KEY, v int)
	    WITH (autovacuum_enabled = off);
	INSERT INTO mx_test VALUES (1, 100), (2, 200);
});
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
$node->safe_psql('postgres', 'SELECT strata_manual_flush()');

# Multixact M1 on row 1: key-share from one session, non-key update from
# another.  The old tuple version keeps xmax = M1 (locker + updater).
my $bg1 = $node->background_psql('postgres');
$bg1->query_safe('BEGIN');
$bg1->query_safe('SELECT v FROM mx_test WHERE id = 1 FOR KEY SHARE');
$node->safe_psql('postgres', 'UPDATE mx_test SET v = 101 WHERE id = 1');
$bg1->query_safe('COMMIT');
$bg1->quit;

$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $t1 = $node->safe_psql('postgres',
	'SELECT clock_timestamp()::timestamptz::text');
sleep 1;

# Multixact M2 on row 2, created after T1.  Same offsets page as M1
# (2048 entries per page), so the historical page at T1 has a zero
# offset where M2's entry lives.
my $bg2 = $node->background_psql('postgres');
$bg2->query_safe('BEGIN');
$bg2->query_safe('SELECT v FROM mx_test WHERE id = 2 FOR KEY SHARE');
$node->safe_psql('postgres', 'UPDATE mx_test SET v = 201 WHERE id = 2');
$bg2->query_safe('COMMIT');
$bg2->quit;

# Push the multixact head onto the next offsets page (2048 entries per
# page): distinct member sets (one update xid per row) force one new
# multixact per row.  At startup TrimMultiXact caches only the page
# holding the current head, so M1/M2's page 0 stays cold after restart
# and the TT read below must go to physical page level.
$node->safe_psql('postgres', q{
	CREATE TABLE mx_fill (id int PRIMARY KEY, v int)
	    WITH (autovacuum_enabled = off);
	INSERT INTO mx_fill SELECT i, 0 FROM generate_series(1, 2100) i;
});
my $bgf = $node->background_psql('postgres');
$bgf->query_safe('BEGIN');
$bgf->query_safe(
	'SELECT sum(v) FROM (SELECT v FROM mx_fill FOR KEY SHARE) s');
my $updates = join("\n",
	map { "UPDATE mx_fill SET v = v + 1 WHERE id = $_;" } 1 .. 2100);
$node->safe_psql('postgres', $updates);
$bgf->query_safe('COMMIT');
$bgf->quit;

$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
$node->safe_psql('postgres', 'SELECT strata_manual_flush()');

# Restart: cold shared SLRU cache and cold per-backend multixact caches,
# so the TT read below goes to physical page level.
$node->restart;

# TT query first.  Resolving M1's members needs the offsets page; M1 is
# also the last multixact created before T1, so its historical
# next-offset is zero (no next multixact existed yet).
my ($ret, $out, $err);
($ret, $out, $err) = $node->psql('postgres', qq{
	SET strata.travel_time = '$t1';
	SELECT v FROM mx_test WHERE id = 1;
});
is($ret, 0, 'TT query resolving a multixact succeeds') or diag($err);
is($out, '101', 'TT sees post-update value of row 1 at T1');

($ret, $out, $err) = $node->psql('postgres', qq{
	SET strata.travel_time = '$t1';
	SELECT v FROM mx_test WHERE id = 2;
});
is($ret, 0, 'second TT query succeeds') or diag($err);
is($out, '200', 'TT sees pre-update value of row 2 at T1');

# Now a normal backend resolves M2.  If the TT read poisoned the shared
# offsets/members slots with historical content, this reads offset 0 for
# M2 and dies (Assert) or errors.
($ret, $out, $err) = $node->psql('postgres',
	'SELECT v FROM mx_test WHERE id = 2');
is($ret, 0, 'normal multixact resolution succeeds after TT query')
	or diag($err);
is($out, '201', 'normal read of row 2 returns current value');

# The server must have survived the normal read.
($ret, $out, $err) = $node->psql('postgres', 'SELECT 1');
is($ret, 0, 'server alive after normal read') or diag($err);

$node->stop;

done_testing();
