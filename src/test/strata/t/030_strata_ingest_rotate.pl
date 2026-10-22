# Copyright (c) 2026, pgStrata Contributors
#
# Pool rotation when the open memtable starts ahead of the ingest cursor.
#
# Ingesting a database copy rotates pools mid-record at LSNs chosen just
# past the record's end, so the memtable left open can start beyond the
# last WAL position the worker has completed.  If that memtable then
# fills past the pool target, the worker's rotation must not wait for a
# freeze that cannot happen until more WAL is ingested: waiting there
# never ingests anything, so the worker would spin forever.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('ingest_rotate');
$node->init;
# Read verification stays off: the test deliberately opens a memtable
# whose LSN range starts ahead of the entries it will hold.
$node->append_conf('postgresql.conf', <<EOF2);
strata_enabled = on
strata_pool_size_mb = 1
io_method = sync
autovacuum = off
EOF2
$node->start;
$node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');

$node->safe_psql('postgres', q{
	CREATE TABLE rot (id int, pad text) WITH (autovacuum_enabled = off);
	INSERT INTO rot SELECT i, repeat('a', 100) FROM generate_series(1, 100) i;
});
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

# Open a memtable 2MB ahead of the ingest cursor, as a mid-record
# rotation does on a smaller scale.
my $ahead = $node->safe_psql('postgres',
	q{SELECT (pg_current_wal_insert_lsn() + 2 * 1024 * 1024)::text});
my $flushed = $node->safe_psql('postgres',
	"SELECT strata_flush_at_lsn('$ahead')");
cmp_ok($flushed, '>', 0, 'flushed the open memtable at a future LSN');

# About 1.5MB of WAL, all of it below that LSN: the pool passes its 1MB
# target while every record end stays behind the memtable start.
$node->safe_psql('postgres', q{
	INSERT INTO rot SELECT i, repeat('b', 100) FROM generate_series(1, 12000) i;
});
my $below = $node->safe_psql('postgres',
	"SELECT pg_current_wal_insert_lsn() < '$ahead'::pg_lsn");
is($below, 't', 'WAL insert position is still behind the memtable start');

my ($ret, $out, $err) =
  $node->psql('postgres', 'SELECT strata_wal_catch_up()');
is($ret, 0, 'ingest keeps up while the pool is over target') or diag($err);

# Now push WAL past the memtable start; the deferred rotation must
# happen on its own and persisted_lsn must move beyond it.
$node->safe_psql('postgres', q{
	INSERT INTO rot SELECT i, repeat('c', 100) FROM generate_series(1, 20000) i;
});
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $frozen_ok = $node->poll_query_until('postgres',
	"SELECT strata_persisted_lsn()::pg_lsn > '$ahead'::pg_lsn");
ok($frozen_ok, 'rotation resumed once WAL passed the memtable start');

my $count = $node->safe_psql('postgres', 'SELECT count(*) FROM rot');
is($count, '32100', 'all rows visible after the deferred rotation');

my $worker = $node->safe_psql('postgres',
	'SELECT ingest_worker_pid > 0 FROM pg_strata_status()');
is($worker, 't', 'ingest worker is still running');

$node->stop;

done_testing();
