# Copyright (c) 2026, pgStrata Contributors
#
# Read-path routing: strata must operate with PostgreSQL's async I/O
# methods.  Normal-mode page reads are served by md.c (layers hold
# history), so nothing in the read path requires io_method = sync;
# I/O worker processes reopen relations through smgrfd, which strata
# must support in normal mode.  Time Travel reads keep their private
# synchronous reconstruction path regardless of io_method.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

# Test 1: Boot with strata_enabled = on and io_method = worker

my $node = PostgreSQL::Test::Cluster->new('strata_routing');
$node->init;
$node->append_conf('postgresql.conf', <<EOF);
strata_enabled = on
strata_verify_reads = error
io_method = worker
EOF
$node->start;

my $result = $node->safe_psql('postgres', 'SELECT 1');
is($result, '1', 'server boots with io_method = worker');

# Test 2: DML and reads work under worker-based AIO

$node->safe_psql('postgres',
	'CREATE TABLE routing (id int primary key, val text)');
$node->safe_psql('postgres',
	"INSERT INTO routing SELECT i, repeat('v', 100) FROM generate_series(1, 5000) i");
$result = $node->safe_psql('postgres', 'SELECT count(*) FROM routing');
is($result, '5000', 'insert and read back under worker AIO');

# Remember a timestamp while the table has 5000 rows, for Time Travel.
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()')
  if $node->safe_psql('postgres',
	"SELECT count(*) FROM pg_proc WHERE proname = 'strata_wal_catch_up'") eq '1';
my $ts = $node->safe_psql('postgres', 'SELECT now()');

$node->safe_psql('postgres', 'DELETE FROM routing WHERE id > 1000');

# Test 3: cold reads go through the AIO worker path (restart drops
# shared buffers; every page read reopens the relation in an I/O worker)

$node->restart;

$result = $node->safe_psql('postgres', 'SELECT count(*) FROM routing');
is($result, '1000', 'cold reads via I/O workers return correct data');

$result = $node->safe_psql('postgres',
	'SELECT sum(id) FROM routing WHERE id <= 10');
is($result, '55', 'point reads via I/O workers return correct data');

# Test 4: relation size is correct after restart (md is authoritative
# for current state)

$result = $node->safe_psql('postgres',
	"SELECT pg_relation_size('routing') > 0");
is($result, 't', 'pg_relation_size works after restart');

my $nblocks_pg = $node->safe_psql('postgres',
	"SELECT (pg_relation_size('routing') / 8192)::int");
my $nblocks_scan = $node->safe_psql('postgres',
	'SELECT max((ctid::text::point)[0])::int + 1 FROM routing');
cmp_ok($nblocks_pg, '>=', $nblocks_scan,
	'nblocks covers all live tuples');

# Test 5: Time Travel works in the same cluster despite worker AIO
# (TT reads bypass AIO through their synchronous reconstruction path)

my $tt_count = $node->safe_psql(
	'postgres', qq{
SET strata.travel_time = '$ts';
SELECT count(*) FROM routing;
});
is($tt_count, '5000', 'Time Travel sees pre-delete row count under worker AIO');

$result = $node->safe_psql('postgres', 'SELECT count(*) FROM routing');
is($result, '1000', 'back to present after Time Travel');

$node->stop;
done_testing();
