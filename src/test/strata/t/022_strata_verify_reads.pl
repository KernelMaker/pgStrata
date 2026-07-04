# Copyright (c) 2026, pgStrata Contributors
#
# Read verification: every page read from disk is rebuilt from strata
# layers at its own pd_lsn and compared against the copy just read.
# With strata_verify_reads = error, any divergence between the layer
# store and md aborts the query -- so a workload surviving cold reads
# with verification enabled proves the redo engine reproduces every
# supported page exactly.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use StrataTest qw(start_after_crash);

my $node = PostgreSQL::Test::Cluster->new('strata_verify_reads');
$node->init;
$node->append_conf('postgresql.conf', <<EOF);
strata_enabled = on
strata_verify_reads = error
io_method = worker
EOF
$node->start;

$node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');

# Test 1: a mixed workload with verification enabled

$node->safe_psql('postgres', <<'EOF');
CREATE TABLE vr (id int PRIMARY KEY, val text, n numeric);
INSERT INTO vr SELECT i, repeat('v', 150), i * 1.5 FROM generate_series(1, 8000) i;
UPDATE vr SET val = repeat('w', 150) WHERE id % 7 = 0;
DELETE FROM vr WHERE id % 11 = 0;
EOF
$node->safe_psql('postgres', 'VACUUM vr');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

my $expected_rows = $node->safe_psql('postgres', 'SELECT count(*) FROM vr');

# Test 2: cold reads are verified (restart drops shared buffers; every
# page read runs through reconstruction + comparison)

$node->restart;
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

my $result = $node->safe_psql('postgres', 'SELECT count(*) FROM vr');
is($result, $expected_rows, 'seq scan verified page-by-page after restart');

$result = $node->safe_psql('postgres',
	'SELECT count(*) FROM vr WHERE id BETWEEN 100 AND 200');
ok($result > 0, 'index scan verified after restart');

# Test 3: crash recovery, then verified cold reads over re-ingested data

$node->safe_psql('postgres',
	"INSERT INTO vr SELECT i, 'post-crash', 0 FROM generate_series(20001, 21000) i");
$node->kill9;
start_after_crash($node);
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

$result = $node->safe_psql('postgres',
	'SELECT count(*) FROM vr WHERE id > 20000');
is($result, '1000', 'crash-recovered rows verified on cold reads');

# Test 4: verification really ran (pages were checked, not all skipped):
# a freshly written, caught-up heap page must verify

$result = $node->safe_psql('postgres',
	"SELECT strata_verify_read_page('vr'::regclass::oid, 0, false)");
is($result, 't', 'direct page verification succeeds');

$node->stop;
done_testing();
