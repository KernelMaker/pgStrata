# Copyright (c) 2026, pgStrata Contributors
#
# Test: Very long version chain spanning multiple pool flushes.
#
# Uses a small pool size (16MB) so the pool fills up naturally during
# a sustained write workload. The auto-flush mechanism triggers pool
# switches, creating on-disk delta layers. The version chain spans
# both in-memory and multiple on-disk layers.
#
# Verifies:
# - Natural pool flush triggers correctly
# - Data remains readable across flush boundaries
# - On-disk layer count grows as pool rotates
# - Reconstruction works across many layers
# - Restart durability with multi-layer state
# - Crash recovery with long chain

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use StrataTest qw(start_after_crash);

# Setup: small pool to trigger natural flushes

my $node = PostgreSQL::Test::Cluster->new('longchain');
$node->init;
$node->append_conf('postgresql.conf', <<EOF);
strata_enabled = on
strata_verify_reads = error
io_method = sync
strata_pool_size_mb = 1
strata_l0_compaction_trigger = 0
EOF
$node->start;

$node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');

# Verify pool is small (1MB target + 4MB headroom = 5MB physical)
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $pool_cap = $node->safe_psql('postgres', 'SELECT strata_pool_capacity()');
my $pool_mb = int($pool_cap / 1024 / 1024);
is($pool_mb, 5, "pool size is 5MB (1MB target + 4MB headroom, got ${pool_mb}MB)");

# Build a super long version chain

# Create a table with a wide row to fill pages faster
$node->safe_psql('postgres', <<SQL);
CREATE TABLE long_chain (id int PRIMARY KEY, val int, payload text);
INSERT INTO long_chain VALUES (1, 0, repeat('x', 500));
SQL

my $chain_info = $node->safe_psql('postgres', <<SQL);
SELECT CASE WHEN c.reltablespace = 0
            THEN (SELECT oid FROM pg_tablespace WHERE spcname = 'pg_default')
            ELSE c.reltablespace END,
       d.oid,
       c.relfilenode
FROM pg_class c, pg_database d
WHERE c.relname = 'long_chain' AND d.datname = current_database()
SQL
my ($spc, $db, $rel) = split(/\|/, $chain_info);

# Record initial state
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $initial_layers = $node->safe_psql('postgres',
	'SELECT strata_ondisk_layer_count()');
ok($initial_layers >= 0, "start with $initial_layers on-disk layers (from initdb WAL catch-up)");

# Phase 1: Generate many updates to trigger natural pool flushes
# With 16MB pool and ~8KB per FPI entry, pool holds ~2000 entries.
# System catalog WAL also uses pool space, so flush happens sooner.
# Do CHECKPOINTs periodically to generate FPIs (8KB each, fills pool faster).
my $num_updates = 500;
$node->safe_psql('postgres', <<SQL);
DO \$\$
BEGIN
  FOR i IN 1..$num_updates LOOP
    IF i % 20 = 0 THEN
      EXECUTE 'CHECKPOINT';
    END IF;
    EXECUTE format('UPDATE long_chain SET val = %s, payload = repeat(%L, 500) WHERE id = 1', i, chr(65 + (i % 26)));
  END LOOP;
END \$\$;
SQL

# Check that natural flushes occurred
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $layers_after = $node->safe_psql('postgres',
	'SELECT strata_ondisk_layer_count()');
ok($layers_after >= 1,
	"natural flush created on-disk layers (got $layers_after layers after $num_updates updates)");

# Verify data is still correct
my $result = $node->safe_psql('postgres',
	'SELECT val FROM long_chain WHERE id = 1');
is($result, "$num_updates", "data correct after $num_updates updates (val=$result)");

# Check pool usage is reasonable (not exhausted) -- catch-up already done above
my $pool_used = $node->safe_psql('postgres', 'SELECT strata_pool_bytes_used()');
my $pool_pct = sprintf("%.1f", 100.0 * $pool_used / $pool_cap);
note("pool: $pool_pct%, layers: $layers_after");

# Check version count in current in-memory layer (should be less than total)
my $inmem_versions = $node->safe_psql('postgres',
	"SELECT strata_version_count($spc, $db, $rel, 0, 0)");
note("in-memory versions for block 0: $inmem_versions");

# Phase 2: More updates to push through another flush cycle

$node->safe_psql('postgres', <<SQL);
DO \$\$
BEGIN
  FOR i IN ${\ ($num_updates + 1)}..${\ ($num_updates * 2)} LOOP
    IF i % 20 = 0 THEN
      EXECUTE 'CHECKPOINT';
    END IF;
    EXECUTE format('UPDATE long_chain SET val = %s, payload = repeat(%L, 500) WHERE id = 1', i, chr(65 + (i % 26)));
  END LOOP;
END \$\$;
SQL

my $total_updates = $num_updates * 2;
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $layers_after2 = $node->safe_psql('postgres',
	'SELECT strata_ondisk_layer_count()');
ok($layers_after2 > $layers_after,
	"more flushes after $total_updates total updates ($layers_after2 > $layers_after layers)");

$result = $node->safe_psql('postgres',
	'SELECT val FROM long_chain WHERE id = 1');
is($result, "$total_updates", "data correct after $total_updates updates");

note("on-disk layers after $total_updates updates: $layers_after2");

# Phase 3: Verify multi-table correctness under sustained writes

# Create a second table and verify it's not affected by the long chain
$node->safe_psql('postgres', <<SQL);
CREATE TABLE independent (id int, val text);
INSERT INTO independent VALUES (1, 'untouched');
SQL

$result = $node->safe_psql('postgres',
	"SELECT val FROM independent WHERE id = 1");
is($result, 'untouched', 'independent table unaffected by long chain workload');

# Phase 4: Restart durability with many on-disk layers

# Record pre-restart state
my $pre_restart_val = $node->safe_psql('postgres',
	'SELECT val FROM long_chain WHERE id = 1');
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $pre_restart_layers = $node->safe_psql('postgres',
	'SELECT strata_ondisk_layer_count()');

$node->stop;
$node->start;

$result = $node->safe_psql('postgres',
	'SELECT val FROM long_chain WHERE id = 1');
is($result, $pre_restart_val,
	"long chain data survives clean restart (val=$result, $pre_restart_layers layers)");

$result = $node->safe_psql('postgres',
	"SELECT val FROM independent WHERE id = 1");
is($result, 'untouched', 'independent table survives restart');

# On-disk layers should still be registered after restart
$result = $node->safe_psql('postgres',
	'SELECT strata_ondisk_layer_count()');
ok($result >= $pre_restart_layers,
	"on-disk layers preserved across restart ($result >= $pre_restart_layers)");

# Phase 5: Crash recovery with long chain

$node->safe_psql('postgres', <<SQL);
UPDATE long_chain SET val = 99999;
CHECKPOINT;
SQL

$node->kill9;
start_after_crash($node);

$result = $node->safe_psql('postgres',
	'SELECT val FROM long_chain WHERE id = 1');
is($result, '99999', 'long chain survives crash recovery');

$result = $node->safe_psql('postgres',
	"SELECT val FROM independent WHERE id = 1");
is($result, 'untouched', 'independent table survives crash recovery');

# Phase 6: Continue writing after recovery

$node->safe_psql('postgres', <<SQL);
DO \$\$
BEGIN
  FOR i IN 1..100 LOOP
    EXECUTE format('UPDATE long_chain SET val = %s', 100000 + i);
  END LOOP;
END \$\$;
SQL

$result = $node->safe_psql('postgres',
	'SELECT val FROM long_chain WHERE id = 1');
is($result, '100100', 'writes continue correctly after crash recovery');

# Summary

$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
my $final_layers = $node->safe_psql('postgres',
	'SELECT strata_ondisk_layer_count()');
note("final: $final_layers on-disk layers");

$node->stop;
done_testing();
