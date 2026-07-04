# Copyright (c) 2026, pgStrata Contributors
#
# Bug fix verification -- B1 (CLOG batch truncation) and B2 (flush dedup).
#
# B1: StrataIngestClogSetStatus caps at 256 xids, silently dropping
#     subtransactions beyond index 255.  Their CLOG bits stay "in_progress".
#
# B2: Flush dedup for same (key, lsn) keeps FIRST value instead of LAST.
#     Latent bug -- no current PG WAL operation triggers it, so no SQL test.
#     Fixed by code inspection.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('bugfixes');
$node->init;
$node->append_conf('postgresql.conf', <<EOF);
strata_enabled = on
strata_verify_reads = error
io_method = sync
EOF
$node->start;

$node->safe_psql('postgres',
	'CREATE EXTENSION test_strata_smgr');

my $result;

# Phase 1: B1 -- CLOG with >256 subtransactions
#
# Each PL/pgSQL EXCEPTION block creates a subtransaction.  A loop of 300
# iterations produces 300 subtransaction xids.  The XACT_COMMIT record
# includes all of them.  Bug B1 truncates at 256, leaving the last 44
# subxact CLOG bits as "in_progress" instead of "committed".

$node->safe_psql('postgres', 'CREATE TABLE subxact_test (id int)');

# Create a function that runs N subtransactions and returns the top xid.
$node->safe_psql('postgres', q{
	CREATE FUNCTION run_subtransactions(n int) RETURNS bigint AS $$
	DECLARE
		top_xid bigint;
	BEGIN
		top_xid := txid_current();
		FOR i IN 1..n LOOP
			BEGIN
				INSERT INTO subxact_test VALUES (i);
			EXCEPTION WHEN OTHERS THEN
				NULL;
			END;
		END LOOP;
		RETURN top_xid;
	END;
	$$ LANGUAGE plpgsql;
});

# Run 300 subtransactions
my $top_xid = $node->safe_psql('postgres',
	"SELECT run_subtransactions(300)");
note "Phase 1: top xid = $top_xid";

# Flush CLOG to disk and catch up WAL
$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");

$result = $node->safe_psql('postgres',
	"SELECT strata_clog_xid_status('$top_xid'::xid)");
is($result, 'committed', 'Phase 1: top xid committed');

my $low_subxact = $top_xid + 10;
$result = $node->safe_psql('postgres',
	"SELECT strata_clog_xid_status('$low_subxact'::xid)");
is($result, 'committed', "Phase 1: subxact $low_subxact (index 10) committed");

#    Bug B1 would leave this as "in_progress".
my $high_subxact = $top_xid + 260;
$result = $node->safe_psql('postgres',
	"SELECT strata_clog_xid_status('$high_subxact'::xid)");
is($result, 'committed',
	"Phase 1: subxact $high_subxact (index 260, beyond 256 limit) committed");

my $last_subxact = $top_xid + 300;
$result = $node->safe_psql('postgres',
	"SELECT strata_clog_xid_status('$last_subxact'::xid)");
is($result, 'committed',
	"Phase 1: last subxact $last_subxact (index 300) committed");

$result = $node->safe_psql('postgres',
	"SELECT mismatched_bytes FROM strata_verify_clog_page(0)");
is($result, '0', 'Phase 1: CLOG page 0 matches PG byte-for-byte');


# Phase 2: B2 -- Flush dedup keeps last value for same (key, lsn)
#
# The flush visitor deduplicates entries with the same (key, lsn).
# Bug B2: it keeps the FIRST (oldest) value instead of the LAST.
# For relsize, the last write is the correct one (largest nblocks).
#
# Test: inject two relsize entries at the same (key, lsn) with different
# values, flush, then verify reconstruction returns the last (correct) value.

# Use a fake relation OID that won't collide with real relations.
my $fake_spc = 1663;  # pg_default
my $fake_db = 5;       # template1
my $fake_rel = 99999;
my $fake_fork = 0;     # main

# Get current WAL insert LSN -- both injects will use this same LSN.
my $inject_lsn = $node->safe_psql('postgres',
	"SELECT pg_current_wal_insert_lsn()::text");
note "Phase 2: inject LSN = $inject_lsn";

$node->safe_psql('postgres',
	"SELECT strata_inject_relsize($fake_spc, $fake_db, $fake_rel, $fake_fork, 1, '$inject_lsn')");

$node->safe_psql('postgres',
	"SELECT strata_inject_relsize($fake_spc, $fake_db, $fake_rel, $fake_fork, 6, '$inject_lsn')");

$result = $node->safe_psql('postgres',
	"SELECT strata_open_layer_relsize($fake_spc, $fake_db, $fake_rel, $fake_fork)");
note "Phase 2: open layer relsize before flush = $result";

$node->safe_psql('postgres', "SELECT strata_manual_flush()");

# After flush the open layer is empty; reconstruction reads from delta layer.
#     Bug B2 would return 1 (kept first instead of last).
$result = $node->safe_psql('postgres',
	"SELECT strata_reconstruct_nblocks($fake_spc, $fake_db, $fake_rel, $fake_fork)");
is($result, '6',
	'Phase 2: flush dedup keeps last relsize (6), not first (1)');


# Phase 3: B1 + B2 after flush + crash recovery

# Run more subtransactions after flush to exercise re-ingestion path
my $top_xid2 = $node->safe_psql('postgres',
	"SELECT run_subtransactions(300)");
note "Phase 3: second top xid = $top_xid2";

# Catch up WAL so ingested_lsn advances past the new records
$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");

# Flush, then crash to force WAL re-ingestion
$node->safe_psql('postgres', "SELECT strata_manual_flush()");
$node->stop('immediate');
$node->start;

# Re-create extension
$node->safe_psql('postgres',
	'CREATE EXTENSION IF NOT EXISTS test_strata_smgr');

# Catch up WAL after recovery
$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");

$result = $node->safe_psql('postgres',
	"SELECT strata_clog_xid_status('$high_subxact'::xid)");
is($result, 'committed',
	'Phase 3: high subxact still committed after crash recovery');

my $high_subxact2 = $top_xid2 + 260;
$result = $node->safe_psql('postgres',
	"SELECT strata_clog_xid_status('$high_subxact2'::xid)");
is($result, 'committed',
	'Phase 3: second batch high subxact committed after re-ingestion');

$result = $node->safe_psql('postgres',
	"SELECT mismatched_bytes FROM strata_verify_clog_page(0)");
is($result, '0',
	'Phase 3: CLOG page 0 matches after crash recovery');


# Cleanup

$node->stop;
done_testing();
