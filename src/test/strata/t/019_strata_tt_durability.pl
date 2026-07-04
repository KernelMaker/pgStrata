# Copyright (c) 2026, pgStrata Contributors
#
# Time Travel durability: verifies TT correctness after clean restart
# and crash, when shared buffers are empty and every read must
# reconstruct from layer files + manifest.  Builds a workload across
# 10 checkpoints, interleaving restart/crash events between phases.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

# Audit infrastructure (same as test 018)
my @audit;

sub record_checkpoint
{
	my ($node, $desc, @checks) = @_;
	sleep 1;
	my $ts = $node->safe_psql('postgres',
		"UPDATE _tt_marker SET ts = now() WHERE id = 1; SELECT now()::text");
	sleep 1;
	push @audit, { ts => $ts, desc => $desc, checks => \@checks };
}

sub verify_all_checkpoints
{
	my ($node, $label) = @_;
	my $n_checks = 0;
	for my $cp (@audit)
	{
		# Verify TT mode is actually active (writes blocked = proof of activation)
		is($node->safe_psql('postgres',
			"SET strata.travel_time = '$cp->{ts}'; SELECT current_setting('default_transaction_read_only')"),
			'on', "$label TT\@$cp->{desc}: TT mode active (read-only enforced)");
		$n_checks++;

		for my $check (@{$cp->{checks}})
		{
			my ($query, $expected) = @$check;
			my $got = $node->safe_psql('postgres',
				"SET strata.travel_time = '$cp->{ts}'; $query");
			my $short_q = $query;
			$short_q =~ s/\s+/ /g;
			$short_q = substr($short_q, 0, 60) . '...' if length($short_q) > 60;
			is($got, $expected, "$label TT\@$cp->{desc}: $short_q");
			$n_checks++;
		}
	}
	return $n_checks;
}

# Node setup
my $node = PostgreSQL::Test::Cluster->new('tt_durability');
$node->init;
$node->append_conf('postgresql.conf', qq{
strata_enabled = on
strata_verify_reads = error
shared_preload_libraries = 'test_strata_smgr'
strata_pool_size_mb = 1
strata_num_pools = 8
strata_l0_compaction_trigger = 2
io_method = sync
});
$node->start;
$node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');
$node->safe_psql('postgres',
	'CREATE TABLE _tt_marker (id int PRIMARY KEY, ts timestamptz)');
$node->safe_psql('postgres', 'INSERT INTO _tt_marker VALUES (1, now())');

# Phase A: Build workload, record 5 checkpoints

# A1: Schema + initial data
$node->safe_psql('postgres', q{
	CREATE TABLE accounts (id int PRIMARY KEY, owner text, balance int, status text);
	INSERT INTO accounts SELECT i, 'acct_' || i, i * 100, 'active'
	FROM generate_series(1, 500) AS i;
	CREATE TABLE txn_log (id serial PRIMARY KEY, account_id int, amount int, note text);
	INSERT INTO txn_log (account_id, amount, note)
	SELECT (i % 500) + 1, i * 10, 'init_' || i FROM generate_series(1, 2000) AS i;
});

record_checkpoint($node, "A1_initial",
	["SELECT count(*) FROM accounts", "500"],
	["SELECT count(*) FROM txn_log", "2000"],
	["SELECT owner FROM accounts WHERE id = 1", "acct_1"],
	["SELECT balance FROM accounts WHERE id = 1", "100"],
	["SELECT status FROM accounts WHERE id = 500", "active"],
	["SELECT sum(balance) FROM accounts", "12525000"],
	# Column structure
	["SELECT string_agg(attname, ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'accounts'::regclass AND attnum > 0 AND NOT attisdropped",
		"id,owner,balance,status"],
);

# A2: Updates
$node->safe_psql('postgres',
	"UPDATE accounts SET status = 'premium' WHERE id <= 100");
$node->safe_psql('postgres',
	"UPDATE accounts SET balance = balance + 5000 WHERE id <= 50");

record_checkpoint($node, "A2_updates",
	["SELECT count(*) FROM accounts WHERE status = 'premium'", "100"],
	["SELECT balance FROM accounts WHERE id = 1", "5100"],
	["SELECT balance FROM accounts WHERE id = 51", "5100"],
	["SELECT sum(balance) FROM accounts WHERE status = 'premium'",
		# original sum(1..100)*100 + 50*5000 = 505000 + 250000 = 755000
		"755000"],
);

# A3: DDL -- add column, create index
$node->safe_psql('postgres', "ALTER TABLE accounts ADD COLUMN tier text DEFAULT 'basic'");
$node->safe_psql('postgres',
	"UPDATE accounts SET tier = 'gold' WHERE status = 'premium'");
$node->safe_psql('postgres', "CREATE INDEX idx_txn_account ON txn_log (account_id)");

record_checkpoint($node, "A3_ddl",
	["SELECT string_agg(attname, ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'accounts'::regclass AND attnum > 0 AND NOT attisdropped",
		"id,owner,balance,status,tier"],
	["SELECT tier FROM accounts WHERE id = 1", "gold"],
	["SELECT tier FROM accounts WHERE id = 101", "basic"],
	["SELECT count(*) FROM pg_class WHERE relname = 'idx_txn_account' AND relkind = 'i'", "1"],
	# Default exists
	["SELECT count(*) FROM pg_attrdef d JOIN pg_attribute a ON d.adrelid = a.attrelid AND d.adnum = a.attnum WHERE d.adrelid = 'accounts'::regclass AND NOT a.attisdropped",
		"1"],
);

# A4: Create + populate a table we'll later drop
$node->safe_psql('postgres', q{
	CREATE TABLE daily_summary (day date PRIMARY KEY, total_txns int, total_amount bigint);
	INSERT INTO daily_summary VALUES
		('2026-01-01', 500, 2500000),
		('2026-01-02', 600, 3000000),
		('2026-01-03', 700, 3500000);
});

record_checkpoint($node, "A4_summary_exists",
	["SELECT count(*) FROM pg_class WHERE relname = 'daily_summary' AND relkind = 'r'", "1"],
	["SELECT count(*) FROM daily_summary", "3"],
	["SELECT total_amount FROM daily_summary WHERE day = '2026-01-01'", "2500000"],
);

# A5: Drop the table + truncate txn_log
$node->safe_psql('postgres', "DROP TABLE daily_summary");
$node->safe_psql('postgres', "TRUNCATE txn_log RESTART IDENTITY");
$node->safe_psql('postgres', q{
	INSERT INTO txn_log (account_id, amount, note)
	SELECT (i % 100) + 1, 999, 'post_truncate' FROM generate_series(1, 500) AS i;
});

record_checkpoint($node, "A5_after_drop_truncate",
	["SELECT count(*) FROM pg_class WHERE relname = 'daily_summary' AND relkind = 'r'", "0"],
	["SELECT count(*) FROM txn_log", "500"],
	["SELECT note FROM txn_log WHERE id = 1", "post_truncate"],
	# Anti-current canaries (will differ after Phase C/E mutations)
	["SELECT owner FROM accounts WHERE id = 1", "acct_1"],
	["SELECT balance FROM accounts WHERE id = 1", "5100"],
);

# Phase B: Clean restart → TT to all 5 checkpoints

note("Phase B: clean restart, verifying " . scalar(@audit) . " checkpoints");

$node->stop;
$node->start;
$node->safe_psql('postgres', 'CREATE EXTENSION IF NOT EXISTS test_strata_smgr');

# Wait for ingest worker to catch up after restart
sleep 2;

my $b_checks = verify_all_checkpoints($node, "[B-restart]");
note("Phase B: $b_checks checks passed");

# Phase C: More operations, 3 more checkpoints

# C6: Delete + insert new accounts
$node->safe_psql('postgres', "DELETE FROM accounts WHERE id > 400");
$node->safe_psql('postgres', q{
	INSERT INTO accounts SELECT i, 'new_' || i, 50000, 'vip', 'platinum'
	FROM generate_series(401, 420) AS i;
});

record_checkpoint($node, "C6_post_restart_ops",
	["SELECT count(*) FROM accounts", "420"],
	["SELECT owner FROM accounts WHERE id = 401", "new_401"],
	["SELECT tier FROM accounts WHERE id = 401", "platinum"],
	["SELECT count(*) FROM accounts WHERE status = 'vip'", "20"],
	# daily_summary still gone (anti-current for drop survival)
	["SELECT count(*) FROM pg_class WHERE relname = 'daily_summary' AND relkind = 'r'", "0"],
);

# C7: Schema changes
$node->safe_psql('postgres', "ALTER TABLE accounts DROP COLUMN tier");
$node->safe_psql('postgres', "DROP INDEX idx_txn_account");
$node->safe_psql('postgres', q{
	CREATE VIEW v_premium AS
	SELECT id, owner, balance FROM accounts WHERE status = 'premium';
});

record_checkpoint($node, "C7_schema_changes",
	["SELECT string_agg(attname, ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'accounts'::regclass AND attnum > 0 AND NOT attisdropped",
		"id,owner,balance,status"],
	["SELECT count(*) FROM pg_class WHERE relname = 'idx_txn_account' AND relkind = 'i'", "0"],
	["SELECT count(*) FROM pg_class WHERE relname = 'v_premium' AND relkind = 'v'", "1"],
	["SELECT count(*) FROM v_premium", "100"],
);

# C8: Heavy transaction load
for my $batch (1 .. 20)
{
	$node->safe_psql('postgres', qq{
		INSERT INTO txn_log (account_id, amount, note)
		SELECT (($batch - 1) * 50 + i) % 420 + 1, $batch * 100, repeat('h', 200)
		FROM generate_series(1, 50) AS i;
	});
}

record_checkpoint($node, "C8_heavy_load",
	# 500 (from A5) + 20*50 = 1500 txn_log rows
	["SELECT count(*) FROM txn_log", "1500"],
	["SELECT count(DISTINCT account_id) FROM txn_log", "420"],
);

# Phase D: Crash → TT to all 8 checkpoints

note("Phase D: crash recovery, verifying " . scalar(@audit) . " checkpoints");

$node->stop('immediate');
$node->start;
$node->safe_psql('postgres', 'CREATE EXTENSION IF NOT EXISTS test_strata_smgr');

sleep 2;

my $d_checks = verify_all_checkpoints($node, "[D-crash]");
note("Phase D: $d_checks checks passed");

# Phase E: Post-crash operations, 2 more checkpoints

# E9: Post-crash mutations (make earlier checkpoints' canaries differ from current)
$node->safe_psql('postgres', "UPDATE accounts SET owner = 'CLOSED_' || id WHERE id <= 5");
$node->safe_psql('postgres', "UPDATE accounts SET balance = 0 WHERE status = 'vip'");

record_checkpoint($node, "E9_post_crash_mutations",
	["SELECT owner FROM accounts WHERE id = 1", "CLOSED_1"],
	["SELECT balance FROM accounts WHERE id = 401", "0"],
	["SELECT count(*) FROM accounts WHERE balance = 0 AND status = 'vip'", "20"],
	# View still works
	["SELECT count(*) FROM v_premium", "100"],
);

# E10: Final state -- drop view, add it back with different definition
$node->safe_psql('postgres', "DROP VIEW v_premium");
$node->safe_psql('postgres', q{
	CREATE VIEW v_premium AS
	SELECT id, owner FROM accounts WHERE status = 'premium' AND balance > 5000;
});

record_checkpoint($node, "E10_final",
	["SELECT count(*) FROM pg_class WHERE relname = 'v_premium' AND relkind = 'v'", "1"],
	# New view definition: premium with balance > 5000
	# id 1-50: balance = id*100+5000 (5100..10000), id 51-100: balance = id*100 (5100..10000)
	# All 100 premium users qualify
	["SELECT count(*) FROM v_premium", "100"],
	["SELECT count(*) FROM accounts", "420"],
	["SELECT count(*) FROM txn_log", "1500"],
);

# Post-checkpoint mutation to make E10 values differ from current
sleep 1;
$node->safe_psql('postgres', "DELETE FROM accounts WHERE id <= 5");
$node->safe_psql('postgres', "UPDATE accounts SET owner = 'LATEST' WHERE id = 6");

# Phase F: Final TT verification of all 10 checkpoints

note("Phase F: final verification, " . scalar(@audit) . " checkpoints");

sleep 2;

my $f_checks = verify_all_checkpoints($node, "[F-final]");
note("Phase F: $f_checks checks passed");

# Cross-checkpoint temporal consistency

# Account 1 balance: 100 at A1, 5100 at A2+, 0 at E10 (vip), current: deleted
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[0]->{ts}'; SELECT balance FROM accounts WHERE id = 1"),
	'100', "Cross: balance=100 at A1");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[1]->{ts}'; SELECT balance FROM accounts WHERE id = 1"),
	'5100', "Cross: balance=5100 at A2");

# daily_summary: exists at A4, gone at A5
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[3]->{ts}'; SELECT count(*) FROM daily_summary"),
	'3', "Cross: daily_summary has 3 rows at A4");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[4]->{ts}'; SELECT count(*) FROM pg_class WHERE relname = 'daily_summary' AND relkind = 'r'"),
	'0', "Cross: daily_summary gone at A5");

# tier column: absent at A1, present at A3, absent at C7
my ($ret, $stdout, $stderr) = $node->psql('postgres',
	"SET strata.travel_time = '$audit[0]->{ts}'; SELECT tier FROM accounts WHERE id = 1");
isnt($ret, 0, "Cross: tier column absent at A1");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[2]->{ts}'; SELECT tier FROM accounts WHERE id = 1"),
	'gold', "Cross: tier=gold at A3");
($ret, $stdout, $stderr) = $node->psql('postgres',
	"SET strata.travel_time = '$audit[6]->{ts}'; SELECT tier FROM accounts WHERE id = 1");
isnt($ret, 0, "Cross: tier column absent at C7 (dropped)");

# txn_log count: 2000 at A1, 500 at A5 (truncate), 1500 at C8
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[0]->{ts}'; SELECT count(*) FROM txn_log"),
	'2000', "Cross: 2000 txn_log rows at A1");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[4]->{ts}'; SELECT count(*) FROM txn_log"),
	'500', "Cross: 500 txn_log rows at A5");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[7]->{ts}'; SELECT count(*) FROM txn_log"),
	'1500', "Cross: 1500 txn_log rows at C8");

# v_premium view: absent at A1, present at C7, different at E10 (recreated)
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[0]->{ts}'; SELECT count(*) FROM pg_class WHERE relname = 'v_premium' AND relkind = 'v'"),
	'0', "Cross: v_premium absent at A1");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[6]->{ts}'; SELECT count(*) FROM v_premium"),
	'100', "Cross: v_premium returns 100 at C7");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[9]->{ts}'; SELECT count(*) FROM v_premium"),
	'100', "Cross: v_premium returns 100 at E10 (all premium have balance > 5000)");

# Current state
is($node->safe_psql('postgres', 'SELECT count(*) FROM accounts'), '415',
	"Current: 415 accounts (5 deleted post-checkpoint)");
is($node->safe_psql('postgres', 'SELECT owner FROM accounts WHERE id = 6'),
	'LATEST', "Current: account 6 owner = LATEST");

$node->stop;

done_testing();
