# Copyright (c) 2026, pgStrata Contributors
#
# End-to-end Time Travel with a realistic mixed DML+DDL workload.
# No manual CHECKPOINT or strata_wal_catch_up() -- the full 3-worker
# pipeline runs naturally.  A 10-phase workload (DROP/TRUNCATE/ALTER/
# CREATE SCHEMA/rollback/heavy load) records checkpoints, then TT
# verifies both data and schema at every phase boundary.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

# Audit log infrastructure
my @audit;

# Record a checkpoint WITHOUT calling CHECKPOINT or strata_wal_catch_up().
# Uses a write transaction to guarantee a ts-lsn entry at this moment.
sub record_checkpoint
{
	my ($node, $desc, @checks) = @_;
	# Let the ingest worker catch up naturally (100ms poll + WAL flush wakeup).
	sleep 1;
	# Write transaction → generates a COMMIT WAL record → ts-lsn entry.
	my $ts = $node->safe_psql('postgres',
		"UPDATE _tt_marker SET ts = now() WHERE id = 1; SELECT now()::text");
	sleep 1;
	push @audit, { ts => $ts, desc => $desc, checks => \@checks };
}

# Node setup
my $node = PostgreSQL::Test::Cluster->new('tt_workload');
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

# Marker table for checkpoint timestamps (write txn → ts-lsn entry)
$node->safe_psql('postgres',
	'CREATE TABLE _tt_marker (id int PRIMARY KEY, ts timestamptz)');
$node->safe_psql('postgres',
	'INSERT INTO _tt_marker VALUES (1, now())');

# Phase 1: Initial schema + bulk data load

$node->safe_psql('postgres', q{
	CREATE TABLE users (
		id int PRIMARY KEY, name text, email text, status text DEFAULT 'active'
	);
	CREATE TABLE products (
		id int PRIMARY KEY, name text, price int, category text
	);
	CREATE TABLE orders (
		id serial PRIMARY KEY, user_id int, product_id int, qty int, total int
	);
});

$node->safe_psql('postgres', q{
	INSERT INTO users SELECT i, 'user' || i, 'u' || i || '@test.com', 'active'
	FROM generate_series(1, 200) AS i;
});
$node->safe_psql('postgres', q{
	INSERT INTO products SELECT i, 'prod' || i, i * 10,
		CASE WHEN i <= 33 THEN 'electronics' WHEN i <= 66 THEN 'clothing' ELSE 'food' END
	FROM generate_series(1, 100) AS i;
});
$node->safe_psql('postgres', q{
	INSERT INTO orders (user_id, product_id, qty, total)
	SELECT (i % 200) + 1, (i % 100) + 1, (i % 5) + 1, ((i % 5) + 1) * 100
	FROM generate_series(1, 1000) AS i;
});

record_checkpoint($node, "phase1_initial",
	# Table existence
	["SELECT count(*) FROM pg_class WHERE relname = 'users' AND relkind = 'r'", "1"],
	["SELECT count(*) FROM pg_class WHERE relname = 'products' AND relkind = 'r'", "1"],
	["SELECT count(*) FROM pg_class WHERE relname = 'orders' AND relkind = 'r'", "1"],
	# Tables that DON'T exist yet (anti-current: event_log exists in current)
	["SELECT count(*) FROM pg_class WHERE relname = 'event_log' AND relkind = 'r'", "0"],
	["SELECT count(*) FROM pg_class WHERE relname = 'audit_trail' AND relkind = 'r'", "0"],
	# View doesn't exist yet (anti-current: created in phase3)
	["SELECT count(*) FROM pg_class WHERE relname = 'v_premium_users' AND relkind = 'v'", "0"],
	# Column structure (exact column list -- differs from current: email vs contact_email)
	["SELECT string_agg(attname, ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'users'::regclass AND attnum > 0 AND NOT attisdropped",
		"id,name,email,status"],
	# Constraints: 3 PKs exist
	["SELECT count(*) FROM pg_constraint WHERE conname = 'users_pkey'", "1"],
	["SELECT count(*) FROM pg_constraint WHERE conname = 'products_pkey'", "1"],
	["SELECT count(*) FROM pg_constraint WHERE conname = 'orders_pkey'", "1"],
	# Data
	["SELECT count(*) FROM users", "200"],
	["SELECT count(*) FROM products", "100"],
	["SELECT count(*) FROM orders", "1000"],
	["SELECT name, email, status FROM users WHERE id = 1", "user1|u1\@test.com|active"],
	["SELECT price FROM products WHERE id = 50", "500"],
	# Relation size: orders with 1000 rows should have pages
	["SELECT (pg_relation_size('orders') > 0)::int", "1"],
	# Sequence: after 1000 inserts, last_value >= 1000 (pre-alloc may add up to 32)
	["SELECT (last_value >= 1000 AND last_value <= 1100)::int FROM orders_id_seq", "1"],
	# Column defaults: no defaults on products columns yet
	["SELECT count(*) FROM pg_attrdef d JOIN pg_attribute a ON d.adrelid = a.attrelid AND d.adnum = a.attnum WHERE d.adrelid = 'products'::regclass AND NOT a.attisdropped",
		"0"],
	# Column type: products.category is text (anti-current: changed to varchar in phase3)
	["SELECT t.typname FROM pg_attribute a JOIN pg_type t ON a.atttypid = t.oid WHERE a.attrelid = 'products'::regclass AND a.attname = 'category' AND NOT a.attisdropped",
		"text"],
	# Aggregates
	["SELECT sum(total) FROM orders", "300000"],
	["SELECT count(DISTINCT status) FROM users", "1"],
	["SELECT sum(price) FROM products", "50500"],
	# Multi-row exact result
	["SELECT id || ':' || name FROM users WHERE id <= 3 ORDER BY id",
		"1:user1\n2:user2\n3:user3"],
	# Users 997/998 don't exist yet (anti-current: they exist now)
	["SELECT count(*) FROM users WHERE id = 998", "0"],
	["SELECT count(*) FROM users WHERE id = 997", "0"],
);

# Phase 2: Business operations

$node->safe_psql('postgres', "UPDATE users SET status = 'premium' WHERE id <= 30");
$node->safe_psql('postgres', "UPDATE products SET price = price + 50 WHERE category = 'electronics'");
$node->safe_psql('postgres', "DELETE FROM orders WHERE id <= 100");
$node->safe_psql('postgres', q{
	INSERT INTO orders (user_id, product_id, qty, total)
	SELECT 1, i, 10, 5000 FROM generate_series(1, 20) AS i;
});

record_checkpoint($node, "phase2_biz_updates",
	["SELECT count(*) FROM users WHERE status = 'premium'", "30"],
	["SELECT count(*) FROM users WHERE status = 'active'", "170"],
	["SELECT status FROM users WHERE id = 1", "premium"],
	["SELECT price FROM products WHERE id = 1", "60"],
	["SELECT count(*) FROM orders", "920"],
	# Aggregates: distinct statuses increased, order totals changed
	["SELECT count(DISTINCT status) FROM users", "2"],
	# sum = 300000 - 30000 (deleted 100 orders) + 100000 (20 VIP orders) = 370000
	["SELECT sum(total) FROM orders", "370000"],
	# Electronics +50: sum = 50500 + 33*50 = 52150
	["SELECT sum(price) FROM products", "52150"],
);

# Phase 3: Schema evolution

$node->safe_psql('postgres', "ALTER TABLE users ADD COLUMN phone text");
$node->safe_psql('postgres', "ALTER TABLE products ADD COLUMN rating int DEFAULT 0");
$node->safe_psql('postgres', "CREATE INDEX idx_orders_user ON orders (user_id)");
$node->safe_psql('postgres', "ALTER TABLE users RENAME COLUMN email TO contact_email");
$node->safe_psql('postgres',
	"UPDATE users SET phone = '555-' || lpad(id::text, 4, '0') WHERE id <= 10");
# Column type change (text → varchar, no table rewrite needed)
$node->safe_psql('postgres',
	"ALTER TABLE products ALTER COLUMN category TYPE varchar(100)");
# Add a CHECK constraint
$node->safe_psql('postgres',
	"ALTER TABLE products ADD CONSTRAINT chk_price_positive CHECK (price >= 0)");
# Create a view
$node->safe_psql('postgres', q{
	CREATE VIEW v_premium_users AS
	SELECT id, name, phone FROM users WHERE status = 'premium';
});

record_checkpoint($node, "phase3_schema_evolved",
	# Column structure changed
	["SELECT string_agg(attname, ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'users'::regclass AND attnum > 0 AND NOT attisdropped",
		"id,name,contact_email,status,phone"],
	# Index exists
	["SELECT count(*) FROM pg_class WHERE relname = 'idx_orders_user' AND relkind = 'i'", "1"],
	# New column data -- use COALESCE to distinguish NULL from empty string
	["SELECT phone FROM users WHERE id = 1", "555-0001"],
	["SELECT COALESCE(phone, '<NULL>') FROM users WHERE id = 11", "<NULL>"],
	# Rating column with default
	["SELECT rating FROM products WHERE id = 1", "0"],
	# Products column structure
	["SELECT string_agg(attname, ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'products'::regclass AND attnum > 0 AND NOT attisdropped",
		"id,name,price,category,rating"],
	# CHECK constraint exists (anti-current: dropped in phase9)
	["SELECT count(*) FROM pg_constraint WHERE conname = 'chk_price_positive'", "1"],
	# View exists and returns data (anti-current: dropped in phase9)
	["SELECT count(*) FROM pg_class WHERE relname = 'v_premium_users' AND relkind = 'v'", "1"],
	["SELECT count(*) FROM v_premium_users", "30"],
	# Column default: rating DEFAULT 0 now exists (anti-current: dropped in phase9)
	["SELECT count(*) FROM pg_attrdef d JOIN pg_attribute a ON d.adrelid = a.attrelid AND d.adnum = a.attnum WHERE d.adrelid = 'products'::regclass AND NOT a.attisdropped",
		"1"],
	# Column type: category changed from text to varchar (anti-current: still varchar)
	["SELECT t.typname FROM pg_attribute a JOIN pg_type t ON a.atttypid = t.oid WHERE a.attrelid = 'products'::regclass AND a.attname = 'category' AND NOT a.attisdropped",
		"varchar"],
	# Relation size: orders should be substantial (anti-current: smaller after truncate)
	["SELECT (pg_relation_size('orders') > 40000)::int", "1"],
);

# Phase 4: Create temporary tables

$node->safe_psql('postgres', q{
	CREATE TABLE temp_report (id int PRIMARY KEY, summary text);
	INSERT INTO temp_report SELECT i, 'Report ' || i FROM generate_series(1, 50) AS i;
});
$node->safe_psql('postgres', q{
	CREATE TABLE audit_trail (id serial PRIMARY KEY, action text, detail text);
	INSERT INTO audit_trail (action, detail) SELECT 'login', 'user' || i FROM generate_series(1, 80) AS i;
});

record_checkpoint($node, "phase4_temp_tables_exist",
	# Both temp tables exist
	["SELECT count(*) FROM pg_class WHERE relname = 'temp_report' AND relkind = 'r'", "1"],
	["SELECT count(*) FROM pg_class WHERE relname = 'audit_trail' AND relkind = 'r'", "1"],
	["SELECT count(*) FROM temp_report", "50"],
	["SELECT summary FROM temp_report WHERE id = 1", "Report 1"],
	["SELECT count(*) FROM audit_trail", "80"],
	# Orders still intact from phase 2
	["SELECT count(*) FROM orders", "920"],
);

# Phase 5: Destructive -- DROP TABLE, TRUNCATE

$node->safe_psql('postgres', "DROP TABLE temp_report");
$node->safe_psql('postgres', "DROP TABLE audit_trail");
$node->safe_psql('postgres', "TRUNCATE orders RESTART IDENTITY");
$node->safe_psql('postgres', q{
	INSERT INTO orders (user_id, product_id, qty, total)
	SELECT (i % 50) + 1, (i % 30) + 1, 1, 200
	FROM generate_series(1, 300) AS i;
});

record_checkpoint($node, "phase5_after_drops",
	# Dropped tables are GONE
	["SELECT count(*) FROM pg_class WHERE relname = 'temp_report' AND relkind = 'r'", "0"],
	["SELECT count(*) FROM pg_class WHERE relname = 'audit_trail' AND relkind = 'r'", "0"],
	# Orders has new data
	["SELECT count(*) FROM orders", "300"],
	["SELECT total FROM orders WHERE id = 1", "200"],
	# Users/products unchanged
	["SELECT count(*) FROM users", "200"],
	# Index survived the truncate (it's on orders, TRUNCATE rebuilds it)
	["SELECT count(*) FROM pg_class WHERE relname = 'idx_orders_user' AND relkind = 'i'", "1"],
	# Relation size: orders after TRUNCATE+300 rows is much smaller than pre-truncate
	# (pre-truncate had 920 rows ≈ 80KB+; post-truncate 300 rows ≈ 24KB)
	["SELECT (pg_relation_size('orders') < 40000)::int", "1"],
	# View still exists (created in phase3)
	["SELECT count(*) FROM pg_class WHERE relname = 'v_premium_users' AND relkind = 'v'", "1"],
	# CHECK constraint still exists
	["SELECT count(*) FROM pg_constraint WHERE conname = 'chk_price_positive'", "1"],
	# Sequence: after RESTART IDENTITY + 300 inserts, last_value ≤ 400
	["SELECT (last_value >= 300 AND last_value <= 400)::int FROM orders_id_seq", "1"],
	# Aggregate: 300 orders × 200 = 60000
	["SELECT sum(total) FROM orders", "60000"],
	# Column default still exists (rating not yet dropped)
	["SELECT count(*) FROM pg_attrdef d JOIN pg_attribute a ON d.adrelid = a.attrelid AND d.adnum = a.attnum WHERE d.adrelid = 'products'::regclass AND NOT a.attisdropped",
		"1"],
	# Anti-current: event_log doesn't exist yet (current: exists)
	["SELECT count(*) FROM pg_class WHERE relname = 'event_log' AND relkind = 'r'", "0"],
	# Anti-current: user1 name differs from current
	["SELECT name FROM users WHERE id = 1", "user1"],
);

# Phase 6: Transaction boundaries

$node->safe_psql('postgres', q{
	BEGIN; INSERT INTO users VALUES (999, 'Ghost', 'ghost@test.com', 'ghost'); ROLLBACK;
});
$node->safe_psql('postgres',
	q{INSERT INTO users VALUES (998, 'Real', 'real@test.com', 'active')});
$node->safe_psql('postgres', q{
	BEGIN;
	INSERT INTO users VALUES (997, 'Saved', 'saved@test.com', 'active');
	SAVEPOINT sp1;
	INSERT INTO users VALUES (996, 'Unsaved', 'unsaved@test.com', 'active');
	ROLLBACK TO sp1;
	COMMIT;
});

record_checkpoint($node, "phase6_txn_boundaries",
	# Rolled-back Ghost must NOT exist
	["SELECT count(*) FROM users WHERE id = 999", "0"],
	# Committed Real must exist
	["SELECT name FROM users WHERE id = 998", "Real"],
	# Savepoint: Saved survived, Unsaved did not
	["SELECT name FROM users WHERE id = 997", "Saved"],
	["SELECT count(*) FROM users WHERE id = 996", "0"],
	["SELECT count(*) FROM users", "202"],
	# Anti-current: event_log doesn't exist yet (current: exists with 1200 rows)
	["SELECT count(*) FROM pg_class WHERE relname = 'event_log' AND relkind = 'r'", "0"],
	# Anti-current: reporting schema doesn't exist yet (current: also doesn't, but
	# we already test it EXISTS at phase8 which differs from current)
	# Anti-current canaries for data
	["SELECT count(*) FROM orders", "300"],            # current=300 (coincidence after post-mutation)
	["SELECT name FROM users WHERE id = 1", "user1"],  # current=FINAL_1
	["SELECT price FROM products WHERE id = 1", "60"], # current=9999
);

# Phase 7: Heavy load

$node->safe_psql('postgres',
	'CREATE TABLE event_log (id int PRIMARY KEY, event text, detail text)');

for my $batch (1 .. 40)
{
	my $base = ($batch - 1) * 30;
	$node->safe_psql('postgres', qq{
		INSERT INTO event_log
		SELECT $base + i, 'evt_' || ($base + i), repeat('x', 500)
		FROM generate_series(1, 30) AS i;
	});
}
for my $u (1 .. 10)
{
	$node->safe_psql('postgres',
		"UPDATE event_log SET detail = repeat('u', 500) WHERE id % 10 = $u");
}

record_checkpoint($node, "phase7_heavy_load",
	["SELECT count(*) FROM event_log", "1200"],
	["SELECT event FROM event_log WHERE id = 1", "evt_1"],
	["SELECT left(detail, 3) FROM event_log WHERE id = 1", "uuu"],
	["SELECT left(detail, 3) FROM event_log WHERE id = 10", "xxx"],
	["SELECT count(*) FROM pg_class WHERE relname = 'event_log' AND relkind = 'r'", "1"],
	# Anti-current canaries
	["SELECT name FROM users WHERE id = 1", "user1"],   # current=ADMIN_1
	["SELECT price FROM products WHERE id = 67", "670"], # current=0 (food zeroed in phase10)
	["SELECT count(*) FROM orders", "300"],              # current=301
);

# Phase 8: CREATE SCHEMA + tables

$node->safe_psql('postgres', q{
	CREATE SCHEMA reporting;
	CREATE TABLE reporting.daily_stats (
		day date PRIMARY KEY, total_orders int, revenue int
	);
	INSERT INTO reporting.daily_stats VALUES
		('2026-01-01', 100, 50000),
		('2026-01-02', 150, 75000),
		('2026-01-03', 200, 100000);
	CREATE TABLE reporting.user_metrics (
		user_id int PRIMARY KEY, lifetime_value int
	);
	INSERT INTO reporting.user_metrics
	SELECT i, i * 100 FROM generate_series(1, 50) AS i;
});

record_checkpoint($node, "phase8_schema_created",
	["SELECT count(*) FROM pg_namespace WHERE nspname = 'reporting'", "1"],
	["SELECT count(*) FROM reporting.daily_stats", "3"],
	["SELECT revenue FROM reporting.daily_stats WHERE day = '2026-01-01'", "50000"],
	["SELECT count(*) FROM reporting.user_metrics", "50"],
	# Table exists in information_schema
	["SELECT count(*) FROM pg_class c JOIN pg_namespace n ON c.relnamespace = n.oid WHERE n.nspname = 'reporting' AND c.relkind = 'r'",
		"2"],
);

# Phase 9: DROP SCHEMA CASCADE + DROP COLUMN + DROP INDEX

$node->safe_psql('postgres', "DROP SCHEMA reporting CASCADE");
# Drop view BEFORE dropping column it depends on
$node->safe_psql('postgres', "DROP VIEW v_premium_users");
$node->safe_psql('postgres', "ALTER TABLE users DROP COLUMN phone");
$node->safe_psql('postgres', "ALTER TABLE products DROP CONSTRAINT chk_price_positive");
$node->safe_psql('postgres', "ALTER TABLE products DROP COLUMN rating");
$node->safe_psql('postgres', "DROP INDEX idx_orders_user");

record_checkpoint($node, "phase9_after_schema_drops",
	# Schema is GONE (validated by phase8 where it EXISTS)
	["SELECT count(*) FROM pg_namespace WHERE nspname = 'reporting'", "0"],
	# Tables in schema are gone
	["SELECT count(*) FROM pg_class c JOIN pg_namespace n ON c.relnamespace = n.oid WHERE n.nspname = 'reporting' AND c.relkind = 'r'",
		"0"],
	# Phone column dropped (validated by phase3 where it EXISTS)
	["SELECT string_agg(attname, ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'users'::regclass AND attnum > 0 AND NOT attisdropped",
		"id,name,contact_email,status"],
	# Rating column dropped
	["SELECT string_agg(attname, ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'products'::regclass AND attnum > 0 AND NOT attisdropped",
		"id,name,price,category"],
	# Index dropped (validated by phase3/5 where it EXISTS)
	["SELECT count(*) FROM pg_class WHERE relname = 'idx_orders_user' AND relkind = 'i'", "0"],
	# View dropped (validated by phase3/5 where it EXISTS)
	["SELECT count(*) FROM pg_class WHERE relname = 'v_premium_users' AND relkind = 'v'", "0"],
	# CHECK constraint dropped (validated by phase3/5 where it EXISTS)
	["SELECT count(*) FROM pg_constraint WHERE conname = 'chk_price_positive'", "0"],
	# Column default: rating dropped, so 0 defaults on products
	["SELECT count(*) FROM pg_attrdef d JOIN pg_attribute a ON d.adrelid = a.attrelid AND d.adnum = a.attnum WHERE d.adrelid = 'products'::regclass AND NOT a.attisdropped",
		"0"],
	# Column type: category still varchar (changed in phase3, never reverted)
	["SELECT t.typname FROM pg_attribute a JOIN pg_type t ON a.atttypid = t.oid WHERE a.attrelid = 'products'::regclass AND a.attname = 'category' AND NOT a.attisdropped",
		"varchar"],
	# Anti-current canaries
	["SELECT name FROM users WHERE id = 1", "user1"],     # current=FINAL_1
	["SELECT price FROM products WHERE id = 67", "670"],   # current=0
	["SELECT price FROM products WHERE id = 1", "60"],     # current=9999
);

# Phase 10: Final mutations

$node->safe_psql('postgres', "UPDATE users SET name = 'ADMIN_' || id WHERE id <= 5");
$node->safe_psql('postgres', "UPDATE products SET price = 0 WHERE category = 'food'");
$node->safe_psql('postgres',
	"INSERT INTO orders (user_id, product_id, qty, total) VALUES (1, 1, 100, 99999)");

record_checkpoint($node, "phase10_final",
	["SELECT name FROM users WHERE id = 1", "ADMIN_1"],
	["SELECT name FROM users WHERE id = 6", "user6"],
	["SELECT price FROM products WHERE id = 67", "0"],
	["SELECT price FROM products WHERE id = 1", "60"],
	["SELECT count(*) FROM orders", "301"],
	# Aggregate: 60000 (phase5 orders) + 99999 (new order) = 159999
	["SELECT sum(total) FROM orders", "159999"],
	# Multi-row: first 3 users renamed to ADMIN_ (anti-current: FINAL_ after post-mutation)
	["SELECT id || ':' || name FROM users WHERE id <= 3 ORDER BY id",
		"1:ADMIN_1\n2:ADMIN_2\n3:ADMIN_3"],
);

# Post-checkpoint mutations -- make phase10 values differ from current
# These changes happen AFTER phase10's timestamp, so TT to phase10 must
# still see the pre-mutation values.  If TT is broken (reads current),
# the phase10 checks will fail.

sleep 1;
$node->safe_psql('postgres', "UPDATE users SET name = 'FINAL_' || id WHERE id <= 5");
$node->safe_psql('postgres', "DELETE FROM orders WHERE id = 1");
$node->safe_psql('postgres', "UPDATE products SET price = 9999 WHERE id = 1");

# Time Travel verification -- travel to every checkpoint

diag("Recorded " . scalar(@audit) . " checkpoints, starting TT verification");

# Let the pipeline fully settle before verification
sleep 2;

for my $cp (@audit)
{
	# Verify TT mode is actually active (writes blocked = proof of activation)
	is($node->safe_psql('postgres',
		"SET strata.travel_time = '$cp->{ts}'; SELECT current_setting('default_transaction_read_only')"),
		'on', "TT\@$cp->{desc}: TT mode active (read-only enforced)");

	for my $check (@{$cp->{checks}})
	{
		my ($query, $expected) = @$check;
		my $got = $node->safe_psql('postgres',
			"SET strata.travel_time = '$cp->{ts}'; $query");
		my $short_q = $query;
		$short_q =~ s/\s+/ /g;
		$short_q = substr($short_q, 0, 70) . '...' if length($short_q) > 70;
		is($got, $expected, "TT\@$cp->{desc}: $short_q");
	}
}

# Cross-checkpoint: verify temporal changes

# Status active→premium across phase1→phase2
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[0]->{ts}'; SELECT status FROM users WHERE id = 1"),
	'active', "Cross: user1 active at phase1");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[1]->{ts}'; SELECT status FROM users WHERE id = 1"),
	'premium', "Cross: user1 premium at phase2");

# Dropped tables: visible at phase4, gone at phase5
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[3]->{ts}'; SELECT count(*) FROM temp_report"),
	'50', "Cross: temp_report visible (50 rows) at phase4");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[3]->{ts}'; SELECT count(*) FROM audit_trail"),
	'80', "Cross: audit_trail visible (80 rows) at phase4");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[4]->{ts}'; SELECT count(*) FROM pg_class WHERE relname = 'temp_report' AND relkind = 'r'"),
	'0', "Cross: temp_report gone at phase5");

# Schema: visible at phase8, gone at phase9
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[7]->{ts}'; SELECT count(*) FROM reporting.daily_stats"),
	'3', "Cross: reporting.daily_stats visible (3 rows) at phase8");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[8]->{ts}'; SELECT count(*) FROM pg_namespace WHERE nspname = 'reporting'"),
	'0', "Cross: reporting schema gone at phase9");

# Column structure: phone added at phase3, dropped at phase9
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[2]->{ts}'; SELECT phone FROM users WHERE id = 1"),
	'555-0001', "Cross: phone column exists at phase3");
my ($ret, $stdout, $stderr) = $node->psql('postgres',
	"SET strata.travel_time = '$audit[8]->{ts}'; SELECT phone FROM users WHERE id = 1");
isnt($ret, 0, "Cross: phone column gone at phase9 (query errors)");

# Index: created at phase3, dropped at phase9
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[2]->{ts}'; SELECT count(*) FROM pg_class WHERE relname = 'idx_orders_user' AND relkind = 'i'"),
	'1', "Cross: idx_orders_user exists at phase3");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[8]->{ts}'; SELECT count(*) FROM pg_class WHERE relname = 'idx_orders_user' AND relkind = 'i'"),
	'0', "Cross: idx_orders_user gone at phase9");

# Orders: 1000 at phase1, 920 at phase2, 300 at phase5 (truncate + re-insert)
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[0]->{ts}'; SELECT count(*) FROM orders"),
	'1000', "Cross: 1000 orders at phase1");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[4]->{ts}'; SELECT count(*) FROM orders"),
	'300', "Cross: 300 orders at phase5 (post-truncate)");

# View: created at phase3, dropped at phase9
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[2]->{ts}'; SELECT count(*) FROM v_premium_users"),
	'30', "Cross: v_premium_users returns 30 rows at phase3");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[8]->{ts}'; SELECT count(*) FROM pg_class WHERE relname = 'v_premium_users' AND relkind = 'v'"),
	'0', "Cross: v_premium_users gone at phase9");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[0]->{ts}'; SELECT count(*) FROM pg_class WHERE relname = 'v_premium_users' AND relkind = 'v'"),
	'0', "Cross: v_premium_users not yet created at phase1");

# CHECK constraint: created at phase3, dropped at phase9
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[2]->{ts}'; SELECT count(*) FROM pg_constraint WHERE conname = 'chk_price_positive'"),
	'1', "Cross: chk_price_positive exists at phase3");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[8]->{ts}'; SELECT count(*) FROM pg_constraint WHERE conname = 'chk_price_positive'"),
	'0', "Cross: chk_price_positive gone at phase9");

# Relation size: orders large at phase3 (920 rows), small at phase5 (300 rows after truncate)
my $orders_size_p3 = $node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[2]->{ts}'; SELECT pg_relation_size('orders')::bigint");
my $orders_size_p5 = $node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[4]->{ts}'; SELECT pg_relation_size('orders')::bigint");
ok($orders_size_p3 > $orders_size_p5,
	"Cross: orders larger at phase3 ($orders_size_p3) than phase5 ($orders_size_p5) after truncate");

# Sequence: value at phase1 (≥1000) > value at phase5 (≤400) due to RESTART IDENTITY
my $seq_p1 = $node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[0]->{ts}'; SELECT last_value FROM orders_id_seq");
my $seq_p5 = $node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[4]->{ts}'; SELECT last_value FROM orders_id_seq");
ok($seq_p1 > $seq_p5,
	"Cross: sequence last_value at phase1 ($seq_p1) > phase5 ($seq_p5) after restart identity");

# Column type: text at phase1 → varchar at phase3
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[0]->{ts}'; SELECT t.typname FROM pg_attribute a JOIN pg_type t ON a.atttypid = t.oid WHERE a.attrelid = 'products'::regclass AND a.attname = 'category' AND NOT a.attisdropped"),
	'text', "Cross: category type = text at phase1");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[2]->{ts}'; SELECT t.typname FROM pg_attribute a JOIN pg_type t ON a.atttypid = t.oid WHERE a.attrelid = 'products'::regclass AND a.attname = 'category' AND NOT a.attisdropped"),
	'varchar', "Cross: category type = varchar at phase3");

# Column defaults: 0 at phase1 → 1 at phase3 → 0 at phase9
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[0]->{ts}'; SELECT count(*) FROM pg_attrdef d JOIN pg_attribute a ON d.adrelid = a.attrelid AND d.adnum = a.attnum WHERE d.adrelid = 'products'::regclass AND NOT a.attisdropped"),
	'0', "Cross: 0 product defaults at phase1");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[2]->{ts}'; SELECT count(*) FROM pg_attrdef d JOIN pg_attribute a ON d.adrelid = a.attrelid AND d.adnum = a.attnum WHERE d.adrelid = 'products'::regclass AND NOT a.attisdropped"),
	'1', "Cross: 1 product default at phase3 (rating)");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[8]->{ts}'; SELECT count(*) FROM pg_attrdef d JOIN pg_attribute a ON d.adrelid = a.attrelid AND d.adnum = a.attnum WHERE d.adrelid = 'products'::regclass AND NOT a.attisdropped"),
	'0', "Cross: 0 product defaults at phase9 (rating dropped)");

# Aggregates: sum(total) across phases
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[0]->{ts}'; SELECT sum(total) FROM orders"),
	'300000', "Cross: sum(total) = 300000 at phase1");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[1]->{ts}'; SELECT sum(total) FROM orders"),
	'370000', "Cross: sum(total) = 370000 at phase2");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[4]->{ts}'; SELECT sum(total) FROM orders"),
	'60000', "Cross: sum(total) = 60000 at phase5");

# Multi-row: user names change across phases
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[0]->{ts}'; SELECT id || ':' || name FROM users WHERE id <= 3 ORDER BY id"),
	"1:user1\n2:user2\n3:user3",
	"Cross: user names at phase1");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[9]->{ts}'; SELECT id || ':' || name FROM users WHERE id <= 3 ORDER BY id"),
	"1:ADMIN_1\n2:ADMIN_2\n3:ADMIN_3",
	"Cross: user names at phase10 (renamed)");

# TT activation guards -- verify precondition enforcement

# TT after writes in same transaction → ERROR
($ret, $stdout, $stderr) = $node->psql('postgres', qq{
	BEGIN;
	INSERT INTO _tt_marker VALUES (99, now());
	SET strata.travel_time = '$audit[0]->{ts}';
	COMMIT;
});
isnt($ret, 0, "Guard: SET strata.travel_time after INSERT in same txn fails");
like($stderr, qr/cannot activate time travel in a transaction that has already performed writes/,
	"Guard: error message mentions write transaction");

# SET LOCAL in a fresh BEGIN (no prior writes) → OK
is($node->safe_psql('postgres', qq{
	BEGIN;
	SET LOCAL strata.travel_time = '$audit[0]->{ts}';
	SELECT count(*) FROM users;
	COMMIT;
}), '200', "Guard: SET LOCAL in fresh BEGIN works (200 users at phase1)");

# SET outside transaction → OK (already tested throughout, but verify explicitly)
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$audit[0]->{ts}'; SELECT count(*) FROM users"),
	'200', "Guard: SET outside transaction works");

# SET LOCAL after writes → ERROR
($ret, $stdout, $stderr) = $node->psql('postgres', qq{
	BEGIN;
	UPDATE _tt_marker SET ts = now() WHERE id = 1;
	SET LOCAL strata.travel_time = '$audit[0]->{ts}';
	COMMIT;
});
isnt($ret, 0, "Guard: SET LOCAL after UPDATE in same txn fails");

# Switching TT timestamps (already in TT mode) → OK
is($node->safe_psql('postgres', qq{
	SET strata.travel_time = '$audit[0]->{ts}';
	SET strata.travel_time = '$audit[1]->{ts}';
	SELECT status FROM users WHERE id = 1;
}), 'premium', "Guard: switching TT timestamps works (active→active)");

# Clean up the test row
$node->safe_psql('postgres', 'DELETE FROM _tt_marker WHERE id = 99');

# Current-state verification (no TT)

is($node->safe_psql('postgres', 'SELECT count(*) FROM users'), '202',
	"Current: 202 users");
# Post-checkpoint mutations changed user1 name from ADMIN_1 to FINAL_1
is($node->safe_psql('postgres', 'SELECT name FROM users WHERE id = 1'),
	'FINAL_1', "Current: user1 = FINAL_1 (post-checkpoint mutation)");
# Post-checkpoint deleted order id=1
is($node->safe_psql('postgres', 'SELECT count(*) FROM orders'), '300',
	"Current: 300 orders (post-checkpoint deletion)");
# Post-checkpoint changed product1 price to 9999
is($node->safe_psql('postgres', 'SELECT price FROM products WHERE id = 1'),
	'9999', "Current: product1 price = 9999 (post-checkpoint mutation)");
is($node->safe_psql('postgres', 'SELECT count(*) FROM event_log'), '1200',
	"Current: 1200 event_log rows");
is($node->safe_psql('postgres',
	"SELECT count(*) FROM pg_namespace WHERE nspname = 'reporting'"),
	'0', "Current: reporting schema does not exist");
is($node->safe_psql('postgres',
	"SELECT count(*) FROM pg_class WHERE relname = 'temp_report' AND relkind = 'r'"),
	'0', "Current: temp_report does not exist");
is($node->safe_psql('postgres',
	"SELECT count(*) FROM pg_class WHERE relname = 'v_premium_users' AND relkind = 'v'"),
	'0', "Current: v_premium_users view does not exist");
is($node->safe_psql('postgres',
	"SELECT count(*) FROM pg_constraint WHERE conname = 'chk_price_positive'"),
	'0', "Current: chk_price_positive constraint does not exist");

# Pipeline was exercised
my $l1 = $node->safe_psql('postgres', 'SELECT strata_l1_count()');
diag("Pipeline: L1=$l1 (auto-compaction " . ($l1 > 0 ? "fired" : "did not fire") . ")");

$node->stop;

done_testing();
