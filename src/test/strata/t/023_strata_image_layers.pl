# Copyright (c) 2026, pgStrata Contributors
#
# Image layers: materialized page images that floor reconstruction.
# A Time Travel read above an image's LSN starts from the image and
# applies only the deltas above it, so historical results must be
# identical before and after image generation, across restarts
# (manifest round-trip) and crashes (images are derived data).
# strata_verify_reads = error keeps every normal read cross-checked
# against reconstruction throughout.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(usleep);
use StrataTest qw(start_after_crash);

my $node = PostgreSQL::Test::Cluster->new('strata_image_layers');
$node->init;
$node->append_conf('postgresql.conf', <<EOF);
strata_enabled = on
strata_verify_reads = error
io_method = sync
strata_image_creation_threshold = 1
strata_image_check_distance_mb = 1
EOF
$node->start;

$node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');

# Build three historical states with a delta stack behind them.

$node->safe_psql('postgres', q{
	CREATE TABLE accounts (id int PRIMARY KEY, balance int, note text)
	    WITH (autovacuum_enabled = off);
	INSERT INTO accounts SELECT i, 100, 'initial' FROM generate_series(1, 500) i;
});
$node->safe_psql('postgres', 'CHECKPOINT');
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
my $ts_state1 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres',
	"UPDATE accounts SET balance = 200, note = 'second' WHERE id % 2 = 0");
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
$node->safe_psql('postgres', 'SELECT strata_manual_flush()');
my $ts_state2 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");
sleep 1;

$node->safe_psql('postgres',
	"UPDATE accounts SET balance = 300, note = 'third' WHERE id % 3 = 0");
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
$node->safe_psql('postgres', 'SELECT strata_manual_flush()');
my $ts_state3 = $node->safe_psql('postgres',
	"SELECT clock_timestamp()::timestamptz::text");

# Reference results from the delta-only store

my $sum1_before = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_state1';
	SELECT sum(balance) FROM accounts;
});
my $sum2_before = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_state2';
	SELECT sum(balance) FROM accounts;
});
my $sum3_before = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_state3';
	SELECT sum(balance) FROM accounts;
});
isnt($sum1_before, $sum2_before, 'historical states are distinct');

# Test 1: forced generation materializes image layers

my $created = $node->safe_psql('postgres', 'SELECT strata_image_generate()');
cmp_ok($created, '>', 0, 'image generation created layer files');

my $img_count = $node->safe_psql('postgres',
	'SELECT num_image_layers FROM pg_strata_status()');
cmp_ok($img_count, '>', 0, 'pg_strata_status reports image layers');

# Test 2: Time Travel results are unchanged by images.
# ts_state3 sits at/below the image LSN, so its reads can use the
# image floor; the older timestamps must ignore it.

my $sum3_after = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_state3';
	SELECT sum(balance) FROM accounts;
});
is($sum3_after, $sum3_before, 'TT at newest state unchanged by images');

my $sum2_after = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_state2';
	SELECT sum(balance) FROM accounts;
});
is($sum2_after, $sum2_before, 'TT below image LSN unchanged by images');

my $sum1_after = $node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_state1';
	SELECT sum(balance) FROM accounts;
});
is($sum1_after, $sum1_before, 'TT at oldest state unchanged by images');

# Test 3: restart round-trips image layers through the manifest

$node->restart;
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

my $img_count_restart = $node->safe_psql('postgres',
	'SELECT num_image_layers FROM pg_strata_status()');
is($img_count_restart, $img_count, 'image layers reloaded from manifest');

is($node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_state2';
	SELECT sum(balance) FROM accounts;
}), $sum2_before, 'TT correct after restart with images');

is($node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_state3';
	SELECT sum(balance) FROM accounts;
}), $sum3_before, 'TT through image floor correct after restart');

# Verified cold reads still pass with images present
my $rows = $node->safe_psql('postgres', 'SELECT count(*) FROM accounts');
is($rows, '500', 'verified cold seq scan with images present');

# Test 4: crash safety -- images are derived data and reload cleanly

$node->safe_psql('postgres',
	"UPDATE accounts SET note = 'post-image' WHERE id <= 50");
$node->kill9;
start_after_crash($node);
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

is($node->safe_psql('postgres', qq{
	SET strata.travel_time = '$ts_state3';
	SELECT sum(balance) FROM accounts;
}), $sum3_before, 'TT through image floor correct after crash');

is($node->safe_psql('postgres',
	"SELECT count(*) FROM accounts WHERE note = 'post-image'"),
	'50', 'post-image update survives crash');

# Test 5: the compact worker generates images on its own.
# strata_image_check_distance_mb = 1 arms the gate quickly; the first
# worker pass only starts the clock, so push another >1MB of WAL past
# the flush point and wait for the background pass.

my $img_before_bg = $node->safe_psql('postgres',
	'SELECT num_image_layers FROM pg_strata_status()');

$node->safe_psql('postgres', q{
	UPDATE accounts SET balance = balance + 1, note = repeat('x', 500);
	UPDATE accounts SET balance = balance + 1, note = repeat('y', 500);
});
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
$node->safe_psql('postgres', 'SELECT strata_manual_flush()');
$node->safe_psql('postgres', q{
	UPDATE accounts SET balance = balance + 1, note = repeat('z', 500);
});
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
$node->safe_psql('postgres', 'SELECT strata_manual_flush()');

my $bg_generated = 0;
foreach my $i (1 .. 60)
{
	my $n = $node->safe_psql('postgres',
		'SELECT num_image_layers FROM pg_strata_status()');
	if ($n > $img_before_bg)
	{
		$bg_generated = 1;
		last;
	}
	usleep(500_000);
}
ok($bg_generated, 'compact worker generated images in the background');

# Whatever the store looks like now, current reads must stay verified
is($node->safe_psql('postgres', 'SELECT count(*) FROM accounts'),
	'500', 'verified reads pass after background generation');

$node->stop;
done_testing();
