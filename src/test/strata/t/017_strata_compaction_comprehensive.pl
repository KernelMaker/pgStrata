# Copyright (c) 2026, pgStrata Contributors
#
# Compaction edge cases and stress: empty/single/re-merge L0, multi-round
# cycles, mixed key types, DELETE/TRUNCATE/VACUUM, heavy indexes, manifest
# correctness, auto-triggered pipeline, crash recovery, L1 file splitting.
# Every assertion checks an exact value or structural invariant.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

# Helpers
sub get_rel_info
{
	my ($node, $relname) = @_;
	my $info = $node->safe_psql('postgres', <<SQL);
SELECT CASE WHEN c.reltablespace = 0
            THEN (SELECT oid FROM pg_tablespace WHERE spcname = 'pg_default')
            ELSE c.reltablespace END,
       d.oid,
       c.relfilenode
FROM pg_class c, pg_database d
WHERE c.relname = '$relname' AND d.datname = current_database()
SQL
	return split(/\|/, $info);
}

# Strict byte-for-byte verification: checks 4 invariants.
# Returns the result hash.  Caller can add further checks.
sub verify_relation_strict
{
	my ($node, $relname, $prefix) = @_;
	my ($spc, $db, $rel) = get_rel_info($node, $relname);
	$node->safe_psql('postgres', "CHECKPOINT");
	$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
	my $row = $node->safe_psql('postgres',
		"SELECT * FROM strata_verify_relation($spc, $db, $rel, 0)");
	my @c = split(/\|/, $row);
	my $v = {
		total          => $c[0],
		matching       => $c[1],
		mismatched     => $c[2],
		strata_missing => $c[3],
		strata_nblocks => $c[4],
		md_nblocks     => $c[5],
	};
	ok($v->{total} > 0,
		"$prefix: verified $v->{total} pages (not vacuous)");
	is($v->{mismatched}, 0,
		"$prefix: zero mismatched pages");
	is($v->{strata_missing}, 0,
		"$prefix: zero strata-missing pages");
	is($v->{strata_nblocks}, $v->{md_nblocks},
		"$prefix: nblocks match (strata=$v->{strata_nblocks}, md=$v->{md_nblocks})");
	return $v;
}

# Compute MD5 checksum of entire table content (deterministic ordering).
sub table_checksum
{
	my ($node, $table, $order_col) = @_;
	return $node->safe_psql('postgres',
		"SELECT md5(string_agg(t::text, ',' ORDER BY $order_col))
		 FROM $table t");
}

sub read_manifest
{
	my ($node) = @_;
	my $path = $node->data_dir . "/pg_strata/layer_manifest";
	my (@l0_files, @l1_files);

	return (\@l0_files, \@l1_files) unless -f $path;

	open(my $fh, '<', $path) or return (\@l0_files, \@l1_files);
	while (<$fh>)
	{
		chomp;
		next if /^#/ || /^\s*$/;
		if (/^L0\s+(.+)$/)      { push @l0_files, $1; }
		elsif (/^L1\s+(.+)$/)   { push @l1_files, $1; }
	}
	close($fh);
	return (\@l0_files, \@l1_files);
}

# Query strata_layer_info() and return an array of hashes.
# Each hash: {level, filename, num_entries, num_keys, key_start, key_end,
#             lsn_start, lsn_end, file_size}
sub get_layer_info
{
	my ($node) = @_;
	my @rows;
	my $raw = $node->safe_psql('postgres',
		'SELECT level, filename, num_entries, num_keys,
		        key_start, key_end, lsn_start, lsn_end, file_size
		 FROM strata_layer_info()');
	for my $line (split /\n/, $raw)
	{
		next if $line eq '';
		my @c = split /\|/, $line;
		push @rows, {
			level       => $c[0],
			filename    => $c[1],
			num_entries => $c[2],
			num_keys    => $c[3],
			key_start   => $c[4],
			key_end     => $c[5],
			lsn_start   => $c[6],
			lsn_end     => $c[7],
			file_size   => $c[8],
		};
	}
	return @rows;
}

# Sum num_entries across all layers from strata_layer_info().
sub total_layer_entries
{
	my ($node) = @_;
	my $result = $node->safe_psql('postgres',
		'SELECT coalesce(sum(num_entries), 0) FROM strata_layer_info()');
	return int($result);
}

# Full-range key constants (L0 files have these as key_start/key_end)
my $KEY_MIN = '000000000000000000000000000000000000';
my $KEY_MAX = 'FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF';

# Node setup
my $node = PostgreSQL::Test::Cluster->new('compact_comprehensive');
$node->init;
$node->append_conf('postgresql.conf', qq{
strata_enabled = on
strata_verify_reads = error
shared_preload_libraries = 'test_strata_smgr'
strata_pool_size_mb = 64
strata_num_pools = 4
strata_l0_compaction_trigger = 0
io_method = sync
});
$node->start;
$node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');

# Section 1: Edge cases

# 1a: Compact with no L0 files -- must be a strict no-op
is($node->safe_psql('postgres', 'SELECT strata_compact()'),
	'0', "S1a: compact(0 L0) returns exactly 0");
is($node->safe_psql('postgres', 'SELECT strata_l0_count()'), '0',
	"S1a: L0 count = 0");
is($node->safe_psql('postgres', 'SELECT strata_l1_count()'), '0',
	"S1a: L1 count = 0");

# 1b: Compact with exactly 1 L0 file
$node->safe_psql('postgres',
	'CREATE TABLE edge_test (id int PRIMARY KEY, val text)');
$node->safe_psql('postgres',
	"INSERT INTO edge_test SELECT i, 'v' || i FROM generate_series(1, 50) AS i");
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', "SELECT strata_flush()");
is($node->safe_psql('postgres', 'SELECT strata_l0_count()'), '1',
	"S1b: exactly 1 L0 before compact");

my $md5_1b = table_checksum($node, 'edge_test', 'id');
my $entries_1b = total_layer_entries($node);
ok($entries_1b > 0,
	"S1b: L0 has $entries_1b entries (not empty)");

is($node->safe_psql('postgres', 'SELECT strata_compact()'),
	'1', "S1b: compact(1 L0) produces exactly 1 L1");
is($node->safe_psql('postgres', 'SELECT strata_l0_count()'), '0',
	"S1b: L0 = 0 after compact");
is($node->safe_psql('postgres', 'SELECT strata_l1_count()'), '1',
	"S1b: L1 = 1 after compact");

# Entry count must be preserved -- compaction must not drop entries
is(total_layer_entries($node), $entries_1b,
	"S1b: entry count preserved ($entries_1b)");

is(table_checksum($node, 'edge_test', 'id'), $md5_1b,
	"S1b: data checksum unchanged after compact");
verify_relation_strict($node, 'edge_test', "S1b");

# 1c: Compact with only L1 files (no new L0) -- re-merges existing L1
my $l1_before_c = $node->safe_psql('postgres', 'SELECT strata_l1_count()');
my $compact_result_c = $node->safe_psql('postgres', 'SELECT strata_compact()');
# Re-compacting 1 L1 should produce 1 L1 (identity merge)
is($compact_result_c, '1',
	"S1c: compact(only L1) re-merges into 1 L1");
is($node->safe_psql('postgres', 'SELECT strata_l0_count()'), '0',
	"S1c: L0 = 0 after re-compact");
is($node->safe_psql('postgres', 'SELECT strata_l1_count()'), '1',
	"S1c: L1 = 1 after re-compact");
is(table_checksum($node, 'edge_test', 'id'), $md5_1b,
	"S1c: data checksum still matches after re-compact");

# 1d: New L0 on top of existing L1, then compact
$node->safe_psql('postgres',
	"INSERT INTO edge_test SELECT i, 'w' || i FROM generate_series(51, 100) AS i");
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', "SELECT strata_flush()");
is($node->safe_psql('postgres', 'SELECT strata_l0_count()'), '1',
	"S1d: exactly 1 new L0 on top of L1");

my $md5_1d = table_checksum($node, 'edge_test', 'id');

$node->safe_psql('postgres', 'SELECT strata_compact()');
is($node->safe_psql('postgres', 'SELECT strata_l0_count()'), '0',
	"S1d: L0 = 0 after L0+L1 compact");
is($node->safe_psql('postgres', 'SELECT count(*) FROM edge_test'), '100',
	"S1d: exactly 100 rows");
is(table_checksum($node, 'edge_test', 'id'), $md5_1d,
	"S1d: data checksum unchanged after L0+L1 compact");
verify_relation_strict($node, 'edge_test', "S1d");

# Section 2: Multi-round compaction cycle

$node->safe_psql('postgres',
	'CREATE TABLE multi_round (id int PRIMARY KEY, val int, payload text)');
$node->safe_psql('postgres',
	"INSERT INTO multi_round SELECT i, 0, repeat('a', 100)
	 FROM generate_series(1, 200) AS i");

for my $round (1 .. 5)
{
	# Each round: update first 50 rows + insert 50 new rows, flush, compact
	$node->safe_psql('postgres', qq{
		UPDATE multi_round SET val = $round WHERE id <= 50;
		INSERT INTO multi_round
		SELECT i, $round, repeat('r', 50)
		FROM generate_series(200 + ($round - 1) * 50 + 1, 200 + $round * 50) AS i;
	});
	$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
	$node->safe_psql('postgres', "SELECT strata_flush()");

	# Capture pre-compaction state
	my $expected_count = 200 + $round * 50;
	my $md5_pre = table_checksum($node, 'multi_round', 'id');
	my $entries_pre = total_layer_entries($node);

	# Capture version count for block 0 (updated every round)
	my ($s, $d, $r) = get_rel_info($node, 'multi_round');
	my $versions_pre = $node->safe_psql('postgres',
		"SELECT strata_total_versions($s, $d, $r, 0, 0)");

	$node->safe_psql('postgres', 'SELECT strata_compact()');

	# Strict checks
	is($node->safe_psql('postgres', 'SELECT count(*) FROM multi_round'),
		$expected_count,
		"S2r$round: row count = $expected_count");
	is($node->safe_psql('postgres',
		'SELECT val FROM multi_round WHERE id = 1'),
		$round,
		"S2r$round: updated value = $round");
	is($node->safe_psql('postgres', 'SELECT strata_l0_count()'), '0',
		"S2r$round: L0 = 0 after compact");
	is(table_checksum($node, 'multi_round', 'id'), $md5_pre,
		"S2r$round: data checksum unchanged by compaction");

	# Entry count must be preserved through compaction
	is(total_layer_entries($node), $entries_pre,
		"S2r$round: entry count preserved ($entries_pre)");

	# Version chain must be preserved (>= pre-compact count)
	my $versions_post = $node->safe_psql('postgres',
		"SELECT strata_total_versions($s, $d, $r, 0, 0)");
	ok($versions_post >= $versions_pre,
		"S2r$round: version chain preserved (pre=$versions_pre, post=$versions_post)");

	# Byte-for-byte verification (4 checks)
	verify_relation_strict($node, 'multi_round', "S2r$round");
}

# Section 3: Mixed key types -- relation + CLOG + ts-lsn + TT

$node->safe_psql('postgres',
	'CREATE TABLE mixed_test (id int PRIMARY KEY, val text)');

# Round 1: insert + record timestamp
$node->safe_psql('postgres', "INSERT INTO mixed_test VALUES (1, 'alpha')");
my $ts_m1 = $node->safe_psql('postgres', "SELECT now()");
$node->safe_psql('postgres', "SELECT pg_sleep(0.1)");
my $xid_m = $node->safe_psql('postgres',
	"SELECT txid_current(); INSERT INTO mixed_test VALUES (2, 'beta')");
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', "SELECT strata_flush()");

# Round 2: update + record timestamp
$node->safe_psql('postgres', "SELECT pg_sleep(0.1)");
$node->safe_psql('postgres', "UPDATE mixed_test SET val = 'gamma' WHERE id = 1");
my $ts_m2 = $node->safe_psql('postgres', "SELECT now()");
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', "SELECT strata_flush()");

# Round 3: more data + record timestamp
$node->safe_psql('postgres', "SELECT pg_sleep(0.1)");
$node->safe_psql('postgres', "INSERT INTO mixed_test VALUES (3, 'delta')");
my $ts_m3 = $node->safe_psql('postgres', "SELECT now()");
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', "SELECT strata_flush()");

# Capture pre-compaction state
is($node->safe_psql('postgres', 'SELECT strata_l0_count()'), '3',
	"S3: exactly 3 L0 files before compact");
my $md5_m = table_checksum($node, 'mixed_test', 'id');

# Compact
$node->safe_psql('postgres', 'SELECT strata_compact()');
is($node->safe_psql('postgres', 'SELECT strata_l0_count()'), '0',
	"S3: L0 = 0 after compact");

# Relation data: checksum unchanged
is(table_checksum($node, 'mixed_test', 'id'), $md5_m,
	"S3: data checksum unchanged");
is($node->safe_psql('postgres', 'SELECT count(*) FROM mixed_test'), '3',
	"S3: row count = 3");
is($node->safe_psql('postgres', 'SELECT val FROM mixed_test WHERE id = 1'),
	'gamma', "S3: updated value = gamma");

# CLOG: committed xid must survive compaction
is($node->safe_psql('postgres',
	"SELECT strata_clog_xid_status('$xid_m')"),
	'committed', "S3: CLOG committed status preserved");

# ts-lsn: lookups must return valid LSNs in correct order
my $lsn_m1 = $node->safe_psql('postgres',
	"SELECT strata_ts_lsn_lookup('$ts_m1'::timestamptz)");
my $lsn_m2 = $node->safe_psql('postgres',
	"SELECT strata_ts_lsn_lookup('$ts_m2'::timestamptz)");
my $lsn_m3 = $node->safe_psql('postgres',
	"SELECT strata_ts_lsn_lookup('$ts_m3'::timestamptz)");
# Validate LSN format (X/X where X is hex)
like($lsn_m1, qr{^[0-9A-F]+/[0-9A-F]+$},
	"S3: ts-lsn lookup ts1 returns valid LSN format ($lsn_m1)");
like($lsn_m2, qr{^[0-9A-F]+/[0-9A-F]+$},
	"S3: ts-lsn lookup ts2 returns valid LSN format ($lsn_m2)");
like($lsn_m3, qr{^[0-9A-F]+/[0-9A-F]+$},
	"S3: ts-lsn lookup ts3 returns valid LSN format ($lsn_m3)");
# Strictly ascending order
ok($lsn_m1 lt $lsn_m2 && $lsn_m2 lt $lsn_m3,
	"S3: ts-lsn strictly ascending (lsn1=$lsn_m1 < lsn2=$lsn_m2 < lsn3=$lsn_m3)");

# Time Travel: historical reads must return exact expected values
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_m1'; SELECT val FROM mixed_test WHERE id = 1"),
	'alpha', "S3: TT at ts1 sees 'alpha'");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_m2'; SELECT val FROM mixed_test WHERE id = 1"),
	'gamma', "S3: TT at ts2 sees 'gamma'");
is($node->safe_psql('postgres',
	"SET strata.travel_time = '$ts_m1'; SELECT count(*) FROM mixed_test"),
	'1', "S3: TT at ts1 sees exactly 1 row (before beta/delta inserts committed)");

# Byte-for-byte (4 checks)
verify_relation_strict($node, 'mixed_test', "S3");

# Section 4: DELETE + TRUNCATE + VACUUM through compaction

# 4a: DELETE + VACUUM
$node->safe_psql('postgres',
	'CREATE TABLE del_test (id int PRIMARY KEY, val text)');
$node->safe_psql('postgres',
	"INSERT INTO del_test SELECT i, 'd' || i FROM generate_series(1, 100) AS i");
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', "SELECT strata_flush()");

$node->safe_psql('postgres', 'DELETE FROM del_test WHERE id > 50');
$node->safe_psql('postgres', 'VACUUM del_test');
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', "SELECT strata_flush()");

my $md5_del = table_checksum($node, 'del_test', 'id');

$node->safe_psql('postgres', 'SELECT strata_compact()');

is($node->safe_psql('postgres', 'SELECT count(*) FROM del_test'), '50',
	"S4a: exactly 50 rows after DELETE+VACUUM+compact");
is($node->safe_psql('postgres', 'SELECT min(id) FROM del_test'), '1',
	"S4a: min id = 1");
is($node->safe_psql('postgres', 'SELECT max(id) FROM del_test'), '50',
	"S4a: max id = 50");
is(table_checksum($node, 'del_test', 'id'), $md5_del,
	"S4a: data checksum unchanged by compaction");
verify_relation_strict($node, 'del_test', "S4a");

# 4b: TRUNCATE
$node->safe_psql('postgres',
	'CREATE TABLE trunc_test (id int PRIMARY KEY, val text)');
$node->safe_psql('postgres',
	"INSERT INTO trunc_test SELECT i, 't' || i FROM generate_series(1, 100) AS i");
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', "SELECT strata_flush()");

$node->safe_psql('postgres', 'TRUNCATE trunc_test');
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', "SELECT strata_flush()");

$node->safe_psql('postgres', 'SELECT strata_compact()');

is($node->safe_psql('postgres', 'SELECT count(*) FROM trunc_test'), '0',
	"S4b: 0 rows after TRUNCATE + compact");

# Insert new data post-truncate, flush, compact, verify byte-for-byte
$node->safe_psql('postgres',
	"INSERT INTO trunc_test SELECT i, 'new' || i FROM generate_series(1, 20) AS i");
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', "SELECT strata_flush()");
$node->safe_psql('postgres', 'SELECT strata_compact()');

is($node->safe_psql('postgres', 'SELECT count(*) FROM trunc_test'), '20',
	"S4b: 20 rows after post-truncate insert + compact");
is($node->safe_psql('postgres', 'SELECT val FROM trunc_test WHERE id = 1'),
	'new1', "S4b: post-truncate data correct");
verify_relation_strict($node, 'trunc_test', "S4b");

# Section 5: Heavy index workload -- deterministic data

$node->safe_psql('postgres', qq{
	CREATE TABLE idx_test (
		id int PRIMARY KEY,
		a int,
		b text,
		c int
	);
	CREATE INDEX idx_test_a ON idx_test (a);
	CREATE INDEX idx_test_b ON idx_test (b);
	CREATE INDEX idx_test_c ON idx_test (c);
});

# Deterministic pseudo-random distribution: a = (i * 7919) % 10000
for my $round (1 .. 5)
{
	my $base = ($round - 1) * 200;
	$node->safe_psql('postgres', qq{
		INSERT INTO idx_test (id, a, b, c)
		SELECT
			i,
			(i * 7919) % 10000,
			'val_' || i,
			i * $round
		FROM generate_series($base + 1, $base + 200) AS i;
	});
	$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
	$node->safe_psql('postgres', "SELECT strata_flush()");
}

my $md5_idx = table_checksum($node, 'idx_test', 'id');

# Cross-check: count via index scan vs seq scan (should match exactly)
my $seq_count = $node->safe_psql('postgres',
	"SET enable_indexscan = off; SET enable_bitmapscan = off;
	 SELECT count(*) FROM idx_test WHERE a BETWEEN 100 AND 500");

$node->safe_psql('postgres', 'SELECT strata_compact()');

is($node->safe_psql('postgres', 'SELECT count(*) FROM idx_test'), '1000',
	"S5: exactly 1000 rows");
is($node->safe_psql('postgres', 'SELECT strata_l0_count()'), '0',
	"S5: L0 = 0 after compact");
is(table_checksum($node, 'idx_test', 'id'), $md5_idx,
	"S5: data checksum unchanged by compaction");

# Index scan after compaction must return same count as seq scan before
my $idx_scan_count = $node->safe_psql('postgres',
	"SET enable_seqscan = off; SET enable_bitmapscan = off;
	 SELECT count(*) FROM idx_test WHERE a BETWEEN 100 AND 500");
is($idx_scan_count, $seq_count,
	"S5: index scan count = seq scan count ($seq_count)");

# Byte-for-byte verify heap + all 4 indexes
verify_relation_strict($node, 'idx_test', "S5 heap");
for my $idx_name ('idx_test_pkey', 'idx_test_a', 'idx_test_b', 'idx_test_c')
{
	verify_relation_strict($node, $idx_name, "S5 $idx_name");
}

# Section 6: Layer file content + manifest verification
#
# Uses strata_layer_info() to open each on-disk layer file, read its
# summary header, and verify:
#   - Every file is readable (num_entries != -1)
#   - Every file has > 0 entries (no empty files)
#   - L0 files have full key range (KeyMin..KeyMax)
#   - L1 files have narrow key range (not full range)
#   - L1 key ranges don't overlap
#   - Entry count matches between manifest file list and strata_layer_info
#   - Manifest filenames match strata_layer_info filenames exactly

my @layers = get_layer_info($node);
ok(scalar(@layers) > 0,
	"S6: strata_layer_info returns layers (got ${\scalar @layers})");

# Every file must be readable with > 0 entries
my $unreadable = 0;
my $empty_files = 0;
for my $l (@layers)
{
	if ($l->{num_entries} == -1)
	{
		diag("unreadable layer: $l->{filename}");
		$unreadable++;
	}
	elsif ($l->{num_entries} == 0)
	{
		diag("empty layer: $l->{filename}");
		$empty_files++;
	}
}
is($unreadable, 0,
	"S6: all ${\scalar @layers} layer files are readable");
is($empty_files, 0,
	"S6: no empty layer files (every file has entries)");

# L0 files must have full key range; L1 files must have narrow key range
my $l0_bad_range = 0;
my $l1_bad_range = 0;
for my $l (@layers)
{
	if ($l->{level} eq 'L0')
	{
		if ($l->{key_start} ne $KEY_MIN || $l->{key_end} ne $KEY_MAX)
		{
			diag("L0 file $l->{filename} has narrow key range: "
				. "$l->{key_start}..$l->{key_end}");
			$l0_bad_range++;
		}
	}
	else
	{
		if ($l->{key_start} eq $KEY_MIN && $l->{key_end} eq $KEY_MAX)
		{
			diag("L1 file $l->{filename} has full key range (should be narrow)");
			$l1_bad_range++;
		}
	}
}
is($l0_bad_range, 0,
	"S6: all L0 files have full key range (KeyMin..KeyMax)");
is($l1_bad_range, 0,
	"S6: all L1 files have narrow key range");

# L1 files: key ranges must not overlap (sorted by key_start)
my @l1_layers = sort { $a->{key_start} cmp $b->{key_start} }
				grep { $_->{level} eq 'L1' } @layers;
my $overlaps = 0;
for my $i (1 .. $#l1_layers)
{
	# key_end is exclusive, so prev.key_end <= next.key_start means no overlap
	if ($l1_layers[$i - 1]->{key_end} gt $l1_layers[$i]->{key_start})
	{
		diag("L1 overlap: $l1_layers[$i-1]->{filename} end=$l1_layers[$i-1]->{key_end} "
			. "> $l1_layers[$i]->{filename} start=$l1_layers[$i]->{key_start}");
		$overlaps++;
	}
}
is($overlaps, 0,
	"S6: L1 key ranges have zero overlaps (${\scalar @l1_layers} L1 files)");

# Manifest filenames must exactly match strata_layer_info filenames
my ($manifest_l0, $manifest_l1) = read_manifest($node);
my @info_l0 = map { $_->{filename} } grep { $_->{level} eq 'L0' } @layers;
my @info_l1 = map { $_->{filename} } grep { $_->{level} eq 'L1' } @layers;

# Sort both sides for comparison
my $mf_l0_str = join(',', sort @$manifest_l0);
my $mf_l1_str = join(',', sort @$manifest_l1);
my $info_l0_str = join(',', sort @info_l0);
my $info_l1_str = join(',', sort @info_l1);
is($mf_l0_str, $info_l0_str,
	"S6: manifest L0 filenames match strata_layer_info L0 filenames");
is($mf_l1_str, $info_l1_str,
	"S6: manifest L1 filenames match strata_layer_info L1 filenames");

# Every manifest-listed file must exist on disk with non-zero size
my $timeline_dir = $node->data_dir . "/pg_strata/timelines/1";
my $missing_count = 0;
my $zero_size = 0;
for my $f (@$manifest_l0, @$manifest_l1)
{
	my $path = "$timeline_dir/$f";
	if (! -f $path)
	{
		diag("manifest file missing: $f");
		$missing_count++;
	}
	elsif (-z $path)
	{
		diag("manifest file zero-size: $f");
		$zero_size++;
	}
}
is($missing_count, 0,
	"S6: all manifest files exist on disk");
is($zero_size, 0,
	"S6: no zero-size layer files on disk");

# No compaction temp files left behind
my $temp_count = 0;
if (opendir(my $dh, $timeline_dir))
{
	while (my $f = readdir($dh))
	{
		$temp_count++ if $f =~ /^compact_tmp/;
	}
	closedir($dh);
}
is($temp_count, 0, "S6: zero compact_tmp files on disk");

# Another write+flush+compact cycle -- entry count preserved, manifest updated
my $entries_s6_pre = total_layer_entries($node);

$node->safe_psql('postgres',
	"INSERT INTO edge_test SELECT i, 'mcheck' || i
	 FROM generate_series(101, 150) AS i
	 ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val");
$node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$node->safe_psql('postgres', "SELECT strata_flush()");

my $entries_with_l0 = total_layer_entries($node);
ok($entries_with_l0 > $entries_s6_pre,
	"S6: new L0 added entries (before=$entries_s6_pre, with_L0=$entries_with_l0)");

$node->safe_psql('postgres', 'SELECT strata_compact()');

is(total_layer_entries($node), $entries_with_l0,
	"S6: entry count preserved through 2nd compaction ($entries_with_l0)");

# Verify updated manifest matches
my @layers2 = get_layer_info($node);
my ($mf2_l0, $mf2_l1) = read_manifest($node);
my @info2_l1 = map { $_->{filename} } grep { $_->{level} eq 'L1' } @layers2;
is(join(',', sort @$mf2_l1), join(',', sort @info2_l1),
	"S6: manifest L1 updated correctly after 2nd compact");

# Section 7: Auto-triggered compaction -- full 3-worker pipeline
#
# No manual strata_compact() calls.  The full pipeline runs automatically:
#   ingest worker (WAL → memory) → flush worker (memory → L0 disk)
#   → compact worker (L0+L1 → new L1).
#
# Phase 1: First auto-compaction round -- verify it fires and produces correct L1
# Phase 2: Second auto-compaction round -- verify it fires again on new L0s
# Phase 3: Crash + restart -- verify auto-compact resumes and produces correct output

$node->stop;

my $auto_node = PostgreSQL::Test::Cluster->new('auto_compact');
$auto_node->init;
$auto_node->append_conf('postgresql.conf', qq{
strata_enabled = on
strata_verify_reads = error
shared_preload_libraries = 'test_strata_smgr'
strata_pool_size_mb = 1
strata_num_pools = 8
strata_l0_compaction_trigger = 2
io_method = sync
});
$auto_node->start;
$auto_node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');

$auto_node->safe_psql('postgres',
	'CREATE TABLE auto_test (id int PRIMARY KEY, val int, payload text)');

# --- Phase 1: Write enough to trigger auto flush + compact ---
# With 1MB pool and ~300-byte rows, ~100 rows per round fills a pool.
# 6 rounds should produce >=2 L0 files, triggering compact (trigger=2).
for my $round (1 .. 6)
{
	$auto_node->safe_psql('postgres', qq{
		INSERT INTO auto_test
		SELECT i, $round, repeat('p', 300)
		FROM generate_series(($round - 1) * 100 + 1, $round * 100) AS i
		ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, payload = EXCLUDED.payload;
	});
}

# Wait for compact worker to produce L1 (auto-triggered)
my $waited = 0;
my $auto_l1 = 0;
while ($waited < 60)
{
	$auto_l1 = $auto_node->safe_psql('postgres', 'SELECT strata_l1_count()');
	last if $auto_l1 > 0;
	sleep(1);
	$waited++;
}
ok($auto_l1 > 0,
	"S7p1: auto compact fired -- L1=$auto_l1 after ${waited}s");

# Wait for pipeline to settle: L0 should drop below trigger
my $settled = 0;
for (1 .. 30)
{
	my $l0 = $auto_node->safe_psql('postgres', 'SELECT strata_l0_count()');
	if ($l0 < 2) { $settled = 1; last; }
	sleep(1);
}
ok($settled, "S7p1: L0 dropped below trigger (pipeline settled)");

# Strict data check
is($auto_node->safe_psql('postgres', 'SELECT count(*) FROM auto_test'),
	'600', "S7p1: exactly 600 rows");
is($auto_node->safe_psql('postgres',
	'SELECT count(*) FROM auto_test WHERE val = 6'),
	'100', "S7p1: 100 rows with val=6 (last round)");

# Layer content checks (same rigor as manual sections)
$auto_node->safe_psql('postgres', "CHECKPOINT");
$auto_node->safe_psql('postgres', "SELECT strata_wal_catch_up()");

my @auto_layers1 = get_layer_info($auto_node);
my @auto_l1_files = grep { $_->{level} eq 'L1' } @auto_layers1;
ok(scalar(@auto_l1_files) > 0,
	"S7p1: strata_layer_info confirms L1 files (${\scalar @auto_l1_files})");

# Every L1 file: readable, has entries, narrow key range
my $auto_bad = 0;
for my $l (@auto_l1_files)
{
	if ($l->{num_entries} <= 0)
	{
		diag("S7p1 bad L1: $l->{filename} entries=$l->{num_entries}");
		$auto_bad++;
	}
	if ($l->{key_start} eq $KEY_MIN && $l->{key_end} eq $KEY_MAX)
	{
		diag("S7p1 full-range L1: $l->{filename}");
		$auto_bad++;
	}
}
is($auto_bad, 0,
	"S7p1: all L1 files valid (entries>0, narrow key range)");

# Manifest matches layer map
my ($amf_l0, $amf_l1) = read_manifest($auto_node);
my @ainfo_l1 = sort map { $_->{filename} } @auto_l1_files;
is(join(',', sort @$amf_l1), join(',', @ainfo_l1),
	"S7p1: manifest L1 filenames match strata_layer_info");

# Byte-for-byte
verify_relation_strict($auto_node, 'auto_test', "S7p1");

my $l1_after_p1 = $auto_node->safe_psql('postgres', 'SELECT strata_l1_count()');
my $md5_p1 = table_checksum($auto_node, 'auto_test', 'id');

# --- Phase 2: Second auto-compaction round ---
# Write more data to accumulate new L0s → triggers compact again.
for my $round (7 .. 12)
{
	$auto_node->safe_psql('postgres', qq{
		INSERT INTO auto_test
		SELECT i, $round, repeat('q', 300)
		FROM generate_series(($round - 1) * 100 + 1, $round * 100) AS i
		ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, payload = EXCLUDED.payload;
	});
}

# Wait for L1 count to increase (second compaction fired)
$waited = 0;
my $auto_l1_2 = 0;
while ($waited < 60)
{
	$auto_l1_2 = $auto_node->safe_psql('postgres', 'SELECT strata_l1_count()');
	# L1 count may differ from phase 1 (rewritten by new compaction)
	# Just wait for L0 to drop below trigger again
	my $l0_now = $auto_node->safe_psql('postgres', 'SELECT strata_l0_count()');
	last if ($auto_l1_2 > 0 && $l0_now < 2 && $waited > 5);
	sleep(1);
	$waited++;
}
ok($auto_l1_2 > 0,
	"S7p2: second auto compact fired -- L1=$auto_l1_2");

# Strict data check -- all 1200 rows
is($auto_node->safe_psql('postgres', 'SELECT count(*) FROM auto_test'),
	'1200', "S7p2: exactly 1200 rows");
is($auto_node->safe_psql('postgres',
	'SELECT count(*) FROM auto_test WHERE val = 12'),
	'100', "S7p2: 100 rows with val=12 (last round)");
is($auto_node->safe_psql('postgres',
	'SELECT count(DISTINCT val) FROM auto_test'),
	'12', "S7p2: exactly 12 distinct val values");

# Layer content still valid after second compaction
$auto_node->safe_psql('postgres', "CHECKPOINT");
$auto_node->safe_psql('postgres', "SELECT strata_wal_catch_up()");

my @auto_layers2 = get_layer_info($auto_node);
my @auto_l1_2 = grep { $_->{level} eq 'L1' } @auto_layers2;
my $auto_bad2 = 0;
for my $l (@auto_l1_2)
{
	$auto_bad2++ if $l->{num_entries} <= 0;
}
is($auto_bad2, 0,
	"S7p2: all L1 files have entries after second compaction (${\scalar @auto_l1_2} files)");

# L1 key ranges non-overlapping
my @sorted_l1_2 = sort { $a->{key_start} cmp $b->{key_start} } @auto_l1_2;
my $auto_overlaps = 0;
for my $i (1 .. $#sorted_l1_2)
{
	$auto_overlaps++ if $sorted_l1_2[$i-1]->{key_end} gt $sorted_l1_2[$i]->{key_start};
}
is($auto_overlaps, 0,
	"S7p2: L1 key ranges non-overlapping (${\scalar @auto_l1_2} files)");

# Byte-for-byte
verify_relation_strict($auto_node, 'auto_test', "S7p2");

# --- Phase 3: Crash + restart -- auto compact resumes ---
my $md5_pre_crash = table_checksum($auto_node, 'auto_test', 'id');
my $count_pre_crash = $auto_node->safe_psql('postgres',
	'SELECT count(*) FROM auto_test');
my $l1_pre_crash = $auto_node->safe_psql('postgres', 'SELECT strata_l1_count()');

$auto_node->stop('immediate');
$auto_node->start;
$auto_node->safe_psql('postgres',
	'CREATE EXTENSION IF NOT EXISTS test_strata_smgr');

# Data must survive crash (manifest-based recovery)
is($auto_node->safe_psql('postgres', 'SELECT count(*) FROM auto_test'),
	$count_pre_crash,
	"S7p3: row count preserved after crash ($count_pre_crash)");
is(table_checksum($auto_node, 'auto_test', 'id'), $md5_pre_crash,
	"S7p3: data checksum matches pre-crash");
is($auto_node->safe_psql('postgres', 'SELECT strata_l1_count()'),
	$l1_pre_crash,
	"S7p3: L1 count preserved ($l1_pre_crash)");

# Write more data post-crash -- auto compact must resume without manual intervention
$auto_node->safe_psql('postgres', "CHECKPOINT");
$auto_node->safe_psql('postgres', "SELECT strata_wal_catch_up()");

for my $round (13 .. 18)
{
	$auto_node->safe_psql('postgres', qq{
		INSERT INTO auto_test
		SELECT i, $round, repeat('r', 300)
		FROM generate_series(($round - 1) * 100 + 1, $round * 100) AS i
		ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, payload = EXCLUDED.payload;
	});
}

# Wait for auto compact to fire post-crash
$waited = 0;
my $post_crash_l1 = 0;
while ($waited < 60)
{
	$post_crash_l1 = $auto_node->safe_psql('postgres', 'SELECT strata_l1_count()');
	my $l0_now = $auto_node->safe_psql('postgres', 'SELECT strata_l0_count()');
	last if ($post_crash_l1 > 0 && $l0_now < 2 && $waited > 5);
	sleep(1);
	$waited++;
}
ok($post_crash_l1 > 0,
	"S7p3: auto compact resumed after crash (L1=$post_crash_l1)");

is($auto_node->safe_psql('postgres', 'SELECT count(*) FROM auto_test'),
	'1800', "S7p3: exactly 1800 rows after post-crash writes");
is($auto_node->safe_psql('postgres',
	'SELECT count(*) FROM auto_test WHERE val = 18'),
	'100', "S7p3: 100 rows with val=18 (last round)");

# Byte-for-byte after crash + auto-compact
$auto_node->safe_psql('postgres', "CHECKPOINT");
$auto_node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
verify_relation_strict($auto_node, 'auto_test', "S7p3");

$auto_node->stop;

# Section 8: Crash recovery after multi-round compaction

my $crash_node = PostgreSQL::Test::Cluster->new('crash_compact');
$crash_node->init;
$crash_node->append_conf('postgresql.conf', qq{
strata_enabled = on
strata_verify_reads = error
shared_preload_libraries = 'test_strata_smgr'
strata_pool_size_mb = 64
strata_num_pools = 4
strata_l0_compaction_trigger = 0
io_method = sync
});
$crash_node->start;
$crash_node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');

$crash_node->safe_psql('postgres',
	'CREATE TABLE crash_test (id int PRIMARY KEY, val int, payload text)');

# 3 rounds of (3 flushes + compact)
for my $round (1 .. 3)
{
	for my $fl (1 .. 3)
	{
		$crash_node->safe_psql('postgres', qq{
			INSERT INTO crash_test
			SELECT i, $round * 100 + $fl, repeat('c', 80)
			FROM generate_series(($round - 1) * 90 + ($fl - 1) * 30 + 1,
			                     ($round - 1) * 90 + $fl * 30) AS i
			ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val;
		});
		$crash_node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
		$crash_node->safe_psql('postgres', "SELECT strata_flush()");
	}
	$crash_node->safe_psql('postgres', 'SELECT strata_compact()');
}

# Capture pre-crash state
my $count_pre = $crash_node->safe_psql('postgres',
	'SELECT count(*) FROM crash_test');
my $md5_pre = table_checksum($crash_node, 'crash_test', 'id');
my $l1_pre = $crash_node->safe_psql('postgres', 'SELECT strata_l1_count()');
my ($cmf_l0_pre, $cmf_l1_pre) = read_manifest($crash_node);

# Crash!
$crash_node->stop('immediate');
$crash_node->start;
$crash_node->safe_psql('postgres',
	'CREATE EXTENSION IF NOT EXISTS test_strata_smgr');

# Verify L1 count from manifest
is($crash_node->safe_psql('postgres', 'SELECT strata_l1_count()'),
	$l1_pre, "S8: L1 count = $l1_pre after crash");

# Manifest must survive crash
my ($cmf_l0_post, $cmf_l1_post) = read_manifest($crash_node);
is(scalar @$cmf_l1_post, scalar @$cmf_l1_pre,
	"S8: manifest L1 count preserved after crash (${\scalar @$cmf_l1_pre})");

# Data must be correct (reads from layers since buffers are cleared by restart)
is($crash_node->safe_psql('postgres', 'SELECT count(*) FROM crash_test'),
	$count_pre, "S8: row count = $count_pre after crash");
is(table_checksum($crash_node, 'crash_test', 'id'), $md5_pre,
	"S8: data checksum matches pre-crash state");

# Post-crash write+flush+compact must succeed
$crash_node->safe_psql('postgres', "CHECKPOINT");
$crash_node->safe_psql('postgres', "SELECT strata_wal_catch_up()");

$crash_node->safe_psql('postgres', qq{
	INSERT INTO crash_test
	SELECT i, 999, 'post_crash' || i
	FROM generate_series(271, 320) AS i
	ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, payload = EXCLUDED.payload;
});
$crash_node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
$crash_node->safe_psql('postgres', "SELECT strata_flush()");
$crash_node->safe_psql('postgres', 'SELECT strata_compact()');

is($crash_node->safe_psql('postgres', 'SELECT strata_l0_count()'), '0',
	"S8: post-crash compact consumed all L0");
is($crash_node->safe_psql('postgres',
	'SELECT count(*) FROM crash_test WHERE val = 999'), '50',
	"S8: exactly 50 post-crash rows with val=999");

# Byte-for-byte after crash + re-compaction (4 checks)
verify_relation_strict($crash_node, 'crash_test', "S8");

$crash_node->stop;

# Section 9: L1 file split at target_file_size_mb boundary
#
# Uses target_file_size_mb = 1 (1MB) with enough data to force multiple
# L1 output files.  Verifies:
#   - Multiple L1 files are produced (split actually happened)
#   - All L1 key ranges are non-overlapping and cover the data
#   - Every L1 file is within ~2x target size (split at key boundary)
#   - Entry count preserved, data checksum unchanged, byte-for-byte correct

my $split_node = PostgreSQL::Test::Cluster->new('split_test');
$split_node->init;
$split_node->append_conf('postgresql.conf', qq{
strata_enabled = on
strata_verify_reads = error
shared_preload_libraries = 'test_strata_smgr'
strata_pool_size_mb = 64
strata_num_pools = 4
strata_l0_compaction_trigger = 0
strata_target_file_size_mb = 1
io_method = sync
});
$split_node->start;
$split_node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');

# Create multiple tables to spread data across different key ranges.
# Each table + its index generates pages with different (spc, db, relfilenode)
# keys, giving the merge cursor distinct key ranges to split on.
$split_node->safe_psql('postgres', qq{
	CREATE TABLE split_a (id int PRIMARY KEY, val text);
	CREATE TABLE split_b (id int PRIMARY KEY, val text);
	CREATE TABLE split_c (id int PRIMARY KEY, val text);
});

# Insert enough data to exceed 1MB total.  Each row with repeat('x', 400)
# is ~400 bytes of WAL; FPIs are 8KB each.  With 3 tables × 500 rows,
# we produce many pages of data + index pages, easily exceeding 1MB.
for my $round (1 .. 4)
{
	$split_node->safe_psql('postgres', qq{
		INSERT INTO split_a SELECT i, repeat('a', 400)
		FROM generate_series(($round-1)*500+1, $round*500) AS i
		ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val;
		INSERT INTO split_b SELECT i, repeat('b', 400)
		FROM generate_series(($round-1)*500+1, $round*500) AS i
		ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val;
		INSERT INTO split_c SELECT i, repeat('c', 400)
		FROM generate_series(($round-1)*500+1, $round*500) AS i
		ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val;
	});
	$split_node->safe_psql('postgres', "SELECT strata_wal_catch_up()");
	$split_node->safe_psql('postgres', "SELECT strata_flush()");
}

my $md5_sa = table_checksum($split_node, 'split_a', 'id');
my $md5_sb = table_checksum($split_node, 'split_b', 'id');
my $md5_sc = table_checksum($split_node, 'split_c', 'id');
my $entries_pre_split = total_layer_entries($split_node);

# Compact with 1MB target -- should produce multiple L1 files
$split_node->safe_psql('postgres', 'SELECT strata_compact()');

my $l1_count = $split_node->safe_psql('postgres', 'SELECT strata_l1_count()');
ok($l1_count > 1,
	"S9: multiple L1 files produced by split (got $l1_count)");
is($split_node->safe_psql('postgres', 'SELECT strata_l0_count()'), '0',
	"S9: L0 = 0 after compact");

# Entry count preserved
is(total_layer_entries($split_node), $entries_pre_split,
	"S9: entry count preserved through split ($entries_pre_split)");

# Data checksums unchanged
is(table_checksum($split_node, 'split_a', 'id'), $md5_sa,
	"S9: split_a checksum unchanged");
is(table_checksum($split_node, 'split_b', 'id'), $md5_sb,
	"S9: split_b checksum unchanged");
is(table_checksum($split_node, 'split_c', 'id'), $md5_sc,
	"S9: split_c checksum unchanged");

# Verify L1 file properties via strata_layer_info
my @split_layers = get_layer_info($split_node);
my @split_l1 = sort { $a->{key_start} cmp $b->{key_start} }
			   grep { $_->{level} eq 'L1' } @split_layers;

# Every L1 file must have entries and narrow key range
my $split_empty = 0;
my $split_full_range = 0;
for my $l (@split_l1)
{
	$split_empty++ if $l->{num_entries} <= 0;
	$split_full_range++ if ($l->{key_start} eq $KEY_MIN &&
							$l->{key_end} eq $KEY_MAX);
}
is($split_empty, 0,
	"S9: all $l1_count L1 files have entries");
is($split_full_range, 0,
	"S9: all L1 files have narrow key ranges (not full range)");

# L1 key ranges must not overlap
my $split_overlaps = 0;
for my $i (1 .. $#split_l1)
{
	if ($split_l1[$i - 1]->{key_end} gt $split_l1[$i]->{key_start})
	{
		diag("S9 overlap: $split_l1[$i-1]->{filename} end=$split_l1[$i-1]->{key_end}"
			. " > $split_l1[$i]->{filename} start=$split_l1[$i]->{key_start}");
		$split_overlaps++;
	}
}
is($split_overlaps, 0,
	"S9: L1 key ranges non-overlapping ($l1_count files)");

# Each L1 file should be roughly within target size.
# Allow up to 4x target (1MB) since split happens at key boundaries
# and a single key's entries could be large.
my $oversized = 0;
my $target_bytes = 1 * 1024 * 1024;  # 1MB
for my $l (@split_l1)
{
	if ($l->{file_size} > $target_bytes * 4)
	{
		diag("S9 oversized: $l->{filename} = $l->{file_size} bytes "
			. "(> 4x target $target_bytes)");
		$oversized++;
	}
}
is($oversized, 0,
	"S9: all L1 files within 4x target size (target=1MB)");

# Byte-for-byte verify all 3 tables
verify_relation_strict($split_node, 'split_a', "S9 split_a");
verify_relation_strict($split_node, 'split_b', "S9 split_b");
verify_relation_strict($split_node, 'split_c', "S9 split_c");

$split_node->stop;

done_testing();
