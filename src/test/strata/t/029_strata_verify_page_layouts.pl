# Copyright (c) 2026, pgStrata Contributors
#
# Read verification must only compare page layouts whose non-WAL
# changes it knows how to mask.  Index AMs other than nbtree set
# hint-style bits without WAL in their own special-space layouts, and a
# sequence page never matches its WAL record by design (nextval logs
# values ahead of the ones it writes to the page).  Such pages must be
# skipped, not reported as divergence.
#
# The node runs without data checksums and without wal_log_hints, so
# hint-style changes are not turned into full-page images that would
# hide the problem.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('verify_layouts');
$node->init(no_data_checksums => 1);
$node->append_conf('postgresql.conf', <<EOF2);
strata_enabled = on
strata_verify_reads = error
io_method = sync
wal_log_hints = off
full_page_writes = on
autovacuum = off
EOF2
$node->start;
$node->safe_psql('postgres', 'CREATE EXTENSION test_strata_smgr');

# GiST: a leaf whose newest WAL record is a full-page image, then an
# index scan that marks dead items and sets F_HAS_GARBAGE without WAL.
$node->safe_psql('postgres', <<'EOF2');
CREATE TABLE gist_t (id int, p point);
INSERT INTO gist_t SELECT i, point(i, i) FROM generate_series(1, 3000) i;
CREATE INDEX gist_t_idx ON gist_t USING gist (p) WITH (fillfactor = 50);
CHECKPOINT;
INSERT INTO gist_t VALUES (1, point(1, 1));
DELETE FROM gist_t WHERE id <= 800;
EOF2
$node->safe_psql('postgres', <<'EOF2');
SET enable_seqscan = off;
SET enable_bitmapscan = off;
SELECT count(*) FROM gist_t WHERE p <@ box '((0,0),(1000,1000))';
EOF2

# Sequence: advance it a few times so the page has WAL history.
$node->safe_psql('postgres', <<'EOF2');
CREATE SEQUENCE seq_t;
SELECT nextval('seq_t') FROM generate_series(1, 50);
EOF2

$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');
$node->safe_psql('postgres', 'CHECKPOINT');

# Control: the scan did set F_HAS_GARBAGE (0x10) in some leaf's flags,
# which live at offset 8188 of the 16-byte GiST special space.  The
# checkpoint has written the dirtied buffers, so the file shows them.
my $garbage_pages = $node->safe_psql('postgres', <<'EOF2');
SELECT count(*)
FROM generate_series(0, pg_relation_size('gist_t_idx') / 8192 - 1) b,
     LATERAL pg_read_binary_file(pg_relation_filepath('gist_t_idx'),
                                 b * 8192, 8192) d
WHERE (get_byte(d, 8188) & 16) <> 0;
EOF2
cmp_ok($garbage_pages, '>', 0, 'index scan left garbage flags on GiST leaves');

# Cold reads: every page comes from disk and is verified.
$node->restart;
$node->safe_psql('postgres', 'SELECT strata_wal_catch_up()');

my ($ret, $out, $err) = $node->psql('postgres', <<'EOF2');
SET enable_seqscan = off;
SET enable_bitmapscan = off;
SELECT count(*) FROM gist_t WHERE p <@ box '((0,0),(1000,1000))';
EOF2
is($ret, 0, 'cold GiST index scan verifies cleanly') or diag($err);
is($out, '200', 'GiST scan result is correct');

($ret, $out, $err) = $node->psql('postgres', 'SELECT last_value FROM seq_t');
is($ret, 0, 'cold sequence read verifies cleanly') or diag($err);
is($out, '50', 'sequence value is correct');

($ret, $out, $err) = $node->psql('postgres', "SELECT nextval('seq_t')");
is($ret, 0, 'nextval after cold read works') or diag($err);
is($out, '51', 'nextval continues from the persisted value');

$node->stop;

done_testing();
