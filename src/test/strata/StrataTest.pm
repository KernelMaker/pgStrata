# Copyright (c) 2026, pgStrata Contributors
#
# Shared helpers for the strata TAP tests.

package StrataTest;

use strict;
use warnings FATAL => 'all';
use Time::HiRes qw(usleep);
use Exporter 'import';

our @EXPORT_OK = qw(start_after_crash);

# Start a node again after $node->kill9.
#
# SIGKILL takes down the postmaster instantly, but its children only
# notice the postmaster's death asynchronously and can stay attached to
# the old shared memory segment for a moment.  A new postmaster started
# in that window refuses to run ("pre-existing shared memory block is
# still in use" / stale postmaster.pid), which makes an immediate
# kill9 -> start sequence inherently racy.  Retry briefly until the old
# segment is released.
sub start_after_crash
{
	my ($node) = @_;

	foreach my $attempt (1 .. 100)
	{
		return if $node->start(fail_ok => 1);
		usleep(100_000);    # 100ms
	}
	die "server failed to start within 10s of a crash";
}

1;
