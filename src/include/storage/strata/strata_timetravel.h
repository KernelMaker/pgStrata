/*-------------------------------------------------------------------------
 *
 * strata_timetravel.h
 *	  Per-backend Time Travel state for the Strata storage engine.
 *
 * When a connection sets strata.travel_time, the backend enters Time
 * Travel mode: all reads are served from strata layers at the target
 * LSN instead of from md.c (current state).
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_timetravel.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_TIMETRAVEL_H
#define STRATA_TIMETRAVEL_H

#include "access/transam.h"
#include "access/xlogdefs.h"
#include "utils/guc.h"
#include "utils/snapshot.h"

/*
 * Is this backend in Time Travel mode?
 *
 * Returns true when strata.travel_time is set for this connection.
 */
extern bool StrataTimeTravelActive(void);

/*
 * Get the target LSN for Time Travel reads.
 *
 * Returns the LSN corresponding to the strata.travel_time timestamp.
 * Only valid when StrataTimeTravelActive() is true.
 */
extern XLogRecPtr StrataTimeTravelLsn(void);

/*
 * Set Time Travel mode for this backend.
 *
 * Called from the strata.travel_time GUC assign hook.
 */
extern void StrataTimeTravelSet(XLogRecPtr target_lsn);

/*
 * Reset Time Travel mode (return to normal).
 */
extern void StrataTimeTravelReset(void);

/* ----------------------------------------------------------------
 *	GUC hooks for strata.travel_time
 * ----------------------------------------------------------------
 */

/*
 * Check hook: parse timestamp, resolve to LSN via ts-lsn index.
 */
extern bool strata_travel_time_check(char **newval, void **extra,
									 GucSource source);

/*
 * Assign hook: activate/deactivate Time Travel mode.
 */
extern void strata_travel_time_assign(const char *newval, void *extra);

/* ----------------------------------------------------------------
 *	Synthetic snapshot for Time Travel
 * ----------------------------------------------------------------
 */

/*
 * Get the synthetic MVCC snapshot for the current Time Travel session.
 * Only valid when StrataTimeTravelActive() is true.
 */
extern Snapshot StrataTimeTravelSnapshot(void);

/*
 * Flush local buffers used during Time Travel.
 * Called on RESET strata.travel_time to clear cached historical pages.
 */
extern void StrataTimeTravelFlushLocalBuffers(void);

#endif							/* STRATA_TIMETRAVEL_H */
