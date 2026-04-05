/*-------------------------------------------------------------------------
 *
 * strata_compact_worker.h
 *	  Background compaction worker for the Strata storage engine.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_compact_worker.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_COMPACT_WORKER_H
#define STRATA_COMPACT_WORKER_H

#include "postgres.h"

/*
 * Register the compact background worker with the postmaster.
 */
extern void StrataCompactWorkerRegister(void);

/*
 * Entry point for the compact worker process.
 */
extern void StrataCompactWorkerMain(Datum main_arg);

#endif							/* STRATA_COMPACT_WORKER_H */
