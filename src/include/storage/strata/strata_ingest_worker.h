/*-------------------------------------------------------------------------
 *
 * strata_ingest_worker.h
 *	  Background WAL ingest worker for the Strata storage engine.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_ingest_worker.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_INGEST_WORKER_H
#define STRATA_INGEST_WORKER_H

#include "postgres.h"

/*
 * Register the ingest background worker with the postmaster.
 */
extern void StrataIngestWorkerRegister(void);

/*
 * Entry point for the ingest worker process.
 */
extern void StrataIngestWorkerMain(Datum main_arg);

/*
 * Wake the ingest worker (called after WAL flush in xlog.c).
 */
extern void StrataIngestWakeup(void);

#endif							/* STRATA_INGEST_WORKER_H */
