/*-------------------------------------------------------------------------
 *
 * strata_flush_worker.h
 *	  Background flush worker for the Strata storage engine.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_flush_worker.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_FLUSH_WORKER_H
#define STRATA_FLUSH_WORKER_H

#include "postgres.h"

/*
 * Register the flush background worker with the postmaster.
 */
extern void StrataFlushWorkerRegister(void);

/*
 * Entry point for the flush worker process.
 */
extern void StrataFlushWorkerMain(Datum main_arg);

#endif							/* STRATA_FLUSH_WORKER_H */
