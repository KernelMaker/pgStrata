/*-------------------------------------------------------------------------
 *
 * strata_verify.h
 *	  Read verification: cross-check md.c pages against strata layer
 *	  reconstruction.
 *
 *	  Normal-mode reads are served by md.c; the layer store must be able
 *	  to reproduce every page it claims to cover.  Verification makes
 *	  that contract explicit: after a page is read from md, reconstruct
 *	  the same page at its pd_lsn from layers and compare, ignoring the
 *	  fields that are legitimately not WAL-reproducible (hint bits).
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_verify.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_VERIFY_H
#define STRATA_VERIFY_H

#include "storage/bufmgr.h"

/* Values for the strata_verify_reads GUC */
typedef enum StrataVerifyMode
{
	STRATA_VERIFY_OFF = 0,			/* no verification */
	STRATA_VERIFY_WARN,				/* log mismatches as WARNING */
	STRATA_VERIFY_ERROR				/* raise ERROR on mismatch */
} StrataVerifyMode;

/* GUC variables */
extern int	strata_verify_reads;
extern double strata_verify_sample;

/*
 * Verify the buffers just read by a ReadBuffersOperation.
 * Called from WaitReadBuffers once all buffers are valid and pinned.
 */
extern void StrataVerifyReadBuffers(struct ReadBuffersOperation *operation);

/*
 * Verify a single page image against layer reconstruction.
 * page is the md-served content of (rlocator, forknum, blkno).
 * Returns true if the page verifies (or is not verifiable and was
 * skipped); on mismatch, reports per strata_verify_reads and returns
 * false (in WARN mode).
 */
extern bool StrataVerifyPage(RelFileLocator rlocator, ForkNumber forknum,
							 BlockNumber blkno, const char *page);

#endif							/* STRATA_VERIFY_H */
