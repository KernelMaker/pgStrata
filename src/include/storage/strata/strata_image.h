/*-------------------------------------------------------------------------
 *
 * strata_image.h
 *	  Image layer generation for the Strata storage engine.
 *
 *	  Image layers hold one full page image per key at a single LSN.
 *	  They bound reconstruction cost: a read walks only the deltas above
 *	  the newest covering image, then applies them to the image.  Images
 *	  are derived data — regenerable from delta layers at any time — and
 *	  never gate persisted_lsn or WAL retention.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_image.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_IMAGE_H
#define STRATA_IMAGE_H

/*
 * Evaluate the image-generation trigger and, when it fires, materialize
 * image layers.  Called from the compact worker between compaction
 * cycles; never runs concurrently with compaction.
 *
 * With force, the WAL-distance gate is bypassed (the per-partition
 * trigger still applies); used by tests to generate deterministically.
 *
 * Returns the number of image layer files created (0 when the gate or
 * trigger did not fire, -1 on error).
 */
extern int	StrataImageCheckAndGenerate(bool force);

#endif							/* STRATA_IMAGE_H */
