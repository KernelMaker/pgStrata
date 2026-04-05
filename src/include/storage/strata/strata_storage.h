/*-------------------------------------------------------------------------
 *
 * strata_storage.h
 *	  File I/O abstraction for Strata layer files.
 *
 *	  Phase 1: local disk via PostgreSQL VFD (fd.c).
 *	  The interface is designed to be pluggable for future S3 backends.
 *
 *	  Directory layout:
 *	    pg_strata/
 *	      timelines/<timeline_id>/
 *	        <layer files>
 *	      ephemeral/
 *	        <timeline_id>_<start_lsn>.dat
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_storage.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_STORAGE_H
#define STRATA_STORAGE_H

#include "storage/strata/strata_types.h"
#include "storage/strata/strata_key.h"

/*
 * Storage backend context.
 */
typedef struct StrataStorageBackend
{
	char		base_path[MAXPGPATH];	/* pg_strata/ under PGDATA */
} StrataStorageBackend;

/*
 * Initialize the storage backend. Creates base directories if needed.
 */
extern void StrataStorageInit(StrataStorageBackend *backend,
							  const char *datadir);

/*
 * Timeline directory management.
 */
extern void StrataStorageCreateTimeline(StrataStorageBackend *backend,
										StrataTimelineId timeline_id);
extern void StrataStorageRemoveTimeline(StrataStorageBackend *backend,
										StrataTimelineId timeline_id);

/*
 * Build the full path for a timeline directory.
 */
extern void StrataStorageTimelinePath(StrataStorageBackend *backend,
									  StrataTimelineId timeline_id,
									  char *buf, size_t buflen);

/*
 * Build the full path for a layer file within a timeline.
 */
extern void StrataStorageLayerPath(StrataStorageBackend *backend,
								   StrataTimelineId timeline_id,
								   const char *layer_filename,
								   char *buf, size_t buflen);

/*
 * Build the full path for an ephemeral file.
 */
extern void StrataStorageEphemeralPath(StrataStorageBackend *backend,
									   StrataTimelineId timeline_id,
									   XLogRecPtr start_lsn,
									   char *buf, size_t buflen);

/*
 * Read a single BLCKSZ block from a layer file.
 */
extern int	StrataStorageReadBlock(const char *filepath,
								   uint32 block_num,
								   char *buffer);

/*
 * Read arbitrary bytes from a layer file.
 */
extern int	StrataStorageReadBytes(const char *filepath,
								   uint64 offset, uint32 len,
								   char *buffer);

/*
 * Sync (fsync) a file.
 */
extern void StrataStorageSyncFile(const char *filepath);

/*
 * Delete a layer file.
 */
extern void StrataStorageDeleteFile(const char *filepath);

/*
 * Layer filename encoding/decoding.
 *
 * Delta layer: "<key_start_hex>-<key_end_hex>__<lsn_start_hex>-<lsn_end_hex>"
 *
 * All on-disk layers are delta layers. If image layers are needed in the
 * future, add StrataStorageImageLayerFilename() and a single-LSN filename
 * format ("<key_start_hex>-<key_end_hex>__<lsn_hex>", 91 chars).
 */
extern void StrataStorageDeltaLayerFilename(const StrataKey *key_start,
											const StrataKey *key_end,
											XLogRecPtr lsn_start,
											XLogRecPtr lsn_end,
											uint32 file_id,
											char *buf, size_t buflen);

/*
 * Parse a layer filename and extract key range and LSN range.
 *
 * Returns true on success, false if the filename is not a valid layer name.
 */
extern bool StrataStorageParseLayerFilename(const char *filename,
											StrataKey *key_start,
											StrataKey *key_end,
											XLogRecPtr *lsn_start,
											XLogRecPtr *lsn_end);

#endif							/* STRATA_STORAGE_H */
