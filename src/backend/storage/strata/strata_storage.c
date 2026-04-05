/*-------------------------------------------------------------------------
 *
 * strata_storage.c
 *	  File I/O abstraction for Strata layer files.
 *
 *	  Phase 1 implementation: local disk via POSIX I/O.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_storage.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <sys/stat.h>
#include <unistd.h>
#include <fcntl.h>

#include "miscadmin.h"
#include "storage/fd.h"
#include "storage/strata/strata_storage.h"

/*
 * Initialize the storage backend. Creates pg_strata/ directory structure.
 */
void
StrataStorageInit(StrataStorageBackend *backend, const char *datadir)
{
	snprintf(backend->base_path, MAXPGPATH, "%s/pg_strata", datadir);

	/* Create base directory if it doesn't exist */
	if (MakePGDirectory(backend->base_path) < 0 && errno != EEXIST)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not create directory \"%s\": %m",
						backend->base_path)));

	/* Create timelines subdirectory */
	{
		char		path[MAXPGPATH];

		snprintf(path, MAXPGPATH, "%s/timelines", backend->base_path);
		if (MakePGDirectory(path) < 0 && errno != EEXIST)
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("could not create directory \"%s\": %m", path)));
	}

	/* Create ephemeral subdirectory */
	{
		char		path[MAXPGPATH];

		snprintf(path, MAXPGPATH, "%s/ephemeral", backend->base_path);
		if (MakePGDirectory(path) < 0 && errno != EEXIST)
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("could not create directory \"%s\": %m", path)));
	}
}

/*
 * Create a timeline directory.
 */
void
StrataStorageCreateTimeline(StrataStorageBackend *backend,
							StrataTimelineId timeline_id)
{
	char		path[MAXPGPATH];

	StrataStorageTimelinePath(backend, timeline_id, path, MAXPGPATH);

	if (MakePGDirectory(path) < 0 && errno != EEXIST)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not create timeline directory \"%s\": %m",
						path)));
}

/*
 * Remove a timeline directory and all its contents.
 */
void
StrataStorageRemoveTimeline(StrataStorageBackend *backend,
							StrataTimelineId timeline_id)
{
	char		path[MAXPGPATH];

	StrataStorageTimelinePath(backend, timeline_id, path, MAXPGPATH);

	if (!rmtree(path, true))
		ereport(WARNING,
				(errmsg("could not remove timeline directory \"%s\"", path)));
}

/* ----------------------------------------------------------------
 *	Path builders
 * ----------------------------------------------------------------
 */

void
StrataStorageTimelinePath(StrataStorageBackend *backend,
						  StrataTimelineId timeline_id,
						  char *buf, size_t buflen)
{
	snprintf(buf, buflen, "%s/timelines/%llu",
			 backend->base_path,
			 (unsigned long long) timeline_id);
}

void
StrataStorageLayerPath(StrataStorageBackend *backend,
					   StrataTimelineId timeline_id,
					   const char *layer_filename,
					   char *buf, size_t buflen)
{
	snprintf(buf, buflen, "%s/timelines/%llu/%s",
			 backend->base_path,
			 (unsigned long long) timeline_id,
			 layer_filename);
}

void
StrataStorageEphemeralPath(StrataStorageBackend *backend,
						   StrataTimelineId timeline_id,
						   XLogRecPtr start_lsn,
						   char *buf, size_t buflen)
{
	snprintf(buf, buflen, "%s/ephemeral/%llu_%016llX.dat",
			 backend->base_path,
			 (unsigned long long) timeline_id,
			 (unsigned long long) start_lsn);
}

/* ----------------------------------------------------------------
 *	File I/O
 * ----------------------------------------------------------------
 */

/*
 * Read a single BLCKSZ block from a file.
 * Returns 0 on success, -1 on error.
 */
int
StrataStorageReadBlock(const char *filepath, uint32 block_num, char *buffer)
{
	int			fd;
	off_t		offset = (off_t) block_num * BLCKSZ;
	int			nbytes;

	fd = BasicOpenFile(filepath, O_RDONLY | PG_BINARY);
	if (fd < 0)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("could not open layer file \"%s\": %m", filepath)));
		return -1;
	}

	nbytes = pg_pread(fd, buffer, BLCKSZ, offset);
	close(fd);

	if (nbytes != BLCKSZ)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("could not read block %u from \"%s\": read %d bytes",
						block_num, filepath, nbytes)));
		return -1;
	}

	return 0;
}

/*
 * Read arbitrary bytes from a file.
 * Returns 0 on success, -1 on error.
 */
int
StrataStorageReadBytes(const char *filepath, uint64 offset, uint32 len,
					   char *buffer)
{
	int			fd;
	int			nbytes;

	fd = BasicOpenFile(filepath, O_RDONLY | PG_BINARY);
	if (fd < 0)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("could not open layer file \"%s\": %m", filepath)));
		return -1;
	}

	nbytes = pg_pread(fd, buffer, len, (off_t) offset);
	close(fd);

	if (nbytes != (int) len)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("could not read %u bytes at offset %llu from \"%s\"",
						len, (unsigned long long) offset, filepath)));
		return -1;
	}

	return 0;
}

/*
 * Sync (fsync) a file.
 */
void
StrataStorageSyncFile(const char *filepath)
{
	int			fd;

	fd = BasicOpenFile(filepath, O_RDONLY | PG_BINARY);
	if (fd < 0)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not open file \"%s\" for fsync: %m",
						filepath)));

	if (pg_fsync(fd) != 0)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not fsync file \"%s\": %m", filepath)));

	close(fd);
}

/*
 * Delete a file.
 */
void
StrataStorageDeleteFile(const char *filepath)
{
	if (unlink(filepath) < 0 && errno != ENOENT)
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("could not delete file \"%s\": %m", filepath)));
}

/* ----------------------------------------------------------------
 *	Layer filename encoding/decoding
 * ----------------------------------------------------------------
 */

void
StrataStorageDeltaLayerFilename(const StrataKey *key_start,
								const StrataKey *key_end,
								XLogRecPtr lsn_start,
								XLogRecPtr lsn_end,
								uint32 file_id,
								char *buf, size_t buflen)
{
	char		ks[37],
				ke[37];

	StrataKeyToHex(key_start, ks, sizeof(ks));
	StrataKeyToHex(key_end, ke, sizeof(ke));

	snprintf(buf, buflen, "%s-%s__%016llX-%016llX-%08X",
			 ks, ke,
			 (unsigned long long) lsn_start,
			 (unsigned long long) lsn_end,
			 file_id);
}

/*
 * Parse a layer filename.
 *
 * Format: <key36>-<key36>__<lsn16>-<lsn16>-<fileid8>
 *         (total: 36+1+36+2+16+1+16+1+8 = 117 chars)
 *
 * Also accepts legacy 108-char format without the file_id suffix.
 *
 * Returns true on success.
 */
bool
StrataStorageParseLayerFilename(const char *filename,
								StrataKey *key_start,
								StrataKey *key_end,
								XLogRecPtr *lsn_start,
								XLogRecPtr *lsn_end)
{
	size_t		len = strlen(filename);
	char		ks_hex[37];
	char		ke_hex[37];
	unsigned long long lsn1,
				lsn2;

	if (len != 117 && len != 108)
		return false;

	/* Extract key_start (chars 0..35) */
	memcpy(ks_hex, filename, 36);
	ks_hex[36] = '\0';
	if (!StrataKeyFromHex(ks_hex, key_start))
		return false;

	/* Check separator '-' at position 36 */
	if (filename[36] != '-')
		return false;

	/* Extract key_end (chars 37..72) */
	memcpy(ke_hex, &filename[37], 36);
	ke_hex[36] = '\0';
	if (!StrataKeyFromHex(ke_hex, key_end))
		return false;

	/* Check separator '__' at positions 73-74 */
	if (filename[73] != '_' || filename[74] != '_')
		return false;

	/* Delta layer: two LSNs separated by '-' */
	if (filename[91] != '-')
		return false;
	if (sscanf(&filename[75], "%16llX", &lsn1) != 1)
		return false;
	if (sscanf(&filename[92], "%16llX", &lsn2) != 1)
		return false;
	*lsn_start = (XLogRecPtr) lsn1;
	*lsn_end = (XLogRecPtr) lsn2;

	/* Validate file_id suffix if present (117-char format) */
	if (len == 117)
	{
		unsigned int fid;

		if (filename[108] != '-')
			return false;
		if (sscanf(&filename[109], "%8X", &fid) != 1)
			return false;
	}

	return true;
}
