/*-------------------------------------------------------------------------
 *
 * strata_meta_ingest.h
 *	  Metadata ingest for the Strata storage engine.
 *
 *	  Captures checkpoint, relmapper, database directory, relation
 *	  directory, two-phase commit, and replication origin WAL records
 *	  into versioned layers.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_meta_ingest.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_META_INGEST_H
#define STRATA_META_INGEST_H

#include "postgres.h"
#include "access/xlogdefs.h"
#include "access/transam.h"
#include "storage/strata/strata_memtable.h"

/* ----------------------------------------------------------------
 *	Directory delta blob tags
 * ----------------------------------------------------------------
 */
#define STRATA_DIR_TAG_ADD		0x01
#define STRATA_DIR_TAG_REMOVE	0x02

/* ----------------------------------------------------------------
 *	Checkpoint / control file ingest
 * ----------------------------------------------------------------
 */

/*
 * StrataIngestXlogRecord
 *		Dispatch RM_XLOG_ID records: XLOG_CHECKPOINT_ONLINE/SHUTDOWN.
 *		Stores full CheckPoint struct as image at StrataCheckpointKey.
 */
extern void StrataIngestXlogRecord(XLogRecPtr lsn, uint8 info,
								   const char *data, uint32 len);

/* ----------------------------------------------------------------
 *	Relmapper ingest
 * ----------------------------------------------------------------
 */

/*
 * StrataIngestRelmapRecord
 *		Dispatch RM_RELMAP_ID / RELMAP_UPDATE.
 *		Stores full relmap file image at StrataRelMapKey(spc, db).
 */
extern void StrataIngestRelmapRecord(XLogRecPtr lsn, uint8 info,
									 const char *data, uint32 len);

/* ----------------------------------------------------------------
 *	Database directory ingest
 * ----------------------------------------------------------------
 */

/*
 * StrataIngestDbaseRecord
 *		Dispatch RM_DBASE_ID records: CREATE_WAL_LOG, CREATE_FILE_COPY, DROP.
 *		Writes append-only deltas to StrataDbDirKey.
 */
extern void StrataIngestDbaseRecord(XLogRecPtr lsn, uint8 info,
									const char *data, uint32 len);

/* ----------------------------------------------------------------
 *	Relation directory ingest
 * ----------------------------------------------------------------
 */

/*
 * StrataIngestRelDirDelta
 *		Write a single relation directory delta.
 *		Called from SMGR_CREATE handler with layer lock held.
 *
 * tag: STRATA_DIR_TAG_ADD or STRATA_DIR_TAG_REMOVE
 */
extern void StrataIngestRelDirDelta(StrataMemTable *layer,
									XLogRecPtr lsn,
									Oid spc, Oid db, Oid rel,
									ForkNumber forknum,
									uint8 tag);

/* ----------------------------------------------------------------
 *	Two-phase commit ingest
 * ----------------------------------------------------------------
 */

/*
 * StrataIngestTwoPhasePrepare
 *		Store prepared transaction state as image + directory delta.
 */
extern void StrataIngestTwoPhasePrepare(XLogRecPtr lsn,
										TransactionId xid,
										const char *data, uint32 len);

/*
 * StrataIngestTwoPhaseRemove
 *		Write REMOVE delta to StrataTwoPhaseDirKey.
 */
extern void StrataIngestTwoPhaseRemove(XLogRecPtr lsn,
									   TransactionId xid);

/* ----------------------------------------------------------------
 *	Replication origin ingest
 * ----------------------------------------------------------------
 */

/*
 * StrataIngestReploriginRecord
 *		Dispatch RM_REPLORIGIN_ID records: SET, DROP.
 */
extern void StrataIngestReploriginRecord(XLogRecPtr lsn, uint8 info,
										 const char *data, uint32 len);

/* ----------------------------------------------------------------
 *	First-startup disk seeding (relmaps, SLRU, catalog pages)
 * ----------------------------------------------------------------
 */
extern void StrataIngestSeedFromDisk(void);

/* ----------------------------------------------------------------
 *	Metadata runtime reads from layers (Time Travel)
 * ----------------------------------------------------------------
 */

/*
 * StrataReadCheckpointAtLsn
 *		Reconstruct the CheckPoint struct from layers at the given LSN.
 *		Returns true on success (checkpoint_out filled).
 */
struct CheckPoint;		/* forward declaration */
extern bool StrataReadCheckpointAtLsn(XLogRecPtr lsn,
									   struct CheckPoint *checkpoint_out);

/*
 * StrataReadRelMapAtLsn
 *		Reconstruct a relmap file from layers at the given LSN.
 *		Returns true on success (buffer filled, up to buflen bytes).
 */
extern bool StrataReadRelMapAtLsn(XLogRecPtr lsn,
								   Oid spcOid, Oid dbOid,
								   char *buffer, uint32 buflen);

#endif							/* STRATA_META_INGEST_H */
