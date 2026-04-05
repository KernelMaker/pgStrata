/*-------------------------------------------------------------------------
 *
 * strata_slru_ingest.h
 *	  SLRU ingest (clog + multixact) for the Strata storage engine.
 *
 *	  Captures SLRU WAL records into versioned layers as custom delta
 *	  blobs.  Reconstruction replays deltas to rebuild SLRU pages.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/include/storage/strata/strata_slru_ingest.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef STRATA_SLRU_INGEST_H
#define STRATA_SLRU_INGEST_H

#include "postgres.h"
#include "access/xlogdefs.h"
#include "access/transam.h"

/* ----------------------------------------------------------------
 *	SLRU delta blob tags
 * ----------------------------------------------------------------
 */
#define STRATA_SLRU_TAG_CLOG_SET_COMMITTED	0x01
#define STRATA_SLRU_TAG_CLOG_SET_ABORTED	0x02
#define STRATA_SLRU_TAG_MXOFF_CREATE		0x03
#define STRATA_SLRU_TAG_MXMEM_CREATE		0x04

/* ----------------------------------------------------------------
 *	CLOG arithmetic (duplicated from clog.c; avoids upstream changes)
 * ----------------------------------------------------------------
 */

/* 2 bits per xid, 4 xids per byte */
#define STRATA_CLOG_BITS_PER_XACT		2
#define STRATA_CLOG_XACTS_PER_BYTE		4
#define STRATA_CLOG_XACTS_PER_PAGE		(BLCKSZ * STRATA_CLOG_XACTS_PER_BYTE)

/* SLRU pages per segment: SLRU_PAGES_PER_SEGMENT = 32 */
#define STRATA_SLRU_PAGES_PER_SEGMENT	32

#define StrataXidToClogPage(xid)	((xid) / STRATA_CLOG_XACTS_PER_PAGE)
#define StrataXidToClogByte(xid)	(((xid) % STRATA_CLOG_XACTS_PER_PAGE) / STRATA_CLOG_XACTS_PER_BYTE)
#define StrataXidToClogBIndex(xid)	(((xid) % STRATA_CLOG_XACTS_PER_PAGE) % STRATA_CLOG_XACTS_PER_BYTE)

#define StrataClogPageToSeg(pageno)		((pageno) / STRATA_SLRU_PAGES_PER_SEGMENT)
#define StrataClogPageToSegOff(pageno)	((pageno) % STRATA_SLRU_PAGES_PER_SEGMENT)

/* ----------------------------------------------------------------
 *	Multixact arithmetic (duplicated from multixact.c)
 * ----------------------------------------------------------------
 */

/* Offsets SLRU: 4 bytes per MultiXactId */
#define STRATA_MX_OFFSETS_PER_PAGE	(BLCKSZ / sizeof(uint32))

/* Members SLRU: each group = 4 flag bytes + 4 * sizeof(TransactionId) */
#define STRATA_MX_MEMBER_GROUP_SIZE	20
#define STRATA_MX_MEMBERS_PER_GROUP	4
#define STRATA_MX_MEMBERS_PER_PAGE	\
	((BLCKSZ / STRATA_MX_MEMBER_GROUP_SIZE) * STRATA_MX_MEMBERS_PER_GROUP)

#define StrataMxOffPage(mid)	((mid) / STRATA_MX_OFFSETS_PER_PAGE)
#define StrataMxOffEntry(mid)	((mid) % STRATA_MX_OFFSETS_PER_PAGE)

#define StrataMxMemPage(moff)	((moff) / STRATA_MX_MEMBERS_PER_PAGE)

#define StrataMxOffPageToSeg(pageno)	((pageno) / STRATA_SLRU_PAGES_PER_SEGMENT)
#define StrataMxOffPageToSegOff(pageno)	((pageno) % STRATA_SLRU_PAGES_PER_SEGMENT)
#define StrataMxMemPageToSeg(pageno)	((pageno) / STRATA_SLRU_PAGES_PER_SEGMENT)
#define StrataMxMemPageToSegOff(pageno)	((pageno) % STRATA_SLRU_PAGES_PER_SEGMENT)

/* ----------------------------------------------------------------
 *	CLOG ingest functions
 * ----------------------------------------------------------------
 */

/*
 * StrataIngestClogRecord
 *		Dispatch RM_CLOG_ID records: CLOG_ZEROPAGE, CLOG_TRUNCATE.
 */
extern void StrataIngestClogRecord(XLogRecPtr lsn, uint8 info,
								   const char *data, uint32 len);

/*
 * StrataIngestClogSetStatus
 *		Write clog bit-change deltas for XACT_COMMIT/ABORT.
 *		Groups xids by clog page, writes one delta per page.
 *
 * xid: the top-level transaction ID
 * nsubxacts: number of subxact IDs in subxacts[]
 * subxacts: array of sub-transaction IDs
 * committed: true for COMMITTED, false for ABORTED
 */
extern void StrataIngestClogSetStatus(XLogRecPtr lsn,
									  TransactionId xid,
									  int nsubxacts,
									  TransactionId *subxacts,
									  bool committed);

/* ----------------------------------------------------------------
 *	Multixact ingest functions
 * ----------------------------------------------------------------
 */

/*
 * StrataIngestMultixactRecord
 *		Dispatch RM_MULTIXACT_ID records: ZERO pages, CREATE, TRUNCATE.
 */
extern void StrataIngestMultixactRecord(XLogRecPtr lsn, uint8 info,
										const char *data, uint32 len);

/* ----------------------------------------------------------------
 *	XACT record ingest (dispatches to clog + twophase)
 * ----------------------------------------------------------------
 */

/*
 * StrataIngestXactRecord
 *		Dispatch RM_XACT_ID records: COMMIT, ABORT, PREPARE,
 *		COMMIT_PREPARED, ABORT_PREPARED.
 *
 * info: full info byte (includes XLOG_XACT_HAS_INFO flag)
 * xl_xid: transaction ID from the WAL record header
 * data/len: contiguous maindata bytes
 */
extern void StrataIngestXactRecord(XLogRecPtr lsn, uint8 info,
								   TransactionId xl_xid,
								   const char *data, uint32 len);

/* ----------------------------------------------------------------
 *	SLRU reconstruction callback
 * ----------------------------------------------------------------
 */

/*
 * StrataSlruRedoApply
 *		Reconstruction callback for SLRU delta blobs.
 *
 * Applies a single SLRU delta record to a page buffer.
 * Signature matches StrataRedoFn.
 */
extern int StrataSlruRedoApply(char *page,
							   const char *data, uint32 len,
							   XLogRecPtr lsn,
							   void *arg);

/* ----------------------------------------------------------------
 *	SLRU runtime read from layers (Time Travel)
 * ----------------------------------------------------------------
 */

/*
 * StrataSlruReadPage
 *		Read an SLRU page from strata layers at the current request LSN.
 *
 * Identifies the SLRU type from ctl->Dir, builds the appropriate
 * StrataSlruBlockKey, and calls StrataReconstructPage with
 * StrataSlruRedoApply.  Returns true on success (buffer filled).
 */
struct SlruCtlData;		/* forward declaration */
extern bool StrataSlruReadPage(struct SlruCtlData *ctl, int64 pageno,
							   char *buffer);

#endif							/* STRATA_SLRU_INGEST_H */
