#-------------------------------------------------------------------------
#
# Makefile--
#    Makefile for storage/strata
#
# IDENTIFICATION
#    src/backend/storage/strata/Makefile
#
#-------------------------------------------------------------------------

subdir = src/backend/storage/strata
top_builddir = ../../../..
include $(top_builddir)/src/Makefile.global

OBJS = \
	strata_blob.o \
	strata_compact.o \
	strata_compact_worker.o \
	strata_delta_layer.o \
	strata_file_index.o \
	strata_flush.o \
	strata_flush_worker.o \
	strata_global.o \
	strata_image.o \
	strata_ingest_worker.o \
	strata_memtable.o \
	strata_key.o \
	strata_filemap.o \
	strata_meta_ingest.o \
	strata_reconstruct.o \
	strata_redo.o \
	strata_relsize.o \
	strata_slru_ingest.o \
	strata_smgr.o \
	strata_status.o \
	strata_storage.o \
	strata_snapshot.o \
	strata_timetravel.o \
	strata_tslsn.o \
	strata_verify.o \
	strata_walingest.o \
	strata_walingest_common.o

include $(top_srcdir)/src/backend/common.mk
