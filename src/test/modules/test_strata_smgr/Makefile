# src/test/modules/test_strata_smgr/Makefile

MODULE_big = test_strata_smgr
OBJS = test_strata_smgr.o

EXTENSION = test_strata_smgr
DATA = test_strata_smgr--1.0.sql
REGRESS = test_strata_smgr
REGRESS_OPTS = --temp-config $(top_srcdir)/src/test/modules/test_strata_smgr/test_strata_smgr.conf

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = src/test/modules/test_strata_smgr
top_builddir = ../../../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif
