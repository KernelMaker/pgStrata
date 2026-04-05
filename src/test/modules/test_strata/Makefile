# src/test/modules/test_strata/Makefile

MODULE_big = test_strata
OBJS = \
	$(WIN32RES) \
	test_strata.o
PGFILEDESC = "test_strata - test code for Strata layer store library"

EXTENSION = test_strata
DATA = test_strata--1.0.sql

REGRESS = test_strata

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = src/test/modules/test_strata
top_builddir = ../../../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif
