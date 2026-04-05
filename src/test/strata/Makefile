#-------------------------------------------------------------------------
#
# Makefile for src/test/strata
#
# TAP tests for the Strata versioned layer storage engine.
#
# src/test/strata/Makefile
#
#-------------------------------------------------------------------------

EXTRA_INSTALL = src/test/modules/test_strata_smgr

subdir = src/test/strata
top_builddir = ../../..
include $(top_builddir)/src/Makefile.global

check:
	$(prove_check)

installcheck:
	$(prove_installcheck)

clean distclean:
	rm -rf tmp_check
