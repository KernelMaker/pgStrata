/* src/test/modules/test_strata/test_strata--1.0.sql */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION test_strata" to load this file. \quit

-- Test StrataKey encoding, comparison, and helpers
CREATE FUNCTION test_strata_key()
	RETURNS pg_catalog.void STRICT
	AS 'MODULE_PATHNAME' LANGUAGE C;

-- Test blob encoding/decoding
CREATE FUNCTION test_strata_blob()
	RETURNS pg_catalog.void STRICT
	AS 'MODULE_PATHNAME' LANGUAGE C;

-- Test on-disk B-tree build and search
CREATE FUNCTION test_strata_file_index()
	RETURNS pg_catalog.void STRICT
	AS 'MODULE_PATHNAME' LANGUAGE C;

-- Test delta layer write and read
CREATE FUNCTION test_strata_delta_layer()
	RETURNS pg_catalog.void STRICT
	AS 'MODULE_PATHNAME' LANGUAGE C;

-- Test delta layer multi-version collection (issue #7/#12)
CREATE FUNCTION test_strata_delta_collect()
	RETURNS pg_catalog.void STRICT
	AS 'MODULE_PATHNAME' LANGUAGE C;

-- Test key range edge cases (issues #3/#5/#6)
CREATE FUNCTION test_strata_key_ranges()
	RETURNS pg_catalog.void STRICT
	AS 'MODULE_PATHNAME' LANGUAGE C;

-- Test BlobRef encoding limits (issue #2)
CREATE FUNCTION test_strata_blobref()
	RETURNS pg_catalog.void STRICT
	AS 'MODULE_PATHNAME' LANGUAGE C;
