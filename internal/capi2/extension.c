//go:build duckdb_capi2_extension

#include <stdatomic.h>
#include <stdio.h>
#include <string.h>
#include "extension.h"

extern void goDuckDBCAPI2Load(duckdb_v2_extension_handle, duckdb_v2_context_handle, duckdb_v2_error_info_handle *);
extern void goDuckDBCAPI2Scalar(duckdb_v2_scalar_function_exec_info_handle, duckdb_v2_context_handle, duckdb_v2_error_info_handle *);
extern void goDuckDBCAPI2Delete(uintptr_t);

// The consumer's upstream entrypoint copies into a serialized load candidate.
// Only the first successful acquisition installs the table read by the shims.
duckdb_ext_api_v2 duckdb_ext_api = {0};
static atomic_bool installed = false;

// Reject a different host using that host's accessors, not the installed table.
#define duckdb_ext_api (*table)
static void capi2_reject_host(const duckdb_ext_api_v2 *table, duckdb_v2_error_info_handle *err) {
	const char message[] = "capi2: a distinct DuckDB host is unsupported";
	const duckdb_v2_str text = {message, sizeof(message) - 1};
	DUCKDB_V2_ERROR code = duckdb_v2_error_info_set_code(*err, DUCKDB_V2_ERROR_INPUT_INVALID);
	if (code == DUCKDB_V2_ERROR_NONE) code = duckdb_v2_error_info_set_text(*err, &text);
	if (code != DUCKDB_V2_ERROR_NONE) fprintf(stderr, "capi2: reporting host mismatch failed (%d)\n", code);
}
#undef duckdb_ext_api

void capi2_load(const duckdb_ext_api_v2 *table, duckdb_v2_extension_handle extension,
                duckdb_v2_context_handle context, duckdb_v2_error_info_handle *err) {
	if (!atomic_load(&installed)) {
		duckdb_ext_api = *table;
		atomic_store(&installed, true);
	} else if (memcmp(&duckdb_ext_api, table, sizeof(*table)) != 0) {
		capi2_reject_host(table, err);
		return;
	}
	goDuckDBCAPI2Load(extension, context, err);
}

DUCKDB_CAPI_ENTRY_VISIBILITY int capi2_host_ready(void) { return atomic_load(&installed); }

static void capi2_delete(void *data) { goDuckDBCAPI2Delete((uintptr_t)data); }

DUCKDB_V2_ERROR capi2_register_scalar(duckdb_v2_extension_handle extension, duckdb_v2_context_handle context,
                                     const char *name, idx_t length, uintptr_t token,
                                     duckdb_v2_error_info_handle *err) {
	duckdb_v2_factory_handle factory;
	duckdb_v2_scalar_function_handle function = NULL;
	duckdb_v2_logical_type_handle type = NULL;
	duckdb_v2_function_signature_handle signature;
	const duckdb_v2_identifier_t view = {name, length};
	duckdb_v2_opaque data = {(void *)token, capi2_delete, NULL};
	DUCKDB_V2_ERROR code = duckdb_v2_context_get_factory(context, &factory, err);
	if (code == DUCKDB_V2_ERROR_NONE) code = duckdb_v2_scalar_function_create(factory, &function, err);
	if (code == DUCKDB_V2_ERROR_NONE) code = duckdb_v2_scalar_function_set_user_data(function, &data, err);
	bool transferred = code == DUCKDB_V2_ERROR_NONE;
	if (code == DUCKDB_V2_ERROR_NONE) code = duckdb_v2_scalar_function_set_name(function, &view, err);
	if (code == DUCKDB_V2_ERROR_NONE) code = duckdb_v2_factory_create_type_from_id(factory, DUCKDB_V2_LOGICAL_TYPE_ID_BIGINT, NULL, NULL, 0, &type, err);
	if (code == DUCKDB_V2_ERROR_NONE) code = duckdb_v2_scalar_function_get_signature(function, &signature, err);
	if (code == DUCKDB_V2_ERROR_NONE) code = duckdb_v2_function_signature_set_return_type(signature, type, err);
	if (code == DUCKDB_V2_ERROR_NONE) code = duckdb_v2_scalar_function_set_property(function, DUCKDB_V2_FUNCTION_PROPERTY_STABILITY, DUCKDB_V2_FUNCTION_PROPERTY_STABILITY_VOLATILE, err);
	if (code == DUCKDB_V2_ERROR_NONE) code = duckdb_v2_scalar_function_set_exec_callback(function, goDuckDBCAPI2Scalar, err);
	if (code == DUCKDB_V2_ERROR_NONE) code = duckdb_v2_extension_register_scalar_function(extension, function, err);
	DUCKDB_V2_ERROR cleanup = duckdb_v2_logical_type_destroy(&type);
	if (code == DUCKDB_V2_ERROR_NONE) code = cleanup;
	cleanup = duckdb_v2_scalar_function_destroy(&function);
	if (code == DUCKDB_V2_ERROR_NONE) code = cleanup;
	// At this pin the setter takes ownership without clearing the input struct.
	if (!transferred) capi2_delete(data.ptr);
	return code;
}

DUCKDB_V2_ERROR capi2_scalar_output(duckdb_v2_scalar_function_exec_info_handle info, uintptr_t *token,
                                   int64_t **out, idx_t *count, duckdb_v2_error_info_handle *err) {
	void *data;
	duckdb_v2_vector_handle vector;
	DUCKDB_V2_ERROR code = duckdb_v2_scalar_function_exec_get_user_data(info, &data, err);
	if (code != DUCKDB_V2_ERROR_NONE) return code;
	*token = (uintptr_t)data;
	code = duckdb_v2_scalar_function_exec_get_row_count(info, count, err);
	if (code != DUCKDB_V2_ERROR_NONE) return code;
	code = duckdb_v2_scalar_function_exec_get_result(info, &vector, err);
	if (code != DUCKDB_V2_ERROR_NONE) return code;
	return duckdb_v2_vector_get_data_mutable(vector, (void **)out, err);
}

DUCKDB_V2_ERROR capi2_report(duckdb_v2_error_info_handle *err, const char *text, idx_t length) {
	const duckdb_v2_str view = {text, length};
	DUCKDB_V2_ERROR code = duckdb_v2_error_info_set_code(*err, DUCKDB_V2_ERROR_INPUT_INVALID);
	if (code != DUCKDB_V2_ERROR_NONE) return code;
	return duckdb_v2_error_info_set_text(*err, &view);
}
