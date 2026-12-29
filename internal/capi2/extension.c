//go:build duckdb_capi2_extension

// Names the private bridge expanded from the upstream entrypoint macro below.
#define DUCKDB_EXTENSION_NAME capi2_bridge
#include <stdio.h>
#include <string.h>
#include "extension.h"
#ifdef _WIN32
#include <windows.h>
#else
#include <pthread.h>
#endif

extern void goDuckDBCAPI2Load(duckdb_v2_extension_handle, duckdb_v2_context_handle, duckdb_v2_error_info_handle *);
extern void goDuckDBCAPI2Scalar(duckdb_v2_scalar_function_exec_info_handle, duckdb_v2_context_handle, duckdb_v2_error_info_handle *);
extern void goDuckDBCAPI2Delete(uintptr_t);

// The table read by the shims. Only the first load installs it, so callbacks
// never observe a change. Both variables are written only under the load lock.
duckdb_ext_api_v2 duckdb_ext_api = {0};
static bool installed = false;

// Report through a given host table, so a distinct host is rejected using its
// own accessors rather than the installed ones.
#define duckdb_ext_api (*table)
static DUCKDB_V2_ERROR capi2_report_to(const duckdb_ext_api_v2 *table, duckdb_v2_error_info_handle *err,
                                       DUCKDB_V2_ERROR error_code, const char *text, idx_t length) {
	const duckdb_v2_str view = {text, length};
	DUCKDB_V2_ERROR code = duckdb_v2_error_info_set_code(*err, error_code);
	if (code != DUCKDB_V2_ERROR_NONE) return code;
	return duckdb_v2_error_info_set_text(*err, &view);
}
#undef duckdb_ext_api

DUCKDB_V2_ERROR capi2_report(duckdb_v2_error_info_handle *err, DUCKDB_V2_ERROR error_code, const char *text, idx_t length) {
	return capi2_report_to(&duckdb_ext_api, err, error_code, text, length);
}

// Installs the first host's copied table and compares later ones with it,
// rather than overwriting the table that live callbacks read.
static void capi2_load(const duckdb_ext_api_v2 *table, duckdb_v2_extension_handle extension,
                       duckdb_v2_context_handle context, duckdb_v2_error_info_handle *err) {
	if (!installed) {
		duckdb_ext_api = *table;
		installed = true;
	} else if (memcmp(&duckdb_ext_api, table, sizeof(*table)) != 0) {
		const char message[] = "capi2: a distinct DuckDB host is unsupported";
		DUCKDB_V2_ERROR code = capi2_report_to(table, err, DUCKDB_V2_ERROR_INPUT_INVALID, message, sizeof(message) - 1);
		if (code != DUCKDB_V2_ERROR_NONE) fprintf(stderr, "capi2: reporting host mismatch failed (%d)\n", code);
		return;
	}
	goDuckDBCAPI2Load(extension, context, err);
}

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

// Keep upstream API acquisition, but expand it as a private bridge that copies
// each host's table into a candidate for capi2_load. Its name is not a loadable
// entrypoint, so renaming the extension file cannot bypass the load lock.
#undef DUCKDB_EXTENSION_GLOBAL
#define DUCKDB_EXTENSION_GLOBAL static duckdb_ext_api_v2 duckdb_ext_api = {0};
#undef DUCKDB_CAPI_ENTRY_VISIBILITY
#define DUCKDB_CAPI_ENTRY_VISIBILITY static
#undef DUCKDB_EXTENSION_API
#define DUCKDB_EXTENSION_API
#define duckdb_ext_api capi2_candidate_api
DUCKDB_EXTENSION_ENTRYPOINT(duckdb_v2_extension_handle extension, duckdb_v2_context_handle context,
                            duckdb_v2_error_info_handle *err) {
	capi2_load(&capi2_candidate_api, extension, context, err);
}
#undef duckdb_ext_api

// Loads block, rather than spin, while another load runs Go initialization.
// Callbacks take no lock and keep reading the installed table.
#ifdef _WIN32
static SRWLOCK loading = SRWLOCK_INIT;
static void lock_loads(void) { AcquireSRWLockExclusive(&loading); }
static void unlock_loads(void) { ReleaseSRWLockExclusive(&loading); }
#else
static pthread_mutex_t loading = PTHREAD_MUTEX_INITIALIZER;
static void lock_loads(void) { pthread_mutex_lock(&loading); }
static void unlock_loads(void) { pthread_mutex_unlock(&loading); }
#endif

void capi2_entry(struct duckdb_v2_extension_input *input) {
	lock_loads();
	capi2_bridge_init_c_api_v2(input);
	unlock_loads();
}
