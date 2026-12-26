#pragma once
// Extensions call the unstable v2 API through the host table. Consumers need
// no flags of their own; the package build passes the same settings.
#ifndef DUCKDB_V2_API_ALLOW_UNSTABLE
#define DUCKDB_V2_API_ALLOW_UNSTABLE 1
#endif
#ifndef CAPI2_HOST_TABLE
#define CAPI2_HOST_TABLE 1
#endif
#include "shims.h"

// Defines the loadable entrypoint for name.duckdb_extension. Each load acquires
// the host table with the upstream entrypoint macro, installs or compares it,
// and calls ExtensionMain, serialized with other loads of this shared object.
#define CAPI2_EXTENSION_ENTRYPOINT(name)                                                  \
	DUCKDB_CAPI_ENTRY_VISIBILITY void name##_init_c_api_v2(struct duckdb_v2_extension_input *input) { \
		capi2_entry(input);                                                              \
	}

void capi2_entry(struct duckdb_v2_extension_input *input);
DUCKDB_V2_ERROR capi2_register_scalar(duckdb_v2_extension_handle extension, duckdb_v2_context_handle context,
                                     const char *name, idx_t length, uintptr_t token,
                                     duckdb_v2_error_info_handle *err);
DUCKDB_V2_ERROR capi2_scalar_output(duckdb_v2_scalar_function_exec_info_handle info, uintptr_t *token,
                                   int64_t **out, idx_t *count, duckdb_v2_error_info_handle *err);
DUCKDB_V2_ERROR capi2_report(duckdb_v2_error_info_handle *err, DUCKDB_V2_ERROR error_code, const char *text, idx_t length);
