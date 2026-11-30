#pragma once
#include "shims.h"

// Call only after upstream API acquisition succeeds, with loads serialized.
void capi2_load(const duckdb_ext_api_v2 *table, duckdb_v2_extension_handle extension,
                duckdb_v2_context_handle context, duckdb_v2_error_info_handle *err);
int capi2_host_ready(void);
DUCKDB_V2_ERROR capi2_register_scalar(duckdb_v2_extension_handle extension, duckdb_v2_context_handle context,
                                     const char *name, idx_t length, uintptr_t token,
                                     duckdb_v2_error_info_handle *err);
DUCKDB_V2_ERROR capi2_scalar_output(duckdb_v2_scalar_function_exec_info_handle info, uintptr_t *token,
                                   int64_t **out, idx_t *count, duckdb_v2_error_info_handle *err);
DUCKDB_V2_ERROR capi2_report(duckdb_v2_error_info_handle *err, const char *text, idx_t length);
