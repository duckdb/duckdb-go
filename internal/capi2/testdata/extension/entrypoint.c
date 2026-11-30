//go:build duckdb_capi2_extension

#include <stdatomic.h>
#define DUCKDB_V2_API_ALLOW_UNSTABLE 1
#define CAPI2_HOST_TABLE 1
#define DUCKDB_EXTENSION_NAME capi2_bridge
#include "../../extension.h"

static atomic_flag loading = ATOMIC_FLAG_INIT;
static void capi2_bridge_init_c_api_v2(struct duckdb_v2_extension_input *input);

// One stable host per shared object. Serialize acquisition and registration,
// while existing callbacks continue reading the immutable installed table.
DUCKDB_CAPI_ENTRY_VISIBILITY void capi2demo_init_c_api_v2(struct duckdb_v2_extension_input *input) {
	while (atomic_flag_test_and_set(&loading)) {}
	capi2_bridge_init_c_api_v2(input);
	atomic_flag_clear(&loading);
}

// Keep upstream acquisition, but make its candidate and bridge private so a
// renamed extension cannot bypass serialization through another entrypoint.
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
