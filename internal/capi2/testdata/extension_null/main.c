#include <stdint.h>
#include <stdio.h>
#include <string.h>
#define DUCKDB_BUILD_STATIC_EXTENSION
#include "duckdb_extension_v2.h"
#ifdef _WIN32
#include <windows.h>
#define OPEN(path) LoadLibraryA(path)
#define SYMBOL(handle, name) GetProcAddress(handle, name)
#else
#include <dlfcn.h>
#define OPEN(path) dlopen(path, RTLD_NOW | RTLD_LOCAL)
#define SYMBOL(handle, name) dlsym(handle, name)
#endif

static int calls;
static const void *refuse(duckdb_v2_extension_handle extension, const char *version) {
	(void)extension;
	(void)version;
	calls++;
	return NULL;
}

static duckdb_ext_api_v2 table;
static int rejected;
static const void *provide(duckdb_v2_extension_handle extension, const char *version) {
	(void)extension;
	(void)version;
	return &table;
}
static DUCKDB_V2_ERROR set_code(duckdb_v2_error_info_handle err, DUCKDB_V2_ERROR code) {
	if (err != (void *)(uintptr_t)1 || code != DUCKDB_V2_ERROR_INPUT_INVALID) return DUCKDB_V2_ERROR_INPUT_INVALID;
	rejected++;
	return DUCKDB_V2_ERROR_NONE;
}
static DUCKDB_V2_ERROR set_text(duckdb_v2_error_info_handle err, const duckdb_v2_str *text) {
	const char message[] = "capi2: a distinct DuckDB host is unsupported";
	if (err != (void *)(uintptr_t)1 || text->len != sizeof(message) - 1 ||
	    memcmp(text->ptr, message, text->len) != 0) return DUCKDB_V2_ERROR_INPUT_INVALID;
	rejected++;
	return DUCKDB_V2_ERROR_NONE;
}

int main(int argc, char **argv) {
	if (argc != 2) return 1;
	void *library = (void *)OPEN(argv[1]);
	if (!library) return 2;
	void (*entry)(struct duckdb_v2_extension_input *) = (void (*)(struct duckdb_v2_extension_input *))SYMBOL(library, "capi2demo_init_c_api_v2");
	int (*ready)(void) = (int (*)(void))SYMBOL(library, "capi2_host_ready");
	if (!entry || !ready || ready()) return 3;
	if (SYMBOL(library, "capi2_bridge_init_c_api_v2") || SYMBOL(library, "capi2_candidate_api") ||
	    SYMBOL(library, "duckdb_ext_api")) return 5;
	// Unusable borrowed fields make any access after get_api failure fatal.
	struct duckdb_v2_extension_input input = {refuse, (void *)(uintptr_t)1, (void *)(uintptr_t)1, (void *)(uintptr_t)1};
	entry(&input);
	entry(&input);
	if (calls != 2 || ready()) return 4;
	puts("NULL get_api returned without borrowed-slot or host access");
	// The probe initializer needs no API functions. Install a copied empty
	// table, then alter its source to simulate a different host. Only that
	// candidate's error accessors are usable; the installed ones are NULL.
	duckdb_v2_error_info_handle borrowed = (void *)(uintptr_t)1;
	input.get_api = provide;
	input.err = &borrowed;
	entry(&input);
	if (!ready()) return 6;
	table.duckdb_v2_error_info_set_code = set_code;
	table.duckdb_v2_error_info_set_text = set_text;
	entry(&input);
	if (rejected != 2 || borrowed != (void *)(uintptr_t)1 || !ready()) return 7;
	puts("distinct host rejected through candidate accessors without destroying borrowed error slot");
	return 0;
}
