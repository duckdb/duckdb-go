// A native host keeps the extension as the process's only Go runtime.
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "duckdb_v2.h"

#ifdef _WIN32
#include <windows.h>
#else
#include <pthread.h>
#endif

extern const char *duckdb_library_version(void);
#ifdef DUCKDB_STATIC_BUILD
extern int32_t duckdb_register_static_extensions(void);
#endif

#define REQUIRE(expr) do { \
	if (!(expr)) { fprintf(stderr, "host assertion failed at line %d: %s\n", __LINE__, #expr); exit(1); } \
} while (0)
#define OK(expr) REQUIRE((expr) == DUCKDB_V2_ERROR_NONE)
#define MAX_SESSIONS 4

struct session {
	duckdb_v2_environment_handle env;
	duckdb_v2_instance_handle instance;
	duckdb_v2_connection_handle conn;
};

static struct session open_session(void) {
	struct session s = {0};
	duckdb_v2_error_info_handle err = NULL;
	duckdb_v2_str names[] = {{"allow_unsigned_extensions", 25}, {"autoload_known_extensions", 25}, {"autoinstall_known_extensions", 28}};
	duckdb_v2_str values[] = {{"true", 4}, {"false", 5}, {"false", 5}};
	duckdb_v2_str path = {":memory:", 8};
	OK(duckdb_v2_environment_create(&s.env, &err));
	OK(duckdb_v2_instance_create_with_options(s.env, names, values, 3, &s.instance, &err));
	OK(duckdb_v2_instance_attach(s.instance, NULL, &path, NULL, true, &err));
	OK(duckdb_v2_connection_create(s.instance, &s.conn, &err));
	REQUIRE(err == NULL);
	return s;
}

static void close_session(struct session *s) {
	OK(duckdb_v2_connection_destroy(&s->conn));
	OK(duckdb_v2_instance_destroy(&s->instance));
	OK(duckdb_v2_environment_destroy(&s->env));
}

// Each SQL statement is drained, including SELECT assertions, so deferred
// execution and callback errors are checked before owned cleanup. An empty
// expected error requires success; otherwise the error must contain it.
static void run(duckdb_v2_connection_handle conn, const char *sql, const char *expected_error) {
	duckdb_v2_error_info_handle err = NULL;
	duckdb_v2_statement_iterator_handle iterator = NULL;
	duckdb_v2_sql_statement_handle statement = NULL;
	duckdb_v2_result_handle result = NULL;
	DUCKDB_V2_ERROR code = duckdb_v2_parse_sql(conn, sql, true, &iterator, &err);
	if (!code) code = duckdb_v2_statement_iterator_next(iterator, &statement, &err);
	if (!code) code = duckdb_v2_statement_execute(conn, statement, NULL, NULL, 0, &result, &err);
	idx_t changed;
	if (!code) code = duckdb_v2_result_drain(result, &changed, &err);
	char message[4096] = {0};
	if (err) {
		duckdb_v2_str text;
		OK(duckdb_v2_error_info_get_text(err, &text));
		size_t size = text.len < sizeof(message) - 1 ? text.len : sizeof(message) - 1;
		if (size) memcpy(message, text.ptr, size);
		OK(duckdb_v2_error_info_destroy(&err));
	}
	if (result) OK(duckdb_v2_result_destroy(&result));
	if (statement) OK(duckdb_v2_sql_statement_destroy(&statement));
	if (iterator) OK(duckdb_v2_statement_iterator_destroy(&iterator));
	if (*expected_error ? code == DUCKDB_V2_ERROR_NONE || !strstr(message, expected_error) : code != DUCKDB_V2_ERROR_NONE) {
		fprintf(stderr, "SQL: %s\nexpected error: %s\ncode: %u, error: %s\n", sql, expected_error, (unsigned)code, message);
		exit(1);
	}
}

struct step {
	duckdb_v2_connection_handle conn;
	const char *sql, *expected_error;
};

#ifdef _WIN32
static DWORD WINAPI worker(void *arg) {
#else
static void *worker(void *arg) {
#endif
	struct step *step = arg;
	run(step->conn, step->sql, step->expected_error);
	return 0;
}

static void run_parallel(struct step *steps, int count) {
#ifdef _WIN32
	HANDLE threads[MAX_SESSIONS];
	for (int i = 0; i < count; i++) {
		threads[i] = CreateThread(NULL, 0, worker, &steps[i], 0, NULL);
		REQUIRE(threads[i] != NULL);
	}
	for (int i = 0; i < count; i++) {
		REQUIRE(WaitForSingleObject(threads[i], INFINITE) == WAIT_OBJECT_0);
		REQUIRE(CloseHandle(threads[i]));
	}
#else
	pthread_t threads[MAX_SESSIONS];
	for (int i = 0; i < count; i++) REQUIRE(pthread_create(&threads[i], NULL, worker, &steps[i]) == 0);
	for (int i = 0; i < count; i++) REQUIRE(pthread_join(threads[i], NULL) == 0);
#endif
}

// Arguments are SQL and expected-error pairs, run in order on session 0.
// "--parallel N" runs the next N pairs concurrently, pair i on session i.
// Sessions are separate in-memory instances, opened on first use.
int main(int argc, char **argv) {
	REQUIRE(strcmp(duckdb_library_version(), "v2.0.1") == 0);
#ifdef DUCKDB_STATIC_BUILD
	REQUIRE(duckdb_register_static_extensions() == 0);
#endif
	struct session sessions[MAX_SESSIONS];
	int opened = 0;
	for (int i = 1; i < argc;) {
		int count = 1;
		if (!strcmp(argv[i], "--parallel")) {
			REQUIRE(i + 1 < argc);
			count = atoi(argv[i + 1]);
			REQUIRE(count > 0 && count <= MAX_SESSIONS);
			i += 2;
		}
		REQUIRE(i + 2 * count <= argc);
		struct step steps[MAX_SESSIONS];
		for (int j = 0; j < count; j++, i += 2) {
			while (opened <= j) sessions[opened++] = open_session();
			steps[j] = (struct step){sessions[j].conn, argv[i], argv[i + 1]};
		}
		if (count == 1) {
			run(steps[0].conn, steps[0].sql, steps[0].expected_error);
		} else {
			run_parallel(steps, count);
		}
	}
	while (opened > 0) close_session(&sessions[--opened]);
	puts("PASS: native extension host");
	return 0;
}
