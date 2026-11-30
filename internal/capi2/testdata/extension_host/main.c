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

// Each SQL statement is drained, including the SELECT assertions below, so
// deferred execution/callback errors are checked before owned cleanup.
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
	if (expected_error ? code == DUCKDB_V2_ERROR_NONE || !strstr(message, expected_error) : code != DUCKDB_V2_ERROR_NONE) {
		fprintf(stderr, "SQL: %s\ncode: %u, error: %s\n", sql, (unsigned)code, message);
		exit(1);
	}
}

struct task {
	duckdb_v2_connection_handle conn;
	const char *sql;
};

#ifdef _WIN32
static DWORD WINAPI worker(void *arg) {
#else
static void *worker(void *arg) {
#endif
	struct task *task = arg;
	run(task->conn, task->sql, NULL);
	return 0;
}

static void concurrent_loads(struct session *first, const char *load) {
	struct session others[] = {open_session(), open_session()};
	struct task tasks[] = {
		{first->conn, "SELECT CASE WHEN sum(capi2_answer()) = 73 * 200000 THEN 1 ELSE error('wrong concurrent answer') END FROM range(200000)"},
		{others[0].conn, load}, {others[1].conn, load}
	};
#ifdef _WIN32
	HANDLE threads[3];
	for (int i = 0; i < 3; i++) {
		threads[i] = CreateThread(NULL, 0, worker, &tasks[i], 0, NULL);
		REQUIRE(threads[i] != NULL);
	}
	for (int i = 0; i < 3; i++) {
		REQUIRE(WaitForSingleObject(threads[i], INFINITE) == WAIT_OBJECT_0);
		REQUIRE(CloseHandle(threads[i]));
	}
#else
	pthread_t threads[3];
	for (int i = 0; i < 3; i++) REQUIRE(pthread_create(&threads[i], NULL, worker, &tasks[i]) == 0);
	for (int i = 0; i < 3; i++) REQUIRE(pthread_join(threads[i], NULL) == 0);
#endif
	for (int i = 0; i < 3; i++) {
		run(tasks[i].conn, "SELECT CASE WHEN sum(capi2_answer()) = 73 * 4099 THEN 1 ELSE error('wrong answer') END FROM range(4099)", NULL);
	}
	close_session(&others[1]);
	close_session(&others[0]);
}

int main(int argc, char **argv) {
	REQUIRE(argc == 3);
	REQUIRE(strcmp(duckdb_library_version(), "v2.0.1") == 0);
#ifdef DUCKDB_STATIC_BUILD
	REQUIRE(duckdb_register_static_extensions() == 0);
#endif
	const char *load = argv[1], *mode = argv[2];
	struct session s = open_session();
	if (!strcmp(mode, "wrong-version") || !strcmp(mode, "stable-abi")) {
		run(s.conn, load, "");
	} else if (!strcmp(mode, "init-panic") || !strcmp(mode, "stateful-error") || !strcmp(mode, "registration-failure")) {
		const char *expected = !strcmp(mode, "init-panic") ? "prototype init panic" :
		                       !strcmp(mode, "stateful-error") ? "prototype stateful error" : "";
		run(s.conn, load, expected);
		// Failed initialization must leave the host and its borrowed slot usable.
		run(s.conn, "SELECT 19::BIGINT", NULL);
	} else {
		run(s.conn, load, NULL);
		if (!strcmp(mode, "callback-panic") || !strcmp(mode, "callback-error")) {
			run(s.conn, "SELECT capi2_answer()", "prototype callback");
			run(s.conn, "SELECT 31::BIGINT", NULL);
		} else {
			run(s.conn, "SELECT CASE WHEN capi2_answer() = 73 THEN 1 ELSE error('wrong answer') END", NULL);
			run(s.conn, load, NULL); // Repeated LOAD on one instance is harmless.
			concurrent_loads(&s, load);
		}
	}
	close_session(&s);
	puts("PASS: native extension host");
	return 0;
}
