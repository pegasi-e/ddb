//begin Anybase changes
#include "capi_tester.hpp"
#include "duckdb/common/json_document.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/arrow/arrow.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/main/query_result_stream.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb.h"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/storage/table/commit_version_manager.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/storage/table/column_data.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_type_info.hpp"
#include "duckdb/catalog/catalog_entry/type_catalog_entry.hpp"
#include "duckdb/storage/anybase_metadata.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "anybase_legacy_metadata_fixture.hpp"
#include "miniz.hpp"

#include <atomic>
#include <fstream>
#include <thread>
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/virtual_file_system.hpp"

using namespace duckdb;
using namespace std;

static CommitHLC ReadCommitHLC(duckdb_connection connection) {
	CommitHLC result;
	REQUIRE(duckdb_get_commit_hlc(connection, &result.timestamp, &result.sequence) == DuckDBSuccess);
	return result;
}

static void RequireCommitHLC(duckdb_connection connection, CommitHLC expected) {
	auto actual = ReadCommitHLC(connection);
	REQUIRE(actual.timestamp == expected.timestamp);
	REQUIRE(actual.sequence == expected.sequence);
}

namespace {
struct CommitHLCCDCEvent {
	cdc_event_type type;
	string transaction_id;
	string commit_hlc;
};

mutex commit_hlc_cdc_lock;
duckdb::vector<CommitHLCCDCEvent> commit_hlc_cdc_events;

void CaptureCommitHLCCDC(cdc_event_type type, const char *transaction_id, const char *commit_hlc, idx_t, idx_t, idx_t *,
                         const char *, const char **, idx_t *, duckdb_data_chunk values,
                         duckdb_data_chunk previous_values) {
	{
		std::lock_guard<mutex> lock(commit_hlc_cdc_lock);
		commit_hlc_cdc_events.push_back({type, transaction_id ? transaction_id : "", commit_hlc ? commit_hlc : ""});
	}
	if (values) {
		duckdb_destroy_data_chunk(&values);
	}
	if (previous_values) {
		duckdb_destroy_data_chunk(&previous_values);
	}
}
} // namespace

namespace {
struct CDCUpdateRow {
	int32_t mrid;
	int32_t previous_a;
	int32_t previous_b;
	int32_t current_a;
	int32_t current_b;
};

duckdb::vector<CDCUpdateRow> captured_update_rows;

void CaptureCDCUpdateRows(cdc_event_type type, const char *, const char *, idx_t column_count, idx_t, idx_t *,
                          const char *, const char **column_names, idx_t *, duckdb_data_chunk current,
                          duckdb_data_chunk previous) {
	if (type == DUCKDB_CDC_EVENT_UPDATE) {
		auto column = [&](duckdb_data_chunk chunk, const string &name) {
			for (idx_t i = 0; i < column_count; i++) {
				if (name == column_names[i]) {
					return static_cast<const int32_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, i)));
				}
			}
			return static_cast<const int32_t *>(nullptr);
		};
		const auto mrids = column(current, "mrid");
		const auto previous_a = column(previous, "a");
		const auto previous_b = column(previous, "b");
		const auto current_a = column(current, "a");
		const auto current_b = column(current, "b");
		if (mrids && previous_a && previous_b && current_a && current_b) {
			for (idx_t i = 0; i < duckdb_data_chunk_get_size(current); i++) {
				captured_update_rows.push_back({mrids[i], previous_a[i], previous_b[i], current_a[i], current_b[i]});
			}
		}
	}
	if (current) {
		duckdb_destroy_data_chunk(&current);
	}
	if (previous) {
		duckdb_destroy_data_chunk(&previous);
	}
}
} // namespace

TEST_CASE("CDC coalesces UPDATE rows with different per-column selections", "[capi][anybase_cdc]") {
	bool same_size = false;
	SECTION("One column has an unchanged row") {
	}
	SECTION("Both columns have the same count and different changed rows") {
		same_size = true;
	}

	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	REQUIRE_NO_FAIL(tester.Query("SET threads = 1"));
	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE analog (mrid INTEGER PRIMARY KEY, a INTEGER, b INTEGER)"));
	const auto vector_size = duckdb_vector_size();
	const idx_t first_vector_rows = 690;
	const idx_t input_rows = 20000;
	const auto stored_rows = input_rows + vector_size - first_vector_rows;
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO analog SELECT i, 0, 0 FROM range(" + to_string(stored_rows) + ") t(i)"));

	captured_update_rows.clear();
	duckdb_set_cdc_callback(tester.database, CaptureCDCUpdateRows);
	REQUIRE(duckdb_begin_transaction(tester.connection, 12345, 59, nullptr) == DuckDBSuccess);
	duckdb_appender merger;
	REQUIRE(duckdb_merger_create(tester.connection, nullptr, "analog", &merger) == DuckDBSuccess);
	for (idx_t i = 0; i < stored_rows; i++) {
		if (i >= first_vector_rows && i < vector_size) {
			continue;
		}
		REQUIRE(duckdb_append_int32(merger, static_cast<int32_t>(i)) == DuckDBSuccess);
		REQUIRE(duckdb_append_int32(merger, same_size && i == 408 ? 0 : 1) == DuckDBSuccess);
		REQUIRE(duckdb_append_int32(merger, i == 407 ? 0 : 2) == DuckDBSuccess);
		REQUIRE(duckdb_appender_end_row(merger) == DuckDBSuccess);
	}
	REQUIRE(duckdb_appender_destroy(&merger) == DuckDBSuccess);
	REQUIRE_NO_FAIL(tester.Query("COMMIT"));
	duckdb_set_cdc_callback(tester.database, nullptr);

	REQUIRE(captured_update_rows.size() == input_rows);
	duckdb::vector<bool> seen(stored_rows, false);
	for (const auto &row : captured_update_rows) {
		REQUIRE(row.mrid >= 0);
		auto mrid = static_cast<idx_t>(row.mrid);
		REQUIRE(mrid < stored_rows);
		REQUIRE((mrid < first_vector_rows || mrid >= vector_size));
		REQUIRE_FALSE(seen[mrid]);
		seen[mrid] = true;
		REQUIRE(row.previous_a == 0);
		REQUIRE(row.previous_b == 0);
		REQUIRE(row.current_a == (same_size && mrid == 408 ? 0 : 1));
		REQUIRE(row.current_b == (mrid == 407 ? 0 : 2));
	}
}

TEST_CASE("CDC events carry the transaction ID and commit HLC", "[capi][commit_hlc][anybase_cdc]") {
	bool persistent = false;
	SECTION("In-memory database") {
	}
	SECTION("Persistent database and WAL recovery") {
		persistent = true;
	}
	auto path = TestCreatePath("cdc_transaction_commit_hlc.db");
	if (persistent) {
		DeleteDatabase(path);
	}
	CommitHLC committed;
	commit_hlc_cdc_events.clear();
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(persistent ? path.c_str() : nullptr));
		REQUIRE_NO_FAIL(tester.Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE_NO_FAIL(tester.Query("SET debug_skip_checkpoint_on_commit = true"));
		REQUIRE_NO_FAIL(tester.Query("CREATE TABLE cdc_commit_hlc(i INTEGER, v INTEGER)"));
		REQUIRE_NO_FAIL(tester.Query("CREATE TABLE cdc_commit_hlc_other(i INTEGER)"));
		REQUIRE_NO_FAIL(tester.Query("INSERT INTO cdc_commit_hlc VALUES (1, 10), (2, 20)"));
		auto before = ReadCommitHLC(tester.connection);
		duckdb_set_cdc_callback(tester.database, CaptureCommitHLCCDC);
		REQUIRE(duckdb_begin_transaction(tester.connection, 12345, 99, nullptr) == DuckDBSuccess);
		REQUIRE_NO_FAIL(tester.Query("INSERT INTO cdc_commit_hlc VALUES (3, 30)"));
		REQUIRE_NO_FAIL(tester.Query("UPDATE cdc_commit_hlc SET v = 11 WHERE i = 1"));
		REQUIRE_NO_FAIL(tester.Query("DELETE FROM cdc_commit_hlc WHERE i = 2"));
		REQUIRE_NO_FAIL(tester.Query("INSERT INTO cdc_commit_hlc_other VALUES (1)"));
		REQUIRE(commit_hlc_cdc_events.empty());
		REQUIRE_NO_FAIL(tester.Query("COMMIT"));
		committed = ReadCommitHLC(tester.connection);
		REQUIRE(committed.sequence == before.sequence + 1);
		auto expected_hlc = to_string(committed.timestamp) + ":" + to_string(committed.sequence);
		REQUIRE(commit_hlc_cdc_events.size() >= 5);
		REQUIRE(commit_hlc_cdc_events.front().type == DUCKDB_CDC_EVENT_BEGIN_TRANSACTION);
		REQUIRE(commit_hlc_cdc_events.back().type == DUCKDB_CDC_EVENT_END_TRANSACTION);
		bool saw_insert = false;
		bool saw_update = false;
		bool saw_delete = false;
		for (auto &event : commit_hlc_cdc_events) {
			REQUIRE(event.transaction_id == "12345:99");
			REQUIRE(event.commit_hlc == expected_hlc);
			saw_insert |= event.type == DUCKDB_CDC_EVENT_INSERT;
			saw_update |= event.type == DUCKDB_CDC_EVENT_UPDATE;
			saw_delete |= event.type == DUCKDB_CDC_EVENT_DELETE;
		}
		REQUIRE(saw_insert);
		REQUIRE(saw_update);
		REQUIRE(saw_delete);
		commit_hlc_cdc_events.clear();
		REQUIRE_NO_FAIL(tester.Query("BEGIN"));
		REQUIRE_NO_FAIL(tester.Query("INSERT INTO cdc_commit_hlc VALUES (4, 40)"));
		REQUIRE_NO_FAIL(tester.Query("ROLLBACK"));
		REQUIRE(commit_hlc_cdc_events.empty());
		RequireCommitHLC(tester.connection, committed);
		REQUIRE_NO_FAIL(tester.Query("INSERT INTO cdc_commit_hlc VALUES (5, 50)"));
		auto next = ReadCommitHLC(tester.connection);
		REQUIRE(next.sequence == committed.sequence + 1);
		REQUIRE(next.timestamp >= committed.timestamp);
		expected_hlc = to_string(next.timestamp) + ":" + to_string(next.sequence);
		REQUIRE(commit_hlc_cdc_events.size() == 3);
		REQUIRE_FALSE(commit_hlc_cdc_events.front().transaction_id.empty());
		for (auto &event : commit_hlc_cdc_events) {
			REQUIRE(event.transaction_id == commit_hlc_cdc_events.front().transaction_id);
			REQUIRE(event.commit_hlc == expected_hlc);
		}
		committed = next;
		duckdb_set_cdc_callback(tester.database, nullptr);
	}
	if (persistent) {
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		RequireCommitHLC(tester.connection, committed);
		tester.Cleanup();
		DeleteDatabase(path);
	}
	commit_hlc_cdc_events.clear();
}

static CommitHLC CommitWithHLC(duckdb_connection connection, bool expected_hlc = true) {
	CommitHLC hlc;
	bool has_hlc = !expected_hlc;
	char *error = nullptr;
	auto state = duckdb_commit_transaction(connection, &hlc.timestamp, &hlc.sequence, &has_hlc, &error);
	string message = error ? error : "";
	duckdb_free(error);
	INFO(message);
	REQUIRE(state == DuckDBSuccess);
	REQUIRE(message.empty());
	REQUIRE(has_hlc == expected_hlc);
	if (!expected_hlc) {
		REQUIRE(hlc.timestamp == 0);
		REQUIRE(hlc.sequence == 0);
	}
	return hlc;
}

TEST_CASE("C API commit returns its own HLC and CDC identifier", "[capi][commit_hlc][anybase_cdc]") {
	bool persistent = false;
	SECTION("In memory") {
	}
	SECTION("WAL recovery") {
		persistent = true;
	}
	auto path = TestCreatePath("capi_atomic_commit_hlc.db");
	DeleteDatabase(path);
	CommitHLC committed;
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(persistent ? path.c_str() : nullptr));
		REQUIRE_NO_FAIL(tester.Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE_NO_FAIL(tester.Query("SET debug_skip_checkpoint_on_commit = true"));
		REQUIRE_NO_FAIL(tester.Query("CREATE TABLE atomic_hlc(i INTEGER)"));
		auto before = ReadCommitHLC(tester.connection);
		commit_hlc_cdc_events.clear();
		duckdb_set_cdc_callback(tester.database, CaptureCommitHLCCDC);
		REQUIRE(duckdb_begin_transaction(tester.connection, 12345, 99, nullptr) == DuckDBSuccess);
		REQUIRE_NO_FAIL(tester.Query("INSERT INTO atomic_hlc VALUES (1), (2)"));
		committed = CommitWithHLC(tester.connection);
		REQUIRE(committed.sequence == before.sequence + 1);
		REQUIRE(committed.timestamp >= before.timestamp);
		RequireCommitHLC(tester.connection, committed);
		auto expected = to_string(committed.timestamp) + ":" + to_string(committed.sequence);
		REQUIRE(commit_hlc_cdc_events.size() == 3);
		for (auto &event : commit_hlc_cdc_events) {
			REQUIRE(event.transaction_id == "12345:99");
			REQUIRE(event.commit_hlc == expected);
		}
		duckdb_set_cdc_callback(tester.database, nullptr);
		commit_hlc_cdc_events.clear();
		REQUIRE_NO_FAIL(tester.Query("BEGIN"));
		REQUIRE_NO_FAIL(tester.Query("ALTER TABLE atomic_hlc ADD COLUMN v INTEGER"));
		auto ddl_hlc = CommitWithHLC(tester.connection);
		REQUIRE(ddl_hlc.sequence == committed.sequence + 1);
		committed = ddl_hlc;
	}
	if (persistent) {
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		RequireCommitHLC(tester.connection, committed);
		auto rows = tester.Query("SELECT count(*) FROM atomic_hlc");
		REQUIRE_NO_FAIL(*rows);
		REQUIRE(rows->Fetch<int64_t>(0, 0) == 2);
	}
	DeleteDatabase(path);
}

TEST_CASE("C API commit handles empty transactions and invalid calls", "[capi][commit_hlc]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE commit_guard(i INTEGER UNIQUE)"));
	auto original = ReadCommitHLC(tester.connection);
	auto expect_error = [&](duckdb_connection con, bool null_timestamp = false, bool null_sequence = false,
	                        bool null_flag = false) {
		int64_t timestamp = 99;
		uint64_t sequence = 99;
		bool has_hlc = true;
		char *error = nullptr;
		auto state =
		    duckdb_commit_transaction(con, null_timestamp ? nullptr : &timestamp, null_sequence ? nullptr : &sequence,
		                              null_flag ? nullptr : &has_hlc, &error);
		string message = error ? error : "";
		duckdb_free(error);
		REQUIRE(state == DuckDBError);
		REQUIRE_FALSE(message.empty());
		if (!null_timestamp) {
			REQUIRE(timestamp == 0);
		}
		if (!null_sequence) {
			REQUIRE(sequence == 0);
		}
		if (!null_flag) {
			REQUIRE_FALSE(has_hlc);
		}
	};
	expect_error(nullptr);
	expect_error(tester.connection);
	REQUIRE_NO_FAIL(tester.Query("BEGIN"));
	expect_error(tester.connection, true);
	expect_error(tester.connection, false, true);
	expect_error(tester.connection, false, false, true);
	CommitWithHLC(tester.connection, false);
	REQUIRE_NO_FAIL(tester.Query("BEGIN"));
	REQUIRE_NO_FAIL(tester.Query("SELECT * FROM commit_guard"));
	CommitWithHLC(tester.connection, false);
	RequireCommitHLC(tester.connection, original);
	REQUIRE_NO_FAIL(tester.Query("BEGIN"));
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO commit_guard VALUES (1)"));
	REQUIRE(tester.Query("INSERT INTO commit_guard VALUES (1)")->HasError());
	expect_error(tester.connection);
	RequireCommitHLC(tester.connection, original);
	auto rows = tester.Query("SELECT count(*) FROM commit_guard");
	REQUIRE_NO_FAIL(*rows);
	REQUIRE(rows->Fetch<int64_t>(0, 0) == 0);
	REQUIRE_NO_FAIL(tester.Query("BEGIN"));
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO commit_guard VALUES (2)"));
	char *error = nullptr;
	REQUIRE(duckdb_set_commit_hlc(tester.connection, 0, UINT64_MAX, &error) == DuckDBError);
	duckdb_free(error);
	auto hlc = CommitWithHLC(tester.connection);
	REQUIRE(hlc.sequence == original.sequence + 1);
	REQUIRE(duckdb_set_commit_hlc(tester.connection, hlc.timestamp, UINT64_MAX, nullptr) == DuckDBSuccess);
	REQUIRE_NO_FAIL(tester.Query("BEGIN"));
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO commit_guard VALUES (3)"));
	expect_error(tester.connection);
	REQUIRE(ReadCommitHLC(tester.connection).sequence == UINT64_MAX);
}

TEST_CASE("C API commit refuses outstanding results like SQL COMMIT", "[capi][commit_hlc]") {
	for (bool streaming : {false, true}) {
		for (bool sql_commit : {false, true}) {
			CAPITester tester;
			REQUIRE(tester.OpenDatabase(nullptr));
			auto &con = *reinterpret_cast<Connection *>(tester.connection);
			REQUIRE_NO_FAIL(tester.Query("CREATE TABLE commit_cleanup(i BIGINT)"));
			auto before = ReadCommitHLC(tester.connection);
			REQUIRE_NO_FAIL(tester.Query("BEGIN"));
			REQUIRE_NO_FAIL(tester.Query("INSERT INTO commit_cleanup VALUES (42)"));
			auto outstanding = con.Submit("SELECT * FROM range(100000)");
			REQUIRE_FALSE(outstanding->HasError());
			duckdb::unique_ptr<QueryResultStream<>> stream;
			if (streaming) {
				stream = make_uniq<QueryResultStream<>>(std::move(outstanding));
				REQUIRE(stream->Fetch());
			}
			if (sql_commit) {
				REQUIRE(tester.Query("COMMIT")->HasError());
			} else {
				int64_t timestamp = 99;
				uint64_t sequence = 99;
				bool has_hlc = true;
				char *error = nullptr;
				REQUIRE(duckdb_commit_transaction(tester.connection, &timestamp, &sequence, &has_hlc, &error) ==
				        DuckDBError);
				REQUIRE(error);
				duckdb_free(error);
				REQUIRE_FALSE(has_hlc);
			}
			REQUIRE(con.context->transaction.HasActiveTransaction());
			REQUIRE_FALSE(con.context->transaction.IsAutoCommit());
			if (streaming) {
				stream->Close();
			} else {
				outstanding->Close();
			}
			auto committed = CommitWithHLC(tester.connection);
			REQUIRE(committed.sequence == before.sequence + 1);
			auto rows = tester.Query("SELECT count(*), sum(i) FROM commit_cleanup");
			REQUIRE_NO_FAIL(*rows);
			REQUIRE(rows->Fetch<int64_t>(0, 0) == 1);
			REQUIRE(rows->Fetch<int64_t>(1, 0) == 42);
		}
	}
}

TEST_CASE("C API commit refuses pending results without an explicit transaction", "[capi][commit_hlc]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	auto &con = *reinterpret_cast<Connection *>(tester.connection);
	auto before = ReadCommitHLC(tester.connection);
	auto pending = con.Submit("SELECT sum(i) FROM range(100000) t(i)");
	REQUIRE_FALSE(pending->HasError());
	int64_t timestamp = 99;
	uint64_t sequence = 99;
	bool has_hlc = true;
	char *error = nullptr;
	REQUIRE(duckdb_commit_transaction(tester.connection, &timestamp, &sequence, &has_hlc, &error) == DuckDBError);
	REQUIRE(error);
	duckdb_free(error);
	REQUIRE_FALSE(has_hlc);
	pending->Close();
	RequireCommitHLC(tester.connection, before);
}

TEST_CASE("C API commit returns the modified attached database HLC", "[capi][commit_hlc]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	REQUIRE_NO_FAIL(tester.Query("ATTACH ':memory:' AS commit_other"));
	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE commit_other.tbl(i INTEGER)"));
	auto default_hlc = ReadCommitHLC(tester.connection);
	REQUIRE_NO_FAIL(tester.Query("USE commit_other"));
	auto other_hlc = ReadCommitHLC(tester.connection);
	REQUIRE_NO_FAIL(tester.Query("USE memory"));
	REQUIRE_NO_FAIL(tester.Query("BEGIN"));
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO commit_other.tbl VALUES (1)"));
	auto committed = CommitWithHLC(tester.connection);
	REQUIRE(committed.sequence == other_hlc.sequence + 1);
	RequireCommitHLC(tester.connection, default_hlc);
	REQUIRE_NO_FAIL(tester.Query("USE commit_other"));
	RequireCommitHLC(tester.connection, committed);
	REQUIRE_NO_FAIL(tester.Query("CREATE TEMP TABLE temporary_commit(i INTEGER)"));
	REQUIRE_NO_FAIL(tester.Query("BEGIN"));
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO temporary_commit VALUES (1)"));
	CommitWithHLC(tester.connection, false);
}

TEST_CASE("C API commit HLC is not replaced by commits during autocheckpoint", "[capi][commit_hlc][wal]") {
	auto path = TestCreatePath("atomic_commit_hlc_checkpoint.db");
	DeleteDatabase(path);
	{
		DuckDB db(path);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE_NO_FAIL(con.Query("SET wal_autocheckpoint = '1TB'"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE atomic_checkpoint(i INTEGER)"));
		auto attached =
		    db.instance->GetDatabaseManager().GetDatabase(DatabaseManager::GetDefaultDatabase(*con.context));
		REQUIRE(attached);
		auto &manager = DuckTransactionManager::Get(*attached);
		auto before = manager.GetCommitHLC();
		REQUIRE_NO_FAIL(con.Query("SET auto_checkpoint_skip_wal_threshold = 9999999999"));
		REQUIRE_NO_FAIL(con.Query("SET wal_autocheckpoint = '1KB'"));
		REQUIRE_NO_FAIL(con.Query("SET debug_checkpoint_sleep_ms = 500"));
		REQUIRE_NO_FAIL(con.Query("BEGIN"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO atomic_checkpoint SELECT range::INTEGER FROM range(10000)"));
		CommitHLC committed;
		bool has_hlc = false;
		char *error = nullptr;
		duckdb_state state = DuckDBError;
		std::atomic<bool> done {false};
		std::thread committing([&]() {
			state = duckdb_commit_transaction(reinterpret_cast<duckdb_connection>(&con), &committed.timestamp,
			                                  &committed.sequence, &has_hlc, &error);
			done = true;
		});
		while (!manager.GetActiveCheckpoint().IsValid() && !done) {
			std::this_thread::yield();
		}
		bool overlapping = !done;
		Connection other(db);
		auto insert = other.Query("INSERT INTO atomic_checkpoint VALUES (10000)");
		committing.join();
		string message = error ? error : "";
		duckdb_free(error);
		INFO(message);
		REQUIRE(overlapping);
		REQUIRE_NO_FAIL(*insert);
		REQUIRE(state == DuckDBSuccess);
		REQUIRE(has_hlc);
		REQUIRE(committed.sequence == before.sequence + 1);
		auto latest = manager.GetCommitHLC();
		REQUIRE(latest.sequence == committed.sequence + 1);
		REQUIRE(latest.timestamp >= committed.timestamp);
	}
	DeleteDatabase(path);
}

static void SetCommitHLC(duckdb_connection connection, CommitHLC hlc) {
	char *error = nullptr;
	auto state = duckdb_set_commit_hlc(connection, hlc.timestamp, hlc.sequence, &error);
	string message = error ? error : "";
	duckdb_free(error);
	INFO(message);
	REQUIRE(state == DuckDBSuccess);
	REQUIRE(message.empty());
	RequireCommitHLC(connection, hlc);
}

TEST_CASE("C API replaces commit HLC without counting a commit or emitting CDC", "[capi][commit_hlc]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	CommitHLC hlc;
	hlc.timestamp = Timestamp::GetEpochMicroSeconds(Timestamp::GetCurrentTimestamp()) + 10000000;
	hlc.sequence = 100;
	duckdb_set_cdc_callback(tester.database, CaptureCommitHLCCDC);
	commit_hlc_cdc_events.clear();
	SetCommitHLC(tester.connection, hlc);
	REQUIRE(commit_hlc_cdc_events.empty());
	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE set_hlc(i INTEGER)"));
	auto next = ReadCommitHLC(tester.connection);
	REQUIRE(next.timestamp == hlc.timestamp);
	REQUIRE(next.sequence == hlc.sequence + 1);
	hlc.timestamp = 12345;
	hlc.sequence = 1;
	SetCommitHLC(tester.connection, hlc);
	SetCommitHLC(tester.connection, CommitHLC());
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO set_hlc VALUES (1)"));
	next = ReadCommitHLC(tester.connection);
	REQUIRE(next.sequence == 1);
	REQUIRE(commit_hlc_cdc_events.size() == 3);
	auto expected_hlc = to_string(next.timestamp) + ":" + to_string(next.sequence);
	REQUIRE_FALSE(commit_hlc_cdc_events.front().transaction_id.empty());
	for (auto &event : commit_hlc_cdc_events) {
		REQUIRE(event.transaction_id == commit_hlc_cdc_events.front().transaction_id);
		REQUIRE(event.commit_hlc == expected_hlc);
	}
	duckdb_set_cdc_callback(tester.database, nullptr);
	commit_hlc_cdc_events.clear();
}

TEST_CASE("C API commit HLC setter rejects invalid or unsafe calls", "[capi][commit_hlc]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE set_hlc_guard(i INTEGER)"));
	auto initial = ReadCommitHLC(tester.connection);
	auto expect_error = [&](duckdb_connection connection, int64_t timestamp, uint64_t sequence) {
		char *error = nullptr;
		auto state = duckdb_set_commit_hlc(connection, timestamp, sequence, &error);
		string message = error ? error : "";
		duckdb_free(error);
		REQUIRE(state == DuckDBError);
		REQUIRE_FALSE(message.empty());
	};
	expect_error(nullptr, 0, 0);
	expect_error(tester.connection, -1, 0);
	expect_error(tester.connection, NumericLimits<int64_t>::Maximum(), 0);
	REQUIRE(duckdb_set_commit_hlc(nullptr, 0, 0, nullptr) == DuckDBError);
	RequireCommitHLC(tester.connection, initial);
	REQUIRE_NO_FAIL(tester.Query("BEGIN"));
	expect_error(tester.connection, 0, 0);
	REQUIRE_NO_FAIL(tester.Query("ROLLBACK"));

	duckdb_connection writer;
	REQUIRE(duckdb_connect(tester.database, &writer) == DuckDBSuccess);
	REQUIRE(duckdb_query(writer, "BEGIN", nullptr) == DuckDBSuccess);
	REQUIRE(duckdb_query(writer, "INSERT INTO set_hlc_guard VALUES (1)", nullptr) == DuckDBSuccess);
	expect_error(tester.connection, 0, 0);
	REQUIRE(duckdb_query(writer, "ROLLBACK", nullptr) == DuckDBSuccess);
	REQUIRE(duckdb_query(writer, "BEGIN", nullptr) == DuckDBSuccess);
	REQUIRE(duckdb_query(writer, "UPDATE set_hlc_guard SET i = 2", nullptr) == DuckDBSuccess);
	expect_error(tester.connection, 0, 0);
	REQUIRE(duckdb_query(writer, "ROLLBACK", nullptr) == DuckDBSuccess);
	duckdb_disconnect(&writer);
	RequireCommitHLC(tester.connection, initial);
	CommitHLC exhausted = initial;
	exhausted.sequence = NumericLimits<uint64_t>::Maximum();
	SetCommitHLC(tester.connection, exhausted);
	REQUIRE(tester.Query("INSERT INTO set_hlc_guard VALUES (1)")->HasError());
	RequireCommitHLC(tester.connection, exhausted);
	SetCommitHLC(tester.connection, initial);
}

TEST_CASE("Explicit commit HLC is durable without subsequent mutations", "[capi][commit_hlc][wal]") {
	auto path = TestCreatePath("set_commit_hlc_durable.db");
	DeleteDatabase(path);
	CommitHLC expected;
	expected.timestamp = 12345;
	expected.sequence = 1;
	bool later_write = false;
	bool checkpoint_after_set = false;
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		REQUIRE_NO_FAIL(tester.Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE_NO_FAIL(tester.Query("SET debug_skip_checkpoint_on_commit = true"));
		SECTION("Initially empty database and HLC-only WAL") {
		}
		SECTION("Backward reset after WAL commits") {
			REQUIRE_NO_FAIL(tester.Query("CREATE TABLE set_hlc_durable(i INTEGER)"));
			REQUIRE_NO_FAIL(tester.Query("INSERT INTO set_hlc_durable VALUES (1)"));
		}
		SECTION("Backward reset after checkpoint") {
			REQUIRE_NO_FAIL(tester.Query("CREATE TABLE set_hlc_durable(i INTEGER)"));
			REQUIRE_NO_FAIL(tester.Query("INSERT INTO set_hlc_durable VALUES (1)"));
			REQUIRE_NO_FAIL(tester.Query("CHECKPOINT"));
		}
		SECTION("Repeated backward resets followed by a commit") {
			REQUIRE_NO_FAIL(tester.Query("CREATE TABLE set_hlc_durable(i INTEGER)"));
			CommitHLC earlier;
			earlier.timestamp = 999999;
			earlier.sequence = 100;
			SetCommitHLC(tester.connection, earlier);
			later_write = true;
		}
		SECTION("Zero reset persisted by checkpoint") {
			REQUIRE_NO_FAIL(tester.Query("CREATE TABLE set_hlc_durable(i INTEGER)"));
			expected = CommitHLC();
			checkpoint_after_set = true;
		}
		SetCommitHLC(tester.connection, expected);
		if (later_write) {
			REQUIRE_NO_FAIL(tester.Query("INSERT INTO set_hlc_durable VALUES (2)"));
			auto next = ReadCommitHLC(tester.connection);
			REQUIRE(next.sequence == expected.sequence + 1);
			expected = next;
		}
		if (checkpoint_after_set) {
			REQUIRE_NO_FAIL(tester.Query("CHECKPOINT"));
		}
	}
	{
		CAPITester tester;
		duckdb_config config;
		REQUIRE(duckdb_create_config(&config) == DuckDBSuccess);
		REQUIRE(duckdb_set_config(config, "access_mode", "READ_ONLY") == DuckDBSuccess);
		auto state = duckdb_open_ext(path.c_str(), &tester.database, config, nullptr);
		duckdb_destroy_config(&config);
		REQUIRE(state == DuckDBSuccess);
		REQUIRE(duckdb_connect(tester.database, &tester.connection) == DuckDBSuccess);
		RequireCommitHLC(tester.connection, expected);
	}
	for (idx_t i = 0; i < 2; i++) {
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		REQUIRE_NO_FAIL(tester.Query("PRAGMA disable_checkpoint_on_shutdown"));
		RequireCommitHLC(tester.connection, expected);
	}
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		RequireCommitHLC(tester.connection, expected);
		REQUIRE_NO_FAIL(tester.Query("CHECKPOINT"));
		RequireCommitHLC(tester.connection, expected);
	}
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		RequireCommitHLC(tester.connection, expected);
	}
	DeleteDatabase(path);
}

TEST_CASE("Copied database can durably adopt the source commit HLC", "[capi][commit_hlc][wal]") {
	auto path = TestCreatePath("copied_database_commit_hlc.db");
	DeleteDatabase(path);
	CommitHLC source_hlc;
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(nullptr));
		REQUIRE_NO_FAIL(tester.Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE_NO_FAIL(tester.Query("CREATE TABLE copied_hlc(i INTEGER)"));
		REQUIRE_NO_FAIL(tester.Query("INSERT INTO copied_hlc VALUES (42)"));
		source_hlc = ReadCommitHLC(tester.connection);
		REQUIRE_NO_FAIL(tester.Query("ATTACH '" + path + "' AS hlc_copy"));
		REQUIRE_NO_FAIL(tester.Query("COPY FROM DATABASE memory TO hlc_copy"));
		REQUIRE_NO_FAIL(tester.Query("USE hlc_copy"));
		SetCommitHLC(tester.connection, source_hlc);
		REQUIRE_NO_FAIL(tester.Query("USE memory"));
		RequireCommitHLC(tester.connection, source_hlc);
	}
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		RequireCommitHLC(tester.connection, source_hlc);
		auto result = tester.Query("SELECT i FROM copied_hlc");
		REQUIRE_NO_FAIL(*result);
		REQUIRE(result->Fetch<int32_t>(0, 0) == 42);
	}
	{
		CAPITester tester;
		duckdb_config config;
		REQUIRE(duckdb_create_config(&config) == DuckDBSuccess);
		REQUIRE(duckdb_set_config(config, "access_mode", "READ_ONLY") == DuckDBSuccess);
		auto state = duckdb_open_ext(path.c_str(), &tester.database, config, nullptr);
		duckdb_destroy_config(&config);
		REQUIRE(state == DuckDBSuccess);
		REQUIRE(duckdb_connect(tester.database, &tester.connection) == DuckDBSuccess);
		char *error = nullptr;
		REQUIRE(duckdb_set_commit_hlc(tester.connection, 0, 0, &error) == DuckDBError);
		string message = error ? error : "";
		duckdb_free(error);
		REQUIRE(message.find("read-only") != string::npos);
		RequireCommitHLC(tester.connection, source_hlc);
	}
	DeleteDatabase(path);
}

TEST_CASE("A torn HLC replacement WAL record does not replace the clock", "[capi][commit_hlc][wal]") {
	auto path = TestCreatePath("set_commit_hlc_torn.db");
	DeleteDatabase(path);
	CommitHLC original;
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		REQUIRE_NO_FAIL(tester.Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE_NO_FAIL(tester.Query("CREATE TABLE set_hlc_torn(i INTEGER)"));
		original = ReadCommitHLC(tester.connection);
		CommitHLC replacement;
		replacement.timestamp = 12345;
		replacement.sequence = 1;
		SetCommitHLC(tester.connection, replacement);
	}
	{
		auto fs = FileSystem::CreateLocal();
		auto wal = fs->OpenFile(path + ".wal", FileFlags::FILE_FLAGS_WRITE);
		fs->Truncate(*wal, fs->GetFileSize(*wal) - 1);
	}
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		RequireCommitHLC(tester.connection, original);
	}
	DeleteDatabase(path);
}

namespace {
class CommitHLCFailingFileSystem : public LocalFileSystem {
public:
	bool fail_wal_sync = false;

	void FileSync(FileHandle &handle) override {
		if (fail_wal_sync && StringUtil::EndsWith(handle.path, ".wal")) {
			fail_wal_sync = false;
			throw IOException("Injected HLC WAL sync failure");
		}
		LocalFileSystem::FileSync(handle);
	}
};
} // namespace

TEST_CASE("Failed commit HLC persistence preserves the original clock", "[capi][commit_hlc][wal]") {
	auto path = TestCreatePath("set_commit_hlc_sync_failure.db");
	DeleteDatabase(path);
	CommitHLC original;
	{
		auto fs = make_uniq<CommitHLCFailingFileSystem>();
		auto &failing_fs = *fs;
		DBConfig config;
		config.file_system = make_uniq<VirtualFileSystem>(std::move(fs));
		config.options.checkpoint_on_shutdown = false;
		DuckDB db(path, &config);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE set_hlc_sync_failure(i INTEGER)"));
		auto connection = reinterpret_cast<duckdb_connection>(&con);
		original = ReadCommitHLC(connection);
		failing_fs.fail_wal_sync = true;
		char *error = nullptr;
		auto state = duckdb_set_commit_hlc(connection, 12345, 1, &error);
		string message = error ? error : "";
		duckdb_free(error);
		REQUIRE(state == DuckDBError);
		REQUIRE(message.find("Injected HLC WAL sync failure") != string::npos);
		RequireCommitHLC(connection, original);
	}
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		RequireCommitHLC(tester.connection, original);
		CommitHLC replacement;
		replacement.timestamp = 12345;
		replacement.sequence = 1;
		SetCommitHLC(tester.connection, replacement);
	}
	DeleteDatabase(path);
}

TEST_CASE("C API commit does not return an HLC when WAL sync fails", "[capi][commit_hlc][wal]") {
	auto path = TestCreatePath("atomic_commit_hlc_sync_failure.db");
	DeleteDatabase(path);
	CommitHLC original;
	{
		auto fs = make_uniq<CommitHLCFailingFileSystem>();
		auto &failing_fs = *fs;
		DBConfig config;
		config.file_system = make_uniq<VirtualFileSystem>(std::move(fs));
		config.options.checkpoint_on_shutdown = false;
		DuckDB db(path, &config);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("SET debug_skip_checkpoint_on_commit = true"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE atomic_sync_failure(i INTEGER)"));
		auto connection = reinterpret_cast<duckdb_connection>(&con);
		original = ReadCommitHLC(connection);
		REQUIRE_NO_FAIL(con.Query("BEGIN"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO atomic_sync_failure VALUES (1)"));
		failing_fs.fail_wal_sync = true;
		CommitHLC hlc;
		hlc.timestamp = 99;
		hlc.sequence = 99;
		bool has_hlc = true;
		char *error = nullptr;
		auto state = duckdb_commit_transaction(connection, &hlc.timestamp, &hlc.sequence, &has_hlc, &error);
		string message = error ? error : "";
		duckdb_free(error);
		REQUIRE(state == DuckDBError);
		REQUIRE(message.find("Injected HLC WAL sync failure") != string::npos);
		REQUIRE_FALSE(has_hlc);
		REQUIRE(hlc.timestamp == 0);
		REQUIRE(hlc.sequence == 0);
		RequireCommitHLC(connection, original);
	}
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		RequireCommitHLC(tester.connection, original);
		auto rows = tester.Query("SELECT count(*) FROM atomic_sync_failure");
		REQUIRE_NO_FAIL(*rows);
		REQUIRE(rows->Fetch<int64_t>(0, 0) == 0);
	}
	DeleteDatabase(path);
}

TEST_CASE("Commit HLC setter rejects concurrent checkpoints and disabled WAL writes", "[capi][commit_hlc]") {
	auto path = TestCreatePath("set_commit_hlc_checkpoint_guard.db");
	DeleteDatabase(path);
	{
		DuckDB db(path);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE set_hlc_checkpoint_guard(i INTEGER)"));
		REQUIRE_NO_FAIL(con.Query("SET debug_checkpoint_sleep_ms = 200"));
		auto attached =
		    db.instance->GetDatabaseManager().GetDatabase(DatabaseManager::GetDefaultDatabase(*con.context));
		REQUIRE(attached);
		auto &manager = DuckTransactionManager::Get(*attached);
		auto original = manager.GetCommitHLC();
		std::atomic<bool> done {false};
		bool failed = false;
		std::thread checkpoint([&]() {
			Connection checkpoint_con(db);
			failed = checkpoint_con.Query("CHECKPOINT")->HasError();
			done = true;
		});
		while (!manager.GetActiveCheckpoint().IsValid() && !done) {
			std::this_thread::yield();
		}
		auto overlapping = !done;
		char *error = nullptr;
		auto state = duckdb_set_commit_hlc(reinterpret_cast<duckdb_connection>(&con), 0, 0, &error);
		string message = error ? error : "";
		duckdb_free(error);
		checkpoint.join();
		REQUIRE(overlapping);
		REQUIRE_FALSE(failed);
		REQUIRE(state == DuckDBError);
		REQUIRE(message.find("checkpoint") != string::npos);
		RequireCommitHLC(reinterpret_cast<duckdb_connection>(&con), original);
	}
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(nullptr));
		REQUIRE_NO_FAIL(tester.Query("ATTACH '" + path + "' AS no_wal_hlc (RECOVERY_MODE NO_WAL_WRITES)"));
		REQUIRE_NO_FAIL(tester.Query("USE no_wal_hlc"));
		auto original = ReadCommitHLC(tester.connection);
		char *error = nullptr;
		auto state = duckdb_set_commit_hlc(tester.connection, 0, 0, &error);
		string message = error ? error : "";
		duckdb_free(error);
		REQUIRE(state == DuckDBError);
		REQUIRE(message.find("WAL writes are disabled") != string::npos);
		RequireCommitHLC(tester.connection, original);
	}
	DeleteDatabase(path);
}

TEST_CASE("Commit HLC clamps wall time and never resets its sequence", "[commit_hlc]") {
	CommitVersionManager manager;
	REQUIRE(manager.GetCommitHLC().timestamp == 0);
	REQUIRE(manager.GetCommitHLC().sequence == 0);
	auto first = manager.NextCommitHLC(1000);
	REQUIRE(first.timestamp == 1000);
	REQUIRE(first.sequence == 1);
	REQUIRE(manager.GetCommitHLC().sequence == 0);
	manager.DidCommitTransaction(2, first);
	manager.DidCommitTransaction(2, manager.NextCommitHLC(2000));
	REQUIRE(manager.GetCommitHLC().sequence == 1);
	REQUIRE(manager.GetVersion() == 1);
	auto backwards = manager.NextCommitHLC(500);
	REQUIRE(backwards.timestamp == 1000);
	REQUIRE(backwards.sequence == 2);
	manager.DidCommitTransaction(3, backwards);
	auto forwards = manager.NextCommitHLC(3000);
	REQUIRE(forwards.timestamp == 3000);
	REQUIRE(forwards.sequence == 3);
	manager.RestoreCommitHLC(forwards);
	manager.RestoreCommitHLC(first);
	REQUIRE(manager.GetCommitHLC().sequence == 3);
	CommitHLC exhausted;
	exhausted.timestamp = 3000;
	exhausted.sequence = NumericLimits<uint64_t>::Maximum();
	manager.RestoreCommitHLC(exhausted);
	REQUIRE_THROWS(manager.NextCommitHLC(4000));
	REQUIRE(manager.GetCommitHLC().sequence == exhausted.sequence);
}

TEST_CASE("C API commit HLC advances once per successful write transaction", "[capi][commit_hlc]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	RequireCommitHLC(tester.connection, CommitHLC());
	int64_t timestamp = -1;
	uint64_t sequence = 42;
	REQUIRE(duckdb_get_commit_hlc(nullptr, &timestamp, &sequence) == DuckDBError);
	REQUIRE(duckdb_get_commit_hlc(tester.connection, nullptr, &sequence) == DuckDBError);
	REQUIRE(duckdb_get_commit_hlc(tester.connection, &timestamp, nullptr) == DuckDBError);
	REQUIRE(timestamp == -1);
	REQUIRE(sequence == 42);

	auto before_us = Timestamp::GetEpochMicroSeconds(Timestamp::GetCurrentTimestamp());
	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE hlc_test(i INTEGER PRIMARY KEY)"));
	auto created = ReadCommitHLC(tester.connection);
	REQUIRE(created.sequence == 1);
	REQUIRE(created.timestamp >= before_us);
	REQUIRE(created.timestamp <= Timestamp::GetEpochMicroSeconds(Timestamp::GetCurrentTimestamp()));
	REQUIRE_NO_FAIL(tester.Query("BEGIN"));
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO hlc_test VALUES (1), (2)"));
	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE hlc_other(i INTEGER)"));
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO hlc_other VALUES (1)"));
	RequireCommitHLC(tester.connection, created);
	REQUIRE_NO_FAIL(tester.Query("COMMIT"));
	auto committed = ReadCommitHLC(tester.connection);
	REQUIRE(committed.sequence == created.sequence + 1);
	REQUIRE(committed.timestamp >= created.timestamp);

	REQUIRE_NO_FAIL(tester.Query("BEGIN"));
	REQUIRE_NO_FAIL(tester.Query("UPDATE hlc_test SET i = i + 10"));
	REQUIRE_NO_FAIL(tester.Query("ROLLBACK"));
	REQUIRE_NO_FAIL(tester.Query("BEGIN"));
	REQUIRE_NO_FAIL(tester.Query("SELECT * FROM hlc_test"));
	REQUIRE_NO_FAIL(tester.Query("COMMIT"));
	REQUIRE_NO_FAIL(tester.Query("BEGIN"));
	REQUIRE_NO_FAIL(tester.Query("COMMIT"));
	REQUIRE(tester.Query("INSERT INTO hlc_test VALUES (1)")->HasError());
	RequireCommitHLC(tester.connection, committed);
	REQUIRE_NO_FAIL(tester.Query("UPDATE hlc_test SET i = i + 10"));
	REQUIRE(ReadCommitHLC(tester.connection).sequence == committed.sequence + 1);
	REQUIRE_NO_FAIL(tester.Query("DELETE FROM hlc_test"));
	REQUIRE(ReadCommitHLC(tester.connection).sequence == committed.sequence + 2);
	REQUIRE_NO_FAIL(tester.Query("DROP TABLE hlc_test"));
	REQUIRE(ReadCommitHLC(tester.connection).sequence == committed.sequence + 3);
}

TEST_CASE("C API commit HLC follows the selected database", "[capi][commit_hlc]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE main_table(i INTEGER)"));
	auto main_hlc = ReadCommitHLC(tester.connection);
	REQUIRE_NO_FAIL(tester.Query("ATTACH ':memory:' AS other_hlc"));
	REQUIRE_NO_FAIL(tester.Query("USE other_hlc"));
	RequireCommitHLC(tester.connection, CommitHLC());
	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE other_table(i INTEGER)"));
	REQUIRE(ReadCommitHLC(tester.connection).sequence == 1);
	REQUIRE_NO_FAIL(tester.Query("USE memory"));
	RequireCommitHLC(tester.connection, main_hlc);
}

TEST_CASE("C API commit HLC survives WAL recovery and checkpoints", "[capi][commit_hlc]") {
	auto path = TestCreatePath("commit_hlc_recovery.db");
	DeleteDatabase(path);
	CommitHLC expected;
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		REQUIRE_NO_FAIL(tester.Query("PRAGMA disable_checkpoint_on_shutdown"));
		SECTION("Recover from WAL only") {
			REQUIRE_NO_FAIL(tester.Query("SET debug_skip_checkpoint_on_commit = true"));
		}
		SECTION("Recover from checkpoint and later WAL") {
			REQUIRE_NO_FAIL(tester.Query("CREATE TABLE checkpoint_table(i INTEGER)"));
			REQUIRE_NO_FAIL(tester.Query("CHECKPOINT"));
		}
		SECTION("Commit using an automatic checkpoint with WAL") {
			REQUIRE_NO_FAIL(tester.Query("SET checkpoint_threshold = '0B'"));
			REQUIRE_NO_FAIL(tester.Query("SET auto_checkpoint_skip_wal_threshold = 18446744073709551615"));
		}
		SECTION("Commit using an automatic checkpoint without WAL") {
			REQUIRE_NO_FAIL(tester.Query("SET checkpoint_threshold = '0B'"));
			REQUIRE_NO_FAIL(tester.Query("SET debug_skip_checkpoint_on_commit = false"));
			REQUIRE_NO_FAIL(tester.Query("SET auto_checkpoint_skip_wal_threshold = 0"));
		}
		REQUIRE_NO_FAIL(tester.Query("CREATE TABLE recovered_hlc(i INTEGER)"));
		REQUIRE_NO_FAIL(tester.Query("INSERT INTO recovered_hlc VALUES (42)"));
		expected = ReadCommitHLC(tester.connection);
		REQUIRE(expected.sequence >= 2);
	}
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		REQUIRE_NO_FAIL(tester.Query("PRAGMA disable_checkpoint_on_shutdown"));
		RequireCommitHLC(tester.connection, expected);
		REQUIRE_NO_FAIL(tester.Query("SELECT * FROM recovered_hlc"));
		RequireCommitHLC(tester.connection, expected);
	}
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		RequireCommitHLC(tester.connection, expected);
		REQUIRE_NO_FAIL(tester.Query("INSERT INTO recovered_hlc VALUES (43)"));
		auto next = ReadCommitHLC(tester.connection);
		REQUIRE(next.sequence == expected.sequence + 1);
		REQUIRE(next.timestamp >= expected.timestamp);
		expected = next;
		REQUIRE_NO_FAIL(tester.Query("CHECKPOINT"));
		RequireCommitHLC(tester.connection, expected);
	}
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		RequireCommitHLC(tester.connection, expected);
	}
	{
		CAPITester tester;
		duckdb_config config;
		REQUIRE(duckdb_create_config(&config) == DuckDBSuccess);
		REQUIRE(duckdb_set_config(config, "access_mode", "READ_ONLY") == DuckDBSuccess);
		auto state = duckdb_open_ext(path.c_str(), &tester.database, config, nullptr);
		duckdb_destroy_config(&config);
		REQUIRE(state == DuckDBSuccess);
		REQUIRE(duckdb_connect(tester.database, &tester.connection) == DuckDBSuccess);
		RequireCommitHLC(tester.connection, expected);
	}
	DeleteDatabase(path);
}

TEST_CASE("HLC exhaustion rolls back staged WAL data", "[commit_hlc]") {
	auto path = TestCreatePath("commit_hlc_exhausted.db");
	DeleteDatabase(path);
	CommitHLC durable;
	{
		DuckDB db(path);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE exhausted_hlc(i INTEGER)"));
		auto attached =
		    db.instance->GetDatabaseManager().GetDatabase(DatabaseManager::GetDefaultDatabase(*con.context));
		REQUIRE(attached);
		auto &manager = DuckTransactionManager::Get(*attached);
		durable = manager.GetCommitHLC();
		auto exhausted = durable;
		exhausted.sequence = NumericLimits<uint64_t>::Maximum();
		manager.RestoreCommitHLC(exhausted);
		auto result = con.Query("INSERT INTO exhausted_hlc VALUES (1)");
		REQUIRE(result->HasError());
		REQUIRE(result->GetError().find("commit HLC sequence exhausted") != string::npos);
		REQUIRE(manager.GetCommitHLC().sequence == exhausted.sequence);
		result = con.Query("SELECT count(*) FROM exhausted_hlc");
		REQUIRE_NO_FAIL(*result);
		REQUIRE(CHECK_COLUMN(result, 0, {0}));
	}
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		RequireCommitHLC(tester.connection, durable);
		auto result = tester.Query("SELECT count(*) FROM exhausted_hlc");
		REQUIRE_NO_FAIL(*result);
		REQUIRE(result->Fetch<int64_t>(0, 0) == 0);
	}
	DeleteDatabase(path);
}

TEST_CASE("A concurrent checkpoint stores the HLC of its data snapshot", "[commit_hlc]") {
	auto path = TestCreatePath("commit_hlc_concurrent_checkpoint.db");
	auto snapshot_path = TestCreatePath("commit_hlc_checkpoint_snapshot.db");
	DeleteDatabase(path);
	DeleteDatabase(snapshot_path);
	CommitHLC checkpoint_hlc;
	CommitHLC latest_hlc;
	{
		DuckDB db(path);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE_NO_FAIL(con.Query("SET checkpoint_threshold = '1GB'"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE checkpoint_hlc(i INTEGER)"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO checkpoint_hlc VALUES (1)"));
		REQUIRE_NO_FAIL(con.Query("SET debug_checkpoint_sleep_ms = 200"));
		auto attached =
		    db.instance->GetDatabaseManager().GetDatabase(DatabaseManager::GetDefaultDatabase(*con.context));
		REQUIRE(attached);
		auto &manager = DuckTransactionManager::Get(*attached);
		checkpoint_hlc = manager.GetCommitHLC();
		std::atomic<bool> done {false};
		bool checkpoint_failed = false;
		std::thread checkpoint([&]() {
			Connection checkpoint_con(db);
			checkpoint_failed = checkpoint_con.Query("CHECKPOINT")->HasError();
			done = true;
		});
		while (!manager.GetActiveCheckpoint().IsValid() && !done) {
			std::this_thread::yield();
		}
		bool overlapped = !done;
		auto insert = con.Query("INSERT INTO checkpoint_hlc VALUES (2)");
		checkpoint.join();
		REQUIRE(overlapped);
		REQUIRE_FALSE(checkpoint_failed);
		REQUIRE_NO_FAIL(*insert);
		latest_hlc = manager.GetCommitHLC();
		REQUIRE(latest_hlc.sequence == checkpoint_hlc.sequence + 1);
	}
	{
		std::ifstream source(path, std::ios::binary);
		std::ofstream target(snapshot_path, std::ios::binary);
		target << source.rdbuf();
		REQUIRE(source.good());
		REQUIRE(target.good());
	}
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(snapshot_path.c_str()));
		RequireCommitHLC(tester.connection, checkpoint_hlc);
		auto result = tester.Query("SELECT count(*) FROM checkpoint_hlc");
		REQUIRE_NO_FAIL(*result);
		REQUIRE(result->Fetch<int64_t>(0, 0) == 1);
	}
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		RequireCommitHLC(tester.connection, latest_hlc);
		auto result = tester.Query("SELECT count(*) FROM checkpoint_hlc");
		REQUIRE_NO_FAIL(*result);
		REQUIRE(result->Fetch<int64_t>(0, 0) == 2);
	}
	DeleteDatabase(path);
	DeleteDatabase(snapshot_path);
}

TEST_CASE("An incomplete WAL commit does not advance recovered HLC", "[capi][commit_hlc]") {
	auto path = TestCreatePath("commit_hlc_torn_wal.db");
	DeleteDatabase(path);
	CommitHLC expected;
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		REQUIRE_NO_FAIL(tester.Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE_NO_FAIL(tester.Query("SET debug_skip_checkpoint_on_commit = true"));
		REQUIRE_NO_FAIL(tester.Query("CREATE TABLE torn_hlc(i INTEGER)"));
		REQUIRE_NO_FAIL(tester.Query("INSERT INTO torn_hlc VALUES (1)"));
		expected = ReadCommitHLC(tester.connection);
		REQUIRE_NO_FAIL(tester.Query("INSERT INTO torn_hlc VALUES (2)"));
		REQUIRE(ReadCommitHLC(tester.connection).sequence == expected.sequence + 1);
	}
	{
		auto fs = FileSystem::CreateLocal();
		auto wal = fs->OpenFile(path + ".wal", FileFlags::FILE_FLAGS_WRITE);
		fs->Truncate(*wal, fs->GetFileSize(*wal) - 1);
	}
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		RequireCommitHLC(tester.connection, expected);
		auto result = tester.Query("SELECT count(*) FROM torn_hlc");
		REQUIRE_NO_FAIL(*result);
		REQUIRE(result->Fetch<int64_t>(0, 0) == 1);
	}
	DeleteDatabase(path);
}

TEST_CASE("Concurrent commits share a coherent database HLC", "[capi][commit_hlc]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE concurrent_hlc(i INTEGER)"));
	auto initial = ReadCommitHLC(tester.connection);
	std::atomic<bool> failed {false};
	std::atomic<idx_t> finished {0};
	duckdb::vector<std::thread> writers;
	for (idx_t t = 0; t < 4; t++) {
		writers.emplace_back([&]() {
			duckdb_connection connection = nullptr;
			if (duckdb_connect(tester.database, &connection) != DuckDBSuccess) {
				failed = true;
			} else {
				for (idx_t i = 0; i < 25; i++) {
					if (duckdb_query(connection, "INSERT INTO concurrent_hlc VALUES (1)", nullptr) != DuckDBSuccess) {
						failed = true;
						break;
					}
				}
				duckdb_disconnect(&connection);
			}
			finished++;
		});
	}
	auto previous = initial;
	while (finished < 4) {
		CommitHLC current;
		if (duckdb_get_commit_hlc(tester.connection, &current.timestamp, &current.sequence) != DuckDBSuccess ||
		    current.timestamp < previous.timestamp || current.sequence < previous.sequence ||
		    (current.sequence == previous.sequence && current.timestamp != previous.timestamp)) {
			failed = true;
		}
		previous = current;
		std::this_thread::yield();
	}
	for (auto &writer : writers) {
		writer.join();
	}
	REQUIRE_FALSE(failed.load());
	REQUIRE(ReadCommitHLC(tester.connection).sequence == initial.sequence + 100);
}

TEST_CASE("Batch column versions preserve ordering and scalar behavior", "[capi][cAnybaseApi]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	REQUIRE_NO_FAIL(tester.Query("CREATE SCHEMA versions_schema"));
	REQUIRE_NO_FAIL(
	    tester.Query("CREATE TABLE versions_schema.versions(i INTEGER, v INTEGER, \"caf\xC3\xA9\" INTEGER)"));
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO versions_schema.versions VALUES (1, 2, 3)"));
	REQUIRE_NO_FAIL(tester.Query("UPDATE versions_schema.versions SET v = 4"));

	const char *columns[] = {"v", "I", "caf\xC3\xA9", "missing", "v"};
	idx_t versions[5] = {};
	idx_t table_version = 0;
	char *error = nullptr;
	REQUIRE(duckdb_get_table_and_column_versions(tester.connection, "versions_schema", "versions", columns, 5, versions,
	                                             &table_version, &error) == DuckDBSuccess);
	REQUIRE(error == nullptr);
	REQUIRE(table_version == duckdb_get_table_version(tester.connection, "versions_schema", "versions", &error));
	REQUIRE(error == nullptr);
	REQUIRE(table_version > 0);
	for (idx_t i = 0; i < 5; i++) {
		REQUIRE(versions[i] ==
		        duckdb_get_column_version(tester.connection, "versions_schema", "versions", columns[i], &error));
		REQUIRE(error == nullptr);
	}
	REQUIRE(versions[0] > versions[1]);
	REQUIRE(versions[0] == versions[4]);
	REQUIRE(versions[3] == 0);

	duckdb::vector<const char *> many_columns(4096, "v");
	duckdb::vector<idx_t> many_versions(many_columns.size());
	REQUIRE(duckdb_get_table_and_column_versions(tester.connection, "versions_schema", "versions", many_columns.data(),
	                                             many_columns.size(), many_versions.data(), &table_version,
	                                             &error) == DuckDBSuccess);
	REQUIRE(error == nullptr);
	for (auto version : many_versions) {
		REQUIRE(version == versions[0]);
	}
}

TEST_CASE("Batch column versions use one transaction and reuse active transactions", "[capi][cAnybaseApi]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE versions(i INTEGER, v INTEGER)"));
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO versions VALUES (1, 2)"));
	auto &context = *reinterpret_cast<Connection *>(tester.connection)->context;
	auto transaction_id = [&]() {
		transaction_t id = 0;
		context.RunFunctionInTransaction([&]() {
			auto &catalog = Catalog::GetCatalog(context, INVALID_CATALOG);
			id = DuckTransaction::Get(context, catalog).GetTransactionId();
		});
		return id;
	};
	const char *columns[] = {"v", "i", "v", "missing"};
	idx_t versions[4];
	idx_t table_version = 0;
	auto before = transaction_id();
	REQUIRE(duckdb_get_table_and_column_versions(tester.connection, nullptr, "versions", columns, 4, versions,
	                                             &table_version, nullptr) == DuckDBSuccess);
	REQUIRE_FALSE(context.transaction.HasActiveTransaction());
	REQUIRE(transaction_id() == before + 2);
	REQUIRE(table_version == 1);
	before = transaction_id();
	table_version = 0;
	REQUIRE(duckdb_get_table_and_column_versions(tester.connection, nullptr, "versions", nullptr, 0, nullptr,
	                                             &table_version, nullptr) == DuckDBSuccess);
	REQUIRE(transaction_id() == before + 2);
	REQUIRE_FALSE(context.transaction.HasActiveTransaction());
	REQUIRE(table_version == 1);

	REQUIRE_NO_FAIL(tester.Query("BEGIN"));
	auto active_id = transaction_id();
	REQUIRE_NO_FAIL(tester.Query("UPDATE versions SET v = 99"));
	REQUIRE(duckdb_get_table_and_column_versions(tester.connection, "", "versions", columns, 4, versions,
	                                             &table_version, nullptr) == DuckDBSuccess);
	REQUIRE(context.transaction.HasActiveTransaction());
	REQUIRE_FALSE(context.transaction.IsAutoCommit());
	REQUIRE(transaction_id() == active_id);
	REQUIRE(versions[0] == 1);
	REQUIRE(table_version == 1);
	REQUIRE_NO_FAIL(tester.Query("ROLLBACK"));
	auto result = tester.Query("SELECT v FROM versions");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<int32_t>(0, 0) == 2);

	REQUIRE_NO_FAIL(tester.Query("UPDATE versions SET v = 100"));
	REQUIRE(duckdb_get_table_and_column_versions(tester.connection, nullptr, "versions", columns, 4, versions,
	                                             &table_version, nullptr) == DuckDBSuccess);
	REQUIRE(table_version == 2);
	REQUIRE(versions[0] == 2);
	REQUIRE(versions[1] == 1);
}

TEST_CASE("Batch column version errors leave output unchanged", "[capi][cAnybaseApi]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE versions(i INTEGER, g INTEGER GENERATED ALWAYS AS (i + 1))"));
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO versions(i) VALUES (1)"));
	const char *columns[] = {"i", "g"};
	const char *null_column[] = {"i", nullptr};
	idx_t versions[] = {123, 456};
	idx_t table_version = 789;
	auto expect_error = [&](duckdb_connection connection, const char *table, const char *const *names, idx_t *output) {
		char *error = nullptr;
		auto state =
		    duckdb_get_table_and_column_versions(connection, nullptr, table, names, 2, output, &table_version, &error);
		string message = error ? error : "";
		duckdb_free(error);
		INFO(message);
		REQUIRE(state == DuckDBError);
		REQUIRE_FALSE(message.empty());
		REQUIRE(versions[0] == 123);
		REQUIRE(versions[1] == 456);
		REQUIRE(table_version == 789);
	};
	expect_error(nullptr, "versions", columns, versions);
	expect_error(tester.connection, nullptr, columns, versions);
	expect_error(tester.connection, "versions", nullptr, versions);
	expect_error(tester.connection, "versions", columns, nullptr);
	expect_error(tester.connection, "versions", null_column, versions);
	expect_error(tester.connection, "missing_table", columns, versions);
	expect_error(tester.connection, "versions", columns, versions);
	REQUIRE(duckdb_get_table_and_column_versions(tester.connection, nullptr, "missing_table", columns, 2, versions,
	                                             &table_version, nullptr) == DuckDBError);
	char *empty_error = nullptr;
	REQUIRE(duckdb_get_table_and_column_versions(tester.connection, nullptr, "missing_table", nullptr, 0, nullptr,
	                                             &table_version, &empty_error) == DuckDBError);
	REQUIRE(empty_error != nullptr);
	duckdb_free(empty_error);
	REQUIRE(table_version == 789);
	char *null_output_error = nullptr;
	REQUIRE(duckdb_get_table_and_column_versions(tester.connection, nullptr, "versions", columns, 2, versions, nullptr,
	                                             &null_output_error) == DuckDBError);
	REQUIRE(null_output_error != nullptr);
	duckdb_free(null_output_error);
	REQUIRE(versions[0] == 123);
	REQUIRE(versions[1] == 456);
	auto &context = *reinterpret_cast<Connection *>(tester.connection)->context;
	REQUIRE_FALSE(context.transaction.HasActiveTransaction());

	char previous_message[] = "previous message";
	char *error = previous_message;
	const char *physical_column[] = {"i"};
	REQUIRE(duckdb_get_table_and_column_versions(tester.connection, nullptr, "versions", physical_column, 1, versions,
	                                             &table_version, &error) == DuckDBSuccess);
	REQUIRE(error == nullptr);
	REQUIRE(versions[0] == 1);
	REQUIRE(versions[1] == 456);
	REQUIRE(table_version == 1);
}

TEST_CASE("Test Insert version isolation", "[capi]") {
	duckdb_database db;
	duckdb_connection con;
	duckdb_connection con2;
	duckdb_result result;

	idx_t tableVersion = 0;
	idx_t vColumnVersion = 0;
	idx_t iColumnVersion = 0;
	idx_t xColumnVersion = 0;

	REQUIRE(duckdb_open(nullptr, &db) != DuckDBError);
	REQUIRE(duckdb_connect(db, &con) != DuckDBError);
	REQUIRE(duckdb_connect(db, &con2) != DuckDBError);

	// REQUIRE(duckdb_query(con, "CREATE SCHEMA FOO;", NULL) != DuckDBError);
	REQUIRE(duckdb_query(con, "CREATE TABLE FOO(i INTEGER unique, v INTEGER DEFAULT 5, x INTEGER default 22);", NULL) !=
	        DuckDBError);
	REQUIRE(duckdb_query(con, "Insert INTO FOO VALUES (1, 5, 22), (2, 5, 22);", NULL) != DuckDBError);

	REQUIRE(duckdb_query(con, "Begin Transaction", NULL) != DuckDBError);
	REQUIRE(duckdb_query(con, "Insert INTO FOO VALUES (3, 5, 22), (4, 5, 22);", NULL) != DuckDBError);
	REQUIRE(duckdb_query(con, "select * from FOO", NULL) != DuckDBError);
	REQUIRE(duckdb_query(con, "INSERT INTO FOO values (1, 5, 22) on conflict do update set v = 10;", NULL) !=
	        DuckDBError);
	REQUIRE(duckdb_query(con, "INSERT INTO FOO values (2, 5, 22) on conflict do update set x = 15;", NULL) !=
	        DuckDBError);

	tableVersion = duckdb_get_table_version(con, "", "FOO", nullptr);
	vColumnVersion = duckdb_get_column_version(con, "", "FOO", "v", nullptr);
	iColumnVersion = duckdb_get_column_version(con, "", "FOO", "i", nullptr);
	xColumnVersion = duckdb_get_column_version(con, "", "FOO", "x", nullptr);
	REQUIRE(tableVersion == 1);
	REQUIRE(iColumnVersion == 1);
	REQUIRE(vColumnVersion == 1);
	REQUIRE(xColumnVersion == 1);

	REQUIRE(duckdb_query(con, "commit", NULL) != DuckDBError);
	REQUIRE(duckdb_query(con, "select * from FOO", &result) != DuckDBError);

	tableVersion = duckdb_get_table_version(con, "", "FOO", nullptr);
	vColumnVersion = duckdb_get_column_version(con, "", "FOO", "v", nullptr);
	iColumnVersion = duckdb_get_column_version(con, "", "FOO", "i", nullptr);
	xColumnVersion = duckdb_get_column_version(con, "", "FOO", "x", nullptr);
	REQUIRE(tableVersion == 2);
	REQUIRE(iColumnVersion == 2);
	REQUIRE(vColumnVersion == 2);
	REQUIRE(xColumnVersion == 2);

	tableVersion = duckdb_get_table_version(con, "", "FOO", nullptr);
	vColumnVersion = duckdb_get_column_version(con2, "", "FOO", "v", nullptr);
	iColumnVersion = duckdb_get_column_version(con, "", "FOO", "i", nullptr);
	xColumnVersion = duckdb_get_column_version(con, "", "FOO", "x", nullptr);
	REQUIRE(tableVersion == 2);
	REQUIRE(iColumnVersion == 2);
	REQUIRE(vColumnVersion == 2);
	REQUIRE(xColumnVersion == 2);

	duckdb_destroy_result(&result);
	duckdb_disconnect(&con);
	duckdb_disconnect(&con2);
	duckdb_close(&db);
}

TEST_CASE("Get table row count", "[capi]") {
	duckdb_database db;
	duckdb_connection con;

	idx_t row_count = 0;

	REQUIRE(duckdb_open(nullptr, &db) != DuckDBError);
	REQUIRE(duckdb_connect(db, &con) != DuckDBError);

	REQUIRE(duckdb_query(con, "CREATE TABLE FOO(i INTEGER unique, v INTEGER DEFAULT 5, x INTEGER default 22);", NULL) !=
	        DuckDBError);
	REQUIRE(duckdb_query(con, "Insert INTO FOO VALUES (1, 5, 22), (2, 5, 22);", NULL) != DuckDBError);

	row_count = duckdb_estimated_row_count(con, nullptr, nullptr, "FOO", nullptr);
	REQUIRE(row_count == 2);

	REQUIRE(duckdb_query(con, "Insert INTO FOO VALUES (3, 5, 22), (4, 5, 22);", NULL) != DuckDBError);

	row_count = duckdb_estimated_row_count(con, nullptr, nullptr, "FOO", nullptr);
	REQUIRE(row_count == 4);

	duckdb_disconnect(&con);
	duckdb_close(&db);
}

TEST_CASE("Estimated table row count excludes committed deletes", "[capi][cAnybaseApi]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE live_rows(i INTEGER)"));
	auto estimate = [&]() {
		char *error = nullptr;
		auto count = duckdb_estimated_row_count(tester.connection, nullptr, nullptr, "live_rows", &error);
		string message = error ? error : "";
		duckdb_free(error);
		INFO(message);
		REQUIRE(message.empty());
		return count;
	};
	REQUIRE(estimate() == 0);
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO live_rows SELECT range FROM range(1000)"));
	REQUIRE(estimate() == 1000);
	REQUIRE_NO_FAIL(tester.Query("DELETE FROM live_rows WHERE i < 400"));
	REQUIRE(estimate() == 600);

	// Local inserts and uncommitted deletes do not affect the committed live-row estimate.
	REQUIRE_NO_FAIL(tester.Query("BEGIN"));
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO live_rows VALUES (1000), (1001)"));
	REQUIRE_NO_FAIL(tester.Query("DELETE FROM live_rows WHERE i < 500 OR i = 1001"));
	REQUIRE(estimate() == 600);
	REQUIRE_NO_FAIL(tester.Query("ROLLBACK"));
	REQUIRE(estimate() == 600);

	// The estimate uses current committed deletes, not an older reader's snapshot.
	CAPITester reader;
	REQUIRE(duckdb_connect(tester.database, &reader.connection) == DuckDBSuccess);
	REQUIRE_NO_FAIL(reader.Query("BEGIN"));
	auto snapshot = reader.Query("SELECT count(*) FROM live_rows");
	REQUIRE_NO_FAIL(*snapshot);
	REQUIRE(snapshot->Fetch<int64_t>(0, 0) == 600);
	REQUIRE_NO_FAIL(tester.Query("DELETE FROM live_rows WHERE i < 500"));
	REQUIRE(estimate() == 500);
	REQUIRE(duckdb_estimated_row_count(reader.connection, nullptr, nullptr, "live_rows", nullptr) == 500);
	snapshot = reader.Query("SELECT count(*) FROM live_rows");
	REQUIRE_NO_FAIL(*snapshot);
	REQUIRE(snapshot->Fetch<int64_t>(0, 0) == 600);
	REQUIRE_NO_FAIL(reader.Query("ROLLBACK"));
	REQUIRE_NO_FAIL(tester.Query("DELETE FROM live_rows"));
	REQUIRE(estimate() == 0);
}

TEST_CASE("Estimated table row count loads persisted deletes", "[capi][cAnybaseApi]") {
	auto path = TestCreatePath("estimated_live_rows.db");
	DeleteDatabase(path);
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		// Keep an index so checkpointing does not simply vacuum away all deleted slots.
		REQUIRE_NO_FAIL(tester.Query("CREATE TABLE live_rows(i BIGINT PRIMARY KEY)"));
		REQUIRE_NO_FAIL(tester.Query("INSERT INTO live_rows SELECT range FROM range(300000)"));
		REQUIRE_NO_FAIL(tester.Query("DELETE FROM live_rows WHERE i % 3 = 0"));
		REQUIRE(duckdb_estimated_row_count(tester.connection, nullptr, nullptr, "live_rows", nullptr) == 200000);
		REQUIRE_NO_FAIL(tester.Query("CHECKPOINT"));
	}
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		// Count before running SELECT so the API itself must load persisted deletion metadata.
		REQUIRE(duckdb_estimated_row_count(tester.connection, nullptr, nullptr, "live_rows", nullptr) == 200000);
		auto actual = tester.Query("SELECT count(*) FROM live_rows");
		REQUIRE_NO_FAIL(*actual);
		REQUIRE(actual->Fetch<int64_t>(0, 0) == 200000);
		REQUIRE_NO_FAIL(tester.Query("INSERT INTO live_rows VALUES (300001)"));
		REQUIRE(duckdb_estimated_row_count(tester.connection, nullptr, nullptr, "live_rows", nullptr) == 200001);
	}
	DeleteDatabase(path);
}

TEST_CASE("Ensure begin transaction succeeds", "[cAnybaseApi]") {
	duckdb_database db;
	duckdb_connection con;

	REQUIRE(duckdb_open(nullptr, &db) != DuckDBError);
	REQUIRE(duckdb_connect(db, &con) != DuckDBError);

	REQUIRE(duckdb_begin_transaction(con, 1234, 1, nullptr) != DuckDBError);
	REQUIRE(duckdb_query(con, "commit;", NULL) != DuckDBError);

	duckdb_disconnect(&con);
	duckdb_close(&db);
}

TEST_CASE("Ensure calling begin twice causes an exception", "[cAnybaseApi]") {
	duckdb_database db;
	duckdb_connection con;

	REQUIRE(duckdb_open(nullptr, &db) != DuckDBError);
	REQUIRE(duckdb_connect(db, &con) != DuckDBError);

	REQUIRE(duckdb_begin_transaction(con, 1234, 1, nullptr) != DuckDBError);
	REQUIRE(duckdb_begin_transaction(con, 5432, 2, nullptr) == DuckDBError);

	duckdb_disconnect(&con);
	duckdb_close(&db);
}

TEST_CASE("Ensure calling begin called twice by two different interfaces causes an exception", "[cAnybaseApi]") {
	duckdb_database db;
	duckdb_connection con;

	REQUIRE(duckdb_open(nullptr, &db) != DuckDBError);
	REQUIRE(duckdb_connect(db, &con) != DuckDBError);

	REQUIRE(duckdb_begin_transaction(con, 1234, 1, nullptr) != DuckDBError);
	REQUIRE(duckdb_query(con, "begin;", NULL) == DuckDBError);

	duckdb_disconnect(&con);
	duckdb_close(&db);
}

TEST_CASE("Append C-Arrow Table", "[cAnybaseApi]") {
	duckdb_database db;
	duckdb_connection con;
	duckdb_result result;
	duckdb_result append_result;
	auto *arrow_array = new ArrowArray();
	ArrowSchema arrow_schema;

	REQUIRE(duckdb_open(nullptr, &db) != DuckDBError);
	REQUIRE(duckdb_connect(db, &con) != DuckDBError);

	REQUIRE(duckdb_query(con, "CREATE TABLE FOO(i INTEGER PRIMARY KEY, v INTEGER, x INTEGER);", nullptr) !=
	        DuckDBError);
	REQUIRE(duckdb_query(con, "CREATE TABLE BAR(i INTEGER PRIMARY KEY, v INTEGER, x INTEGER);", nullptr) !=
	        DuckDBError);
	REQUIRE(duckdb_query(con, "Insert INTO FOO VALUES (1, 5, 22), (2, 5, 22);", nullptr) != DuckDBError);

	REQUIRE((duckdb_query(con, "BEGIN TRANSACTION", nullptr) != DuckDBError));
	REQUIRE((duckdb_query(con, "SELECT * FROM FOO;", &result) != DuckDBError));

	auto count = duckdb_result_chunk_count(result);
	auto chunks = new duckdb_data_chunk[count];

	for (auto i = 0UL; i < count; i++) {
		chunks[i] = duckdb_result_get_chunk(result, i);
	}

	auto column_count = duckdb_data_chunk_get_column_count(chunks[0]);
	auto *types = new duckdb_logical_type[column_count];

	for (auto i = 0UL; i < column_count; i++) {
		types[i] = duckdb_vector_get_column_type(duckdb_data_chunk_get_vector(chunks[0], i));
	}

	duckdb_arrow_options arrow_options;
	duckdb_connection_get_arrow_options(con, &arrow_options);
	const char *column_names[3];
	column_names[0] = "i";
	column_names[1] = "v";
	column_names[2] = "x";

	duckdb_appender appender;
	duckdb_merger_create(con, nullptr, "BAR", &appender);
	duckdb_appender_add_column(appender, "i");
	duckdb_appender_add_column(appender, "v");
	duckdb_appender_add_column(appender, "x");
	REQUIRE(duckdb_data_chunks_to_arrow_array(result, chunks, count, (duckdb_arrow_array *)&arrow_array) ==
	        DuckDBSuccess);
	REQUIRE(duckdb_to_arrow_schema(arrow_options, types, column_names, column_count, &arrow_schema) == nullptr);
	REQUIRE(duckdb_append_arrow(con, appender, arrow_array, &arrow_schema) == nullptr);
	REQUIRE(duckdb_appender_close(appender) == DuckDBSuccess);

	REQUIRE((duckdb_query(con, "COMMIT", nullptr) != DuckDBError));
	REQUIRE((duckdb_query(con, "FORCE CHECKPOINT", nullptr) != DuckDBError));

	REQUIRE((duckdb_query(con, "SELECT * FROM BAR;", &append_result) != DuckDBError));

	auto chunk = duckdb_result_get_chunk(append_result, 0);
	REQUIRE(chunk != nullptr);
	auto data_chunk = reinterpret_cast<duckdb::DataChunk *>(chunk);
	REQUIRE(data_chunk->GetValue(0, 0) == 1);
	REQUIRE(data_chunk->GetValue(1, 0) == 5);
	REQUIRE(data_chunk->GetValue(2, 0) == 22);

	REQUIRE(data_chunk->GetValue(0, 1) == 2);
	REQUIRE(data_chunk->GetValue(1, 1) == 5);
	REQUIRE(data_chunk->GetValue(2, 1) == 22);

	REQUIRE(duckdb_appender_destroy(&appender) == DuckDBSuccess);
	duckdb_destroy_arrow_options(&arrow_options);
	duckdb_destroy_data_chunk(&chunk);
	if (arrow_schema.release) {
		arrow_schema.release(&arrow_schema);
	}
	if (arrow_array->release) {
		arrow_array->release(arrow_array);
	}
	for (auto i = 0UL; i < column_count; i++) {
		duckdb_destroy_logical_type(&types[i]);
	}
	delete[] types;
	delete arrow_array;
	for (auto i = 0UL; i < count; i++) {
		duckdb_destroy_data_chunk(&chunks[i]);
	}
	delete[] chunks;
	duckdb_destroy_result(&result);
	duckdb_destroy_result(&append_result);
	duckdb_disconnect(&con);
	duckdb_close(&db);
}

// TEST_CASE("Test Update version isolation", "[cAnybaseApi]") {
//
// 	duckdb_database db;
// 	duckdb_connection con;
// 	duckdb_connection con2;
// 	duckdb_result result;
//
// 	idx_t tableVersion = 0;
// 	idx_t vColumnVersion = 0;
// 	idx_t iColumnVersion = 0;
// 	idx_t xColumnVersion = 0;
//
// 	REQUIRE(duckdb_open(nullptr, &db) != DuckDBError);
// 	REQUIRE(duckdb_connect(db, &con) != DuckDBError);
// 	REQUIRE(duckdb_connect(db, &con2) != DuckDBError);
//
// 	// REQUIRE(duckdb_query(con, "CREATE SCHEMA FOO;", NULL) != DuckDBError);
// 	REQUIRE(duckdb_query(con, "CREATE TABLE FOO(i INTEGER unique, v INTEGER DEFAULT 5, x INTEGER default 22);", NULL) !=
// DuckDBError); 	REQUIRE(duckdb_query(con, "Insert INTO FOO VALUES (1, 5, 22), (2, 5, 22);", NULL) != DuckDBError);
//
// 	REQUIRE(duckdb_query(con, "Begin Transaction", NULL) != DuckDBError);
// 	REQUIRE(duckdb_query(con, "update FOO set v = 22 where i = 1;", NULL) != DuckDBError);
//
// 	tableVersion = duckdb_get_table_version(con, "", "FOO", nullptr);
// 	vColumnVersion = duckdb_get_column_version(con, "", "FOO", "v", nullptr);
// 	iColumnVersion = duckdb_get_column_version(con, "", "FOO", "i", nullptr);
// 	xColumnVersion = duckdb_get_column_version(con, "", "FOO", "x", nullptr);
// 	REQUIRE(tableVersion == 1);
// 	REQUIRE(iColumnVersion == 1);
// 	REQUIRE(vColumnVersion == 1);
// 	REQUIRE(xColumnVersion == 1);
// 	REQUIRE(duckdb_query(con, "commit", NULL) != DuckDBError);
// 	REQUIRE(duckdb_query(con, "select * from FOO", &result) != DuckDBError);
//
//
// 	tableVersion = duckdb_get_table_version(con, "", "FOO", nullptr);
// 	vColumnVersion = duckdb_get_column_version(con, "", "FOO", "v", nullptr);
// 	iColumnVersion = duckdb_get_column_version(con, "", "FOO", "i", nullptr);
// 	xColumnVersion = duckdb_get_column_version(con, "", "FOO", "x", nullptr);
// 	REQUIRE(tableVersion == 2);
// 	REQUIRE(iColumnVersion == 1);
// 	REQUIRE(vColumnVersion == 2);
// 	REQUIRE(xColumnVersion == 1);
//
// 	// duckdb_destroy_result(&result);
// 	// duckdb_disconnect(&con);
// 	// duckdb_disconnect(&con2);
// 	// duckdb_close(&db);
// }
//
// TEST_CASE("Test rollback", "[cAnybaseApi]") {
// 	duckdb_database db;
// 	duckdb_connection con;
// 	duckdb_connection con2;
// 	duckdb_result result;
//
// 	idx_t tableVersion = 0;
// 	idx_t vColumnVersion = 0;
// 	idx_t iColumnVersion = 0;
// 	idx_t xColumnVersion = 0;
//
// 	REQUIRE(duckdb_open(nullptr, &db) != DuckDBError);
// 	REQUIRE(duckdb_connect(db, &con) != DuckDBError);
// 	REQUIRE(duckdb_connect(db, &con2) != DuckDBError);
//
// 	REQUIRE(duckdb_query(con, "CREATE SCHEMA FOO;", NULL) != DuckDBError);
// 	REQUIRE(duckdb_query(con, "CREATE TABLE FOO.FOO(i INTEGER unique, v INTEGER DEFAULT 5, x INTEGER default 22);",
// NULL) != DuckDBError); 	REQUIRE(duckdb_query(con, "Insert INTO FOO.FOO VALUES (1, 5, 22), (2, 5, 22);", NULL) !=
// DuckDBError);
//
// 	REQUIRE(duckdb_query(con, "Begin Transaction", NULL) != DuckDBError);
// 	REQUIRE(duckdb_query(con, "Insert INTO FOO.FOO VALUES (3, 5, 22), (4, 5, 22);", NULL) != DuckDBError);
// 	REQUIRE(duckdb_query(con, "select * from FOO.FOO", NULL) != DuckDBError);
// 	REQUIRE(duckdb_query(con, "INSERT INTO FOO.FOO values (1, 5, 22) on conflict do update set v = 10;", NULL) !=
// DuckDBError); 	REQUIRE(duckdb_query(con, "INSERT INTO FOO.FOO values (2, 5, 22) on conflict do update set x = 15;",
// NULL) != DuckDBError);
//
// 	tableVersion = duckdb_get_table_version(con, "FOO", "FOO", nullptr);
// 	vColumnVersion = duckdb_get_column_version(con, "FOO", "FOO", "v", nullptr);
// 	iColumnVersion = duckdb_get_column_version(con, "FOO", "FOO", "i", nullptr);
// 	xColumnVersion = duckdb_get_column_version(con, "FOO", "FOO", "x", nullptr);
// 	REQUIRE(tableVersion == 1);
// 	REQUIRE(iColumnVersion == 1);
// 	REQUIRE(vColumnVersion == 1);
// 	REQUIRE(xColumnVersion == 1);
//
//
// 	REQUIRE(duckdb_query(con, "rollback", NULL) != DuckDBError);
// 	REQUIRE(duckdb_query(con, "select * from FOO.FOO", &result) != DuckDBError);
//
// 	tableVersion = duckdb_get_table_version(con, "FOO", "FOO", nullptr);
// 	vColumnVersion = duckdb_get_column_version(con, "FOO", "FOO", "v", nullptr);
// 	iColumnVersion = duckdb_get_column_version(con, "FOO", "FOO", "i", nullptr);
// 	xColumnVersion = duckdb_get_column_version(con, "FOO", "FOO", "x", nullptr);
// 	REQUIRE(tableVersion == 1);
// 	REQUIRE(iColumnVersion == 1);
// 	REQUIRE(vColumnVersion == 1);
// 	REQUIRE(xColumnVersion == 1);
//
// 	tableVersion = duckdb_get_table_version(con, "FOO", "FOO", nullptr);
// 	vColumnVersion = duckdb_get_column_version(con2, "FOO", "FOO", "v", nullptr);
// 	iColumnVersion = duckdb_get_column_version(con, "FOO", "FOO", "i", nullptr);
// 	xColumnVersion = duckdb_get_column_version(con, "FOO", "FOO", "x", nullptr);
// 	REQUIRE(tableVersion == 1);
// 	REQUIRE(iColumnVersion == 1);
// 	REQUIRE(vColumnVersion == 1);
// 	REQUIRE(xColumnVersion == 1);
// 	REQUIRE(duckdb_query(con, "checkpoint", NULL) != DuckDBError);
//
// 	// duckdb_destroy_result(&result);
// 	// duckdb_disconnect(&con);
// 	// duckdb_disconnect(&con2);
// 	// duckdb_close(&db);
// }

// TEST_CASE("Reload Version Info", "[capi]") {
//
// 	duckdb_database db;
// 	duckdb_connection con;
//
// 	idx_t tableVersion = 0;
// 	idx_t vColumnVersion = 0;
// 	idx_t iColumnVersion = 0;
// 	idx_t xColumnVersion = 0;
//
// 	REQUIRE(duckdb_open("/Users/jeremyosterhoudt/Development/apps/GE/ampere/data/ods-runtime-normal/storage/Foo/0/Foo_0.db",
// &db) != DuckDBError); 	REQUIRE(duckdb_connect(db, &con) != DuckDBError); 	REQUIRE(duckdb_query(con, "checkpoint",
// NULL)
// != DuckDBError);
//
// 	tableVersion = duckdb_get_table_version(con, nullptr, "FOO", nullptr);
// 	iColumnVersion = duckdb_get_column_version(con, nullptr, "FOO", "i", nullptr);
// 	vColumnVersion = duckdb_get_column_version(con, nullptr, "FOO", "v", nullptr);
// 	xColumnVersion = duckdb_get_column_version(con, nullptr, "FOO", "x", nullptr);
// 	REQUIRE(tableVersion == 2);
// 	REQUIRE(iColumnVersion == 2);
// 	REQUIRE(vColumnVersion == 2);
// 	REQUIRE(xColumnVersion == 2);
// 	REQUIRE(duckdb_query(con, "checkpoint", NULL) != DuckDBError);
// }

TEST_CASE("Convert DuckDBResult to Arrow Array in C API", "[cAnybaseApi]") {
	duckdb_database db;
	duckdb_connection con;
	duckdb_result result;
	auto *arrow_array = new ArrowArray();

	REQUIRE(duckdb_open(NULL, &db) != DuckDBError);
	REQUIRE(duckdb_connect(db, &con) != DuckDBError);

	REQUIRE(duckdb_query(con, "CREATE TABLE test(i INTEGER);", NULL) != DuckDBError);
	REQUIRE(duckdb_query(con, "Insert INTO test VALUES (1), (2);", NULL) != DuckDBError);
	REQUIRE((duckdb_query(con, "SELECT * FROM test;", &result) != DuckDBError));

	REQUIRE(duckdb_result_to_arrow(&result, (duckdb_arrow_array *)&arrow_array) == DuckDBSuccess);
	REQUIRE(arrow_array->length == 2);

	arrow_array->release(arrow_array);
	delete arrow_array;
	duckdb_destroy_result(&result); // segmentation failure happens here
	duckdb_disconnect(&con);
	duckdb_close(&db);
}

// This test requires physical storage which is hard to do cross-platform with C++ 11.  Keeping commented out for test
// reference TEST_CASE("Snapshot header tests", "[cAnybaseApi]") { 	duckdb_database db; 	duckdb_connection con;
//
// 	std::remove("<path>/header-test.db");
// 	auto exists = access("<path>/baseHeaderTest.db", 0) != -1;
//
// 	REQUIRE(duckdb_open("<path>/baseHeaderTest.db", &db) != DuckDBError);
// 	REQUIRE(duckdb_connect(db, &con) != DuckDBError);
//
// 	auto id = "0:0";
// 	if (!exists) {
// 		duckdb_begin_transaction(con, 1234, 1, nullptr);
// 		REQUIRE(duckdb_query(con, "CREATE TABLE test(i INTEGER);", nullptr) != DuckDBError);
// 		REQUIRE(duckdb_query(con, "Insert INTO test VALUES (1);", nullptr) != DuckDBError);
// 		REQUIRE(duckdb_query(con, "Insert INTO test VALUES (2);", nullptr) != DuckDBError);
// 		REQUIRE(duckdb_query(con, "Insert INTO test VALUES (4);", nullptr) != DuckDBError);
// 		REQUIRE(duckdb_query(con, "COMMIT;", nullptr) != DuckDBError);
// 		id = duckdb_checkpoint_and_get_snapshot_id(con);
// 		REQUIRE(strcmp(id, "1234:1") == 0);
// 		delete[] id;
// 	} else {
// 		id = duckdb_get_snapshot_id(con);
// 		REQUIRE(strcmp(id, "1234:1") == 0);
// 		delete[] id;
// 	}
// 	REQUIRE((duckdb_query(con, "ATTACH '<path>/header-test.db' as aClone", nullptr) != DuckDBError));
// 	REQUIRE((duckdb_query(con, "COPY FROM DATABASE baseHeaderTest TO aClone", nullptr) != DuckDBError));
// 	duckdb_set_snapshot_id(con, "aClone", 1234, 1);
// 	REQUIRE((duckdb_query(con, "DETACH aClone", nullptr) != DuckDBError));
//
// 	duckdb_disconnect(&con);
// 	duckdb_close(&db);
//
// 	REQUIRE(duckdb_open("<path>/header-test.db", &db) != DuckDBError);
// 	REQUIRE(duckdb_connect(db, &con) != DuckDBError);
// 	id = duckdb_get_snapshot_id(con);
// 	REQUIRE(strcmp(id, "1234:1") == 0);
// 	delete[] id;
//
//
// 	std::remove("<path>/header-test.db");
// 	// std::remove("<path>/baseHeaderTest.db");
//
// 	duckdb_disconnect(&con);
// 	duckdb_close(&db);
// }

TEST_CASE("Convert DuckDB Chunks to Arrow Array in C API", "[cAnybaseApi]") {
	duckdb_database db;
	duckdb_connection con;
	duckdb_result result;
	auto *arrow_array = new ArrowArray();

	REQUIRE(duckdb_open(NULL, &db) != DuckDBError);
	REQUIRE(duckdb_connect(db, &con) != DuckDBError);

	REQUIRE(duckdb_query(con, "CREATE TABLE test(i INTEGER);", NULL) != DuckDBError);
	REQUIRE(duckdb_query(con, "Insert INTO test VALUES (1), (2);", NULL) != DuckDBError);
	REQUIRE((duckdb_query(con, "SELECT * FROM test;", &result) != DuckDBError));

	auto count = duckdb_result_chunk_count(result);
	auto chunks = new duckdb_data_chunk[count];

	for (auto i = 0UL; i < count; i++) {
		chunks[i] = duckdb_result_get_chunk(result, i);
	}

	REQUIRE(duckdb_data_chunks_to_arrow_array(result, chunks, count, (duckdb_arrow_array *)&arrow_array) ==
	        DuckDBSuccess);
	REQUIRE(arrow_array->length == 2);

	arrow_array->release(arrow_array);
	delete arrow_array;
	for (auto i = 0UL; i < count; i++) {
		duckdb_destroy_data_chunk(&chunks[i]);
	}
	delete[] chunks;
	duckdb_destroy_result(&result); // segmentation failure happens here
	duckdb_disconnect(&con);
	duckdb_close(&db);
}

TEST_CASE("Convert DuckDB Chunk column to Arrow Array in C API", "[cAnybaseApi]") {
	duckdb_database db;
	duckdb_connection con;
	duckdb_result result;
	auto *i_arrow_array = new ArrowArray();
	auto *s_arrow_array = new ArrowArray();

	REQUIRE(duckdb_open(NULL, &db) != DuckDBError);
	REQUIRE(duckdb_connect(db, &con) != DuckDBError);

	REQUIRE(duckdb_query(con, "CREATE TABLE test(i INTEGER, s VARCHAR);", NULL) != DuckDBError);
	REQUIRE(duckdb_query(con, "Insert INTO test VALUES (1, 'a'), (2, 'b');", NULL) != DuckDBError);
	REQUIRE((duckdb_query(con, "SELECT * FROM test;", &result) != DuckDBError));

	auto count = duckdb_result_chunk_count(result);
	auto chunks = new duckdb_data_chunk[count];

	for (auto i = 0UL; i < count; i++) {
		chunks[i] = duckdb_result_get_chunk(result, i);
	}

	// Check column 0
	REQUIRE(duckdb_data_chunk_column_to_arrow_array(con, chunks, count, 0, (duckdb_arrow_array *)&i_arrow_array) ==
	        DuckDBSuccess);
	REQUIRE(i_arrow_array->length == 2);
	REQUIRE(i_arrow_array->n_buffers == 1);
	REQUIRE(i_arrow_array->n_children == 1);

	// Check column 1
	REQUIRE(duckdb_data_chunk_column_to_arrow_array(con, chunks, count, 1, (duckdb_arrow_array *)&s_arrow_array) ==
	        DuckDBSuccess);
	REQUIRE(s_arrow_array->length == 2);
	REQUIRE(s_arrow_array->n_buffers == 1);
	REQUIRE(s_arrow_array->n_children == 1);

	i_arrow_array->release(i_arrow_array);
	s_arrow_array->release(s_arrow_array);
	delete i_arrow_array;
	delete s_arrow_array;
	duckdb_destroy_result(&result); // segmentation failure happens here
	duckdb_disconnect(&con);
	duckdb_close(&db);
	for (auto i = 0UL; i < count; i++) {
		duckdb_destroy_data_chunk(&chunks[i]);
	}
	delete[] chunks;
}

TEST_CASE("Convert DuckDB UUID Chunk column to Arrow Array is 16 Byte Binary in C API", "[cAnybaseApi]") {
	duckdb_database db;
	duckdb_connection con;
	duckdb_result result;
	auto *i_arrow_array = new ArrowArray();
	auto *s_arrow_array = new ArrowArray();

	REQUIRE(duckdb_open(nullptr, &db) != DuckDBError);
	REQUIRE(duckdb_connect(db, &con) != DuckDBError);

	REQUIRE(duckdb_query(con, "CREATE TABLE test(i INTEGER, s UUID);", nullptr) != DuckDBError);
	REQUIRE(duckdb_query(con,
	                     "Insert INTO test VALUES (1, '00000000-0000-0000-0000-000000000000'), (2, "
	                     "'00010203-0405-0607-0809-0a0b0c0d0e0f');",
	                     nullptr) != DuckDBError);
	REQUIRE((duckdb_query(con, "SELECT * FROM test;", &result) != DuckDBError));

	auto count = duckdb_result_chunk_count(result);
	auto chunks = new duckdb_data_chunk[count];

	for (auto i = 0UL; i < count; i++) {
		chunks[i] = duckdb_result_get_chunk(result, i);
	}

	// Check column 0
	REQUIRE(duckdb_data_chunk_column_to_arrow_array(con, chunks, count, 0, (duckdb_arrow_array *)&i_arrow_array) ==
	        DuckDBSuccess);
	REQUIRE(i_arrow_array->length == 2);
	REQUIRE(i_arrow_array->n_buffers == 1);
	REQUIRE(i_arrow_array->n_children == 1);

	// Check column 1
	REQUIRE(duckdb_data_chunk_column_to_arrow_array(con, chunks, count, 1, (duckdb_arrow_array *)&s_arrow_array) ==
	        DuckDBSuccess);
	REQUIRE(s_arrow_array->length == 2);
	REQUIRE(s_arrow_array->n_buffers == 1);
	REQUIRE(s_arrow_array->n_children == 1);

	i_arrow_array->release(i_arrow_array);
	s_arrow_array->release(s_arrow_array);
	delete i_arrow_array;
	delete s_arrow_array;
	duckdb_destroy_result(&result); // segmentation failure happens here
	duckdb_disconnect(&con);
	duckdb_close(&db);
	for (auto i = 0UL; i < count; i++) {
		duckdb_destroy_data_chunk(&chunks[i]);
	}
	delete[] chunks;
}

TEST_CASE("Test DataChunk C API reference", "[cAnybaseApi]") {
	duckdb_logical_type types[2];
	types[0] = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);
	types[1] = duckdb_create_logical_type(DUCKDB_TYPE_SMALLINT);

	auto data_chunk = duckdb_create_data_chunk(types, 2);
	REQUIRE(data_chunk);
	duckdb_data_chunk_set_size(data_chunk, 1);

	// append standard primitive values
	auto col1_ptr = (int64_t *)duckdb_vector_get_data(duckdb_data_chunk_get_vector(data_chunk, 0));
	*col1_ptr = 42;
	auto col2_ptr = (int16_t *)duckdb_vector_get_data(duckdb_data_chunk_get_vector(data_chunk, 1));
	*col2_ptr = 84;

	auto other_chunk = duckdb_create_data_chunk_copy(&data_chunk);
	REQUIRE(other_chunk);

	auto other_col1_ptr = (int64_t *)duckdb_vector_get_data(duckdb_data_chunk_get_vector(other_chunk, 0));
	auto other_col2_ptr = (int16_t *)duckdb_vector_get_data(duckdb_data_chunk_get_vector(other_chunk, 1));
	*other_col1_ptr = 88;

	REQUIRE(*other_col1_ptr == 88);
	REQUIRE(*other_col2_ptr == 84);
	REQUIRE(*col1_ptr == 42);

	duckdb_data_chunk_set_size(other_chunk, 2);

	*(other_col1_ptr + 8) = 77;
	*(other_col2_ptr + 2) = 12;

	REQUIRE(*(other_col1_ptr + 8) == 77);
	REQUIRE(*(other_col2_ptr + 2) == 12);
	REQUIRE(duckdb_data_chunk_get_size(data_chunk) == 1);

	duckdb_destroy_data_chunk(&data_chunk);
	duckdb_destroy_data_chunk(&other_chunk);
	duckdb_destroy_logical_type(&types[0]);
	duckdb_destroy_logical_type(&types[1]);
	printf("Test DataChunk C API reference passed\n");
}

TEST_CASE("Test MergeDataChunk in C API", "[cAnybaseApi]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	REQUIRE(duckdb_vector_size() == STANDARD_VECTOR_SIZE);

	tester.Query("CREATE TABLE test(i INT PRIMARY KEY, j TIMESTAMP_MS);");
	tester.Query("CREATE TABLE test2(i INT PRIMARY KEY, j TIMESTAMPTZ);");
	tester.Query("INSERT INTO test2 VALUES (1, '1992-09-20 12:30:00.123456789+01:00');");
	auto result = tester.Query("SELECT * FROM test2");

	auto *arrow_array = new ArrowArray();

	REQUIRE(duckdb_result_to_arrow(&result->InternalResult(), (duckdb_arrow_array *)&arrow_array) == DuckDBSuccess);
	REQUIRE(arrow_array->length == 1);

	duckdb_logical_type types[2];
	types[0] = duckdb_create_logical_type(DUCKDB_TYPE_INTEGER);
	types[1] = duckdb_create_logical_type(DUCKDB_TYPE_TIMESTAMP_MS);
	const char *names[2] = {strdup("i"), strdup("j")};

	duckdb_appender appender;
	auto status = duckdb_merger_create(tester.connection, nullptr, "test", &appender);
	REQUIRE(status == DuckDBSuccess);
	duckdb_appender_add_column(appender, "i");
	duckdb_appender_add_column(appender, "j");

	duckdb_arrow_options arrow_options;
	duckdb_connection_get_arrow_options(tester.connection, &arrow_options);
	ArrowSchema arrow_schema;
	duckdb_to_arrow_schema(arrow_options, types, names, 2, &arrow_schema);
	duckdb_destroy_arrow_options(&arrow_options);

	duckdb_append_arrow(tester.connection, appender, arrow_array, &arrow_schema);
	duckdb_appender_close(appender);

	auto r2 = tester.Query("SELECT * FROM test");
	REQUIRE(r2.get()->row_count() == 1);

	duckdb_appender_destroy(&appender);
	duckdb_destroy_logical_type(&types[0]);
	duckdb_destroy_logical_type(&types[1]);
}

// TEST_CASE("Test MergeDataChunk in C API", "[cAnybaseApi]") {
// 	CAPITester tester;
// 	REQUIRE(tester.OpenDatabase(nullptr));
// 	REQUIRE(duckdb_vector_size() == STANDARD_VECTOR_SIZE);
//
// 	tester.Query("CREATE TABLE test(i INT PRIMARY KEY, j INT);");
// 	tester.Query("INSERT INTO test VALUES (1, 2);");
//
// 	duckdb_logical_type types[2];
// 	types[0] = duckdb_create_logical_type(DUCKDB_TYPE_INTEGER);
// 	types[1] = duckdb_create_logical_type(DUCKDB_TYPE_INTEGER);
//
// 	auto data_chunk = duckdb_create_data_chunk(types, 2);
// 	REQUIRE(data_chunk);
//
// 	auto i_data = (int32_t *) duckdb_vector_get_data(duckdb_data_chunk_get_vector(data_chunk, 0));
// 	auto j_data = (int32_t *) duckdb_vector_get_data(duckdb_data_chunk_get_vector(data_chunk, 1));
// 	i_data[0] = 1;
// 	j_data[0] = 1;
//
// 	duckdb_data_chunk_set_size(data_chunk, 1);
//
// 	duckdb_appender appender;
// 	auto status = duckdb_merger_create(tester.connection, nullptr, "test", &appender);
// 	REQUIRE(status == DuckDBSuccess);
//
// 	REQUIRE(duckdb_append_data_chunk(appender, data_chunk) == DuckDBSuccess);
// 	duckdb_appender_close(appender);
//
// 	auto result = tester.Query("SELECT i, j FROM test;");
// 	auto i = result->Fetch<int>(0, 0);
// 	REQUIRE(1 == i);
// 	auto j = result->Fetch<int>(1, 0);
// 	REQUIRE(1 == j);
//
// 	duckdb_appender_destroy(&appender);
// 	duckdb_destroy_data_chunk(&data_chunk);
// 	duckdb_destroy_logical_type(&types[0]);
// 	duckdb_destroy_logical_type(&types[1]);
// }

// TEST_CASE("Test MergeDataChunk updates versions in C API", "[cAnybaseApi]") {
// 	CAPITester tester;
// 	REQUIRE(tester.OpenDatabase(nullptr));
// 	REQUIRE(duckdb_vector_size() == STANDARD_VECTOR_SIZE);
//
// 	tester.Query("CREATE TABLE test(i INT PRIMARY KEY, j INT, f INT);");
// 	tester.Query("INSERT INTO test VALUES (1, 2, 3);");
//
// 	auto tableVersion = duckdb_get_table_version(tester.connection, nullptr, "test", nullptr);
// 	auto iColumnVersion = duckdb_get_column_version(tester.connection, nullptr, "test", "i", nullptr);
// 	auto jColumnVersion = duckdb_get_column_version(tester.connection, nullptr, "test", "j", nullptr);
//
// 	duckdb_logical_type types[2];
// 	types[0] = duckdb_create_logical_type(DUCKDB_TYPE_INTEGER);
// 	types[1] = duckdb_create_logical_type(DUCKDB_TYPE_INTEGER);
//
// 	auto data_chunk = duckdb_create_data_chunk(types, 2);
// 	REQUIRE(data_chunk);
//
// 	auto i_data = (int32_t *) duckdb_vector_get_data(duckdb_data_chunk_get_vector(data_chunk, 0));
// 	auto j_data = (int32_t *) duckdb_vector_get_data(duckdb_data_chunk_get_vector(data_chunk, 1));
// 	i_data[0] = 1;
// 	j_data[0] = 1;
//
// 	duckdb_data_chunk_set_size(data_chunk, 1);
//
// 	REQUIRE(duckdb_begin_transaction(tester.connection, 1000, 2, nullptr) == DuckDBSuccess);
// 	duckdb_appender appender;
// 	auto status = duckdb_merger_create(tester.connection, nullptr, "test", &appender);
// 	REQUIRE(status == DuckDBSuccess);
//
// 	duckdb_appender_add_column(appender, "i");
// 	duckdb_appender_add_column(appender, "j");
// 	REQUIRE(duckdb_append_data_chunk(appender, data_chunk) == DuckDBSuccess);
// 	duckdb_appender_close(appender);
// 	tester.Query("COMMIT;");
//
// 	duckdb_appender_destroy(&appender);
//
// 	i_data = (int32_t *) duckdb_vector_get_data(duckdb_data_chunk_get_vector(data_chunk, 0));
// 	j_data = (int32_t *) duckdb_vector_get_data(duckdb_data_chunk_get_vector(data_chunk, 1));
// 	i_data[0] = 1;
// 	j_data[0] = 22;
//
// 	duckdb_data_chunk_set_size(data_chunk, 1);
//
// 	// tester.Query("BEGIN TRANSACTION;");
// 	REQUIRE(duckdb_begin_transaction(tester.connection, 2000, 2, nullptr) == DuckDBSuccess);
// 	status = duckdb_merger_create(tester.connection, nullptr, "test", &appender);
// 	REQUIRE(status == DuckDBSuccess);
//
// 	duckdb_appender_add_column(appender, "i");
// 	duckdb_appender_add_column(appender, "j");
//
// 	REQUIRE(duckdb_append_data_chunk(appender, data_chunk) == DuckDBSuccess);
// 	duckdb_appender_close(appender);
// 	tester.Query("COMMIT;");
//
// 	auto newTableVersion = duckdb_get_table_version(tester.connection, nullptr, "test", nullptr);
// 	auto newIColumnVersion = duckdb_get_column_version(tester.connection, nullptr, "test", "i", nullptr);
// 	auto newJColumnVersion = duckdb_get_column_version(tester.connection, nullptr, "test", "j", nullptr);
//
// 	auto result = tester.Query("SELECT i, j FROM test;");
// 	auto i = result->Fetch<int>(0, 0);
// 	REQUIRE(1 == i);
// 	auto j = result->Fetch<int>(1, 0);
// 	REQUIRE(22 == j);
//
// 	REQUIRE(tableVersion + 2 == newTableVersion);
// 	REQUIRE(iColumnVersion == newIColumnVersion);
// 	REQUIRE(jColumnVersion + 2 == newJColumnVersion);
//
// 	duckdb_appender_destroy(&appender);
// 	duckdb_destroy_data_chunk(&data_chunk);
// 	duckdb_destroy_logical_type(&types[0]);
// 	duckdb_destroy_logical_type(&types[1]);
// }

// void some_func2(cdc_event_type type,
// 				const char *transaction_id,
// 				idx_t column_count,
// 				idx_t table_version,
// 				idx_t *updated_column_index,
// 				const char *table_name,
// 				const char **column_names,
// 				idx_t *column_versions,
// 				duckdb_data_chunk values,
// 				duckdb_data_chunk previous_values) {
//
// 	// printf("type: %d\n", type);
// 	printf("time: %s\n", transaction_id);
// 	printf("column_count: %llu\n", column_count);
// 	// printf("table_version: %llu\n", table_version);
// 	//
// 	// int totalSize = sizeof(column_names);
// 	// printf("columns: ");
// 	// if (column_count > 0) {
// 	// 	for (auto i = 0; i < column_count; i++) {
// 	// 		printf(column_names[i]);
// 	// 		if (i != column_count - 1) {
// 	// 			printf(", ");
// 	// 		}
// 	// 	}
// 	// }
// 	// printf("\n");
//
// 	if (values != nullptr) {
// 		duckdb_destroy_data_chunk(&values);
// 		values = nullptr;
// 	}
// 	if (previous_values != nullptr) {
// 		duckdb_destroy_data_chunk(&previous_values);
// 		previous_values = nullptr;
// 	}
// }
//
// TEST_CASE("Test WAL Generation2", "[capi]") {
// 	duckdb_database db;
// 	duckdb_connection connection1;
// 	duckdb_result result;
// 	duckdb_result errorMessage;
//
// 	// REQUIRE(duckdb_open("/Users/jeremyosterhoudt/Downloads/dbz_demo/test.db", &db) != DuckDBError);
// 	REQUIRE(duckdb_open(nullptr, &db) != DuckDBError);
// 	duckdb_set_cdc_callback(db, some_func2);
// 	REQUIRE(duckdb_connect(db, &connection1) != DuckDBError);
//
// 	// REQUIRE(duckdb_query(connection1, "create table person (id int, \"name\" varchar, address varchar, age int, title
// varchar, active boolean, primary key (id))", nullptr) != DuckDBError); 	REQUIRE(duckdb_query(connection1, "create
// table person (id int, \"name\" varchar, address varchar, age int, title varchar, active boolean)", nullptr) !=
// DuckDBError); 	REQUIRE(duckdb_query(connection1, "INSERT INTO person VALUES (1, 'Jer', '132 fake street', 67, 'The
// main guy who writes shit', true), (2, 'Jen', '132 fake street', 67, 'HM', true), (1, 'Jer', '132 fake street', 67,
// 'The main guy who writes shit', true), (2, 'Gog', '132 fake street', 67, 'HM', true)", nullptr) != DuckDBError);
// 	// REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
// 4, 1)", nullptr) != DuckDBError);
//
// 	REQUIRE(duckdb_begin_transaction(connection1, 12345, 1, nullptr) != DuckDBError);
// 	// REQUIRE(duckdb_query(connection1, "UPDATE person SET \"name\" = 'The Dude', age = 44 where id = 1", nullptr) !=
// DuckDBError); 	REQUIRE(duckdb_query(connection1, "DELETE FROM person", nullptr) != DuckDBError);
// 	REQUIRE(duckdb_query(connection1, "COMMIT", nullptr) != DuckDBError);
// 	REQUIRE(duckdb_begin_transaction(connection1, 12345, 1, nullptr) != DuckDBError);
// 	REQUIRE(duckdb_query(connection1, "INSERT INTO person VALUES (2, 'Jen', '132 fake street', 67, 'HM', true)",
// nullptr) != DuckDBError); 	REQUIRE(duckdb_query(connection1, "COMMIT", nullptr) != DuckDBError);
// 	duckdb_query(connection1, "DELETE FROM person", nullptr);
// 	duckdb_disconnect(&connection1);
// 	duckdb_close(&db);
// }

// TEST_CASE("Test WAL Generation", "[capi]") {
//     duckdb_database db;
//     duckdb_connection connection1;
//     // duckdb_connection connection2;
//     // duckdb_result result;
//     // duckdb_result errorMessage;
//
//      // REQUIRE(duckdb_open("/Users/jeremyosterhoudt/Downloads/dbz_demo/test.db", &db) != DuckDBError);
//     REQUIRE(duckdb_open(nullptr, &db) != DuckDBError);
//     duckdb_set_cdc_callback(db, some_func2);
//     REQUIRE(duckdb_connect(db, &connection1) != DuckDBError);
//     // REQUIRE(duckdb_connect(db, &connection2) != DuckDBError);
//
// 	REQUIRE(duckdb_begin_transaction(connection1, 12345, 1, nullptr) != DuckDBError);
//
//     // REQUIRE(duckdb_query(connection1, "CREATE TABLE if not exists FOO(id BIGINT unique, val INTEGER default 22,
//     xtra INTEGER default 11)", nullptr) != DuckDBError);
//     // REQUIRE(duckdb_query(connection1, "INSERT INTO FOO (id) VALUES (1), (2)", nullptr) != DuckDBError);
// 	// REQUIRE(duckdb_query(connection1, "BEGIN TRANSACTION", nullptr) != DuckDBError);
//
//     REQUIRE(duckdb_query(connection1, "CREATE TABLE if not exists FOO(id BIGINT, val INTEGER, xtra INTEGER, other
//     integer)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124),
//     (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2,
//     8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError); REQUIRE(duckdb_query(connection1, "INSERT
//     INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7, 4, 1)", nullptr) != DuckDBError);
//     REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (1, 22, 11, 124), (2, 8, 31, 125), (3, 3, 3, 3), (2, 7,
//     4, 1)", nullptr) != DuckDBError);
// 	REQUIRE(duckdb_query(connection1, "COMMIT", nullptr) != DuckDBError);
//
//     // REQUIRE(duckdb_query(connection1, "UPDATE FOO SET val = 5 where val = 8 or other = 125", nullptr) !=
//     DuckDBError);
//     // REQUIRE(duckdb_query(connection1, "DELETE FROM FOO where id = 2", nullptr) != DuckDBError);
//     // REQUIRE(duckdb_query(connection1, "INSERT INTO FOO VALUES (2, 8, 31, 125)", nullptr) != DuckDBError);
//     // REQUIRE(duckdb_query(connection1, "BEGIN TRANSACTION", nullptr) != DuckDBError);
//
//
// 	// // REQUIRE(duckdb_begin_transaction(connection1, 12345, 2, nullptr) != DuckDBError);
// 	// REQUIRE(duckdb_query(connection1, "BEGIN TRANSACTION", nullptr) != DuckDBError);
//  //    // REQUIRE(duckdb_query(connection1, "UPDATE FOO SET val = 5 where id = 2", nullptr) != DuckDBError);
//  //    REQUIRE(duckdb_query(connection1, "UPDATE FOO SET val = 44 where id = 1", nullptr) != DuckDBError);
//  //    REQUIRE(duckdb_query(connection1, "UPDATE FOO SET val = 5 where val = 8 and other = 125", nullptr) !=
//  DuckDBError);
//  //    // REQUIRE(duckdb_query(connection1, "UPDATE FOO SET val = 4 where val = 5", nullptr) != DuckDBError);
//  //    // REQUIRE(duckdb_query(connection1, "UPDATE FOO SET val = 3 where val = 4", nullptr) != DuckDBError);
//  //    REQUIRE(duckdb_query(connection1, "COMMIT", nullptr) != DuckDBError);
//  // REQUIRE(duckdb_query(connection1, "DELETE FROM FOO where id = 2", nullptr) != DuckDBError);
//
//     // duckdb_destroy_result(&errorMessage);
//     //duckdb_destroy_result(&result);
//     duckdb_disconnect(&connection1);
//     // duckdb_disconnect(&connection2);
//     duckdb_close(&db);
// }
TEST_CASE("Commit HLC survives checkpoint on shutdown", "[capi][commit_hlc][wal]") {
	auto path = TestCreatePath("commit_hlc_shutdown.db");
	DeleteDatabase(path);
	CommitHLC expected;
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		REQUIRE_NO_FAIL(tester.Query("CREATE TABLE shutdown_hlc(i INTEGER)"));
		REQUIRE_NO_FAIL(tester.Query("INSERT INTO shutdown_hlc VALUES (42)"));
		expected = ReadCommitHLC(tester.connection);
		REQUIRE(expected.sequence > 0);
	}
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		RequireCommitHLC(tester.connection, expected);
		auto rows = tester.Query("SELECT i FROM shutdown_hlc");
		REQUIRE_NO_FAIL(*rows);
		REQUIRE(rows->Fetch<int32_t>(0, 0) == 42);
	}
}

struct LegacyColumnVersionFixture {
	LogicalType type;
	idx_t legacy_version;
	optional_idx current_version;
	duckdb::vector<LegacyColumnVersionFixture> children;

	LegacyColumnVersionFixture(const LogicalType &type_p, idx_t legacy_version_p, optional_idx current_version_p)
	    : type(type_p), legacy_version(legacy_version_p), current_version(current_version_p) {
		if (type.InternalType() == PhysicalType::BIT) {
			return;
		}
		children.emplace_back(LogicalType(LogicalTypeId::VALIDITY), legacy_version + 1, current_version);
		if (type.InternalType() == PhysicalType::LIST) {
			children.emplace_back(ListType::GetChildType(type), legacy_version + 2, current_version);
		} else if (type.InternalType() == PhysicalType::ARRAY) {
			children.emplace_back(ArrayType::GetChildType(type), legacy_version + 2, current_version);
		} else if (type.InternalType() == PhysicalType::STRUCT) {
			for (auto &child : StructType::GetChildTypes(type)) {
				children.emplace_back(child.second, legacy_version + children.size() + 1, current_version);
			}
		}
	}

	void Serialize(Serializer &serializer) const {
		serializer.WritePropertyWithDefault(100, "data_pointers", duckdb::vector<DataPointer>());
		if (!children.empty()) {
			serializer.WriteProperty(101, "validity", children[0]);
		}
		if (type.InternalType() == PhysicalType::LIST || type.InternalType() == PhysicalType::ARRAY) {
			serializer.WriteProperty(102, "child_column", children[1]);
		} else if (type.InternalType() == PhysicalType::STRUCT) {
			serializer.WriteList(102, "sub_columns", children.size() - 1,
			                     [&](Serializer::List &list, idx_t i) { list.WriteElement(children[i + 1]); });
		}
		serializer.WriteProperty(103, "legacy_commit_version", legacy_version);
		if (current_version.IsValid()) {
			serializer.WriteProperty(60001, "commit_version", current_version.GetIndex());
		}
	}
};

static void CheckMigratedColumnVersions(const PersistentColumnData &actual, const LegacyColumnVersionFixture &fixture) {
	REQUIRE(actual.logical_type == fixture.type);
	REQUIRE(actual.commit_version ==
	        (fixture.current_version.IsValid() ? fixture.current_version.GetIndex() : fixture.legacy_version));
	REQUIRE(actual.child_columns.size() == fixture.children.size());
	for (idx_t i = 0; i < fixture.children.size(); i++) {
		CheckMigratedColumnVersions(actual.child_columns[i], fixture.children[i]);
	}
}

TEST_CASE("Legacy column metadata preserves counters and current fields take precedence", "[anybase][migration]") {
	duckdb::vector<LogicalType> types = {
	    LogicalType::BIGINT,
	    LogicalType::VARCHAR,
	    LogicalType::BOOLEAN,
	    LogicalType::DOUBLE,
	    LogicalType::UUID,
	    LogicalType::DATE,
	    LogicalType::DECIMAL(18, 2),
	    LogicalType::LIST(LogicalType::BIGINT),
	    LogicalType::ARRAY(LogicalType::VARCHAR, 3),
	    LogicalType::STRUCT({{"i", LogicalType::BIGINT}, {"s", LogicalType::LIST(LogicalType::VARCHAR)}})};
	for (auto &type : types) {
		for (auto current : {optional_idx(), optional_idx(0), optional_idx(9001)}) {
			LegacyColumnVersionFixture fixture(type, 9264, current);
			MemoryStream stream;
			BinarySerializer::Serialize(fixture, stream);
			stream.Rewind();
			BinaryDeserializer reader(stream);
			reader.Set<const LogicalType &>(type);
			reader.Begin();
			auto result = PersistentColumnData::Deserialize(reader);
			reader.End();
			reader.Unset<LogicalType>();
			CheckMigratedColumnVersions(result, fixture);
		}
	}
}

struct TableVersionFieldFixture {
	idx_t legacy_version;
	optional_idx current_version;
	Identifier extension_name;

	void Serialize(Serializer &serializer) const {
		serializer.WriteProperty(100, "type", CatalogType::SCHEMA_ENTRY);
		serializer.WriteProperty(105, "on_conflict", OnCreateConflict::ERROR_ON_CONFLICT);
		serializer.WritePropertyWithDefault(110, "extension_name", extension_name);
		serializer.WriteProperty(60000, "legacy_commit_version_60000", legacy_version);
		if (current_version.IsValid()) {
			serializer.WriteProperty(61000, "commit_version", current_version.GetIndex());
		}
	}
};

TEST_CASE("Table versions migrate from 60000 without colliding with upstream extension names", "[anybase][migration]") {
	for (auto current : {optional_idx(), optional_idx(0), optional_idx(9001)}) {
		TableVersionFieldFixture fixture {9264, current, Identifier("registered_extension")};
		MemoryStream stream;
		BinarySerializer::Serialize(fixture, stream);
		stream.Rewind();
		auto result = BinaryDeserializer::Deserialize<CreateInfo>(stream);
		REQUIRE(result->commit_version == (current.IsValid() ? current.GetIndex() : fixture.legacy_version));
		REQUIRE(result->extension_name == fixture.extension_name);
		REQUIRE(result->type == CatalogType::SCHEMA_ENTRY);
	}
	CreateSchemaInfo original;
	original.commit_version = 123456;
	original.extension_name = Identifier("registered_extension");
	MemoryStream stream;
	BinarySerializer::Serialize(original, stream);
	stream.Rewind();
	auto roundtrip = BinaryDeserializer::Deserialize<CreateInfo>(stream);
	REQUIRE(roundtrip->commit_version == original.commit_version);
	REQUIRE(roundtrip->extension_name == original.extension_name);
}

static void WriteLegacyMetadataFixture(const string &path) {
	DeleteDatabase(path);
	duckdb::vector<unsigned char> data(anybase_legacy_metadata_fixture_size);
	auto size = duckdb_miniz::mz_ulong(data.size());
	REQUIRE(duckdb_miniz::mz_uncompress(data.data(), &size, anybase_legacy_metadata_fixture,
	                                    sizeof(anybase_legacy_metadata_fixture)) == duckdb_miniz::MZ_OK);
	REQUIRE(size == data.size());
	std::ofstream output(path, std::ios::binary);
	output.write(reinterpret_cast<const char *>(data.data()), data.size());
	REQUIRE(output.good());
}

static void CheckLegacyMetadataFixture(CAPITester &tester) {
	auto result =
	    tester.Query("SELECT id,label,CAST(mood AS VARCHAR),nested.x,nested.y FROM legacy.payload ORDER BY id");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->row_count() == 2);
	REQUIRE(result->Fetch<int32_t>(0, 0) == 1);
	REQUIRE(result->Fetch<string>(1, 0) == "first");
	REQUIRE(result->Fetch<string>(2, 0) == "happy");
	REQUIRE(result->Fetch<int32_t>(3, 0) == 11);
	REQUIRE(result->Fetch<string>(4, 0) == "nested");
	REQUIRE(result->Fetch<string>(1, 1) == "updated");
	REQUIRE(result->IsNull(3, 1));
	char *error = nullptr;
	REQUIRE(duckdb_get_table_version(tester.connection, "legacy", "payload", &error) == 2);
	REQUIRE(error == nullptr);
	for (auto column : {"id", "label", "mood", "nested"}) {
		REQUIRE(duckdb_get_column_version(tester.connection, "legacy", "payload", column, &error) ==
		        (strcmp(column, "label") == 0 ? 2 : 1));
		REQUIRE(error == nullptr);
	}
	CommitHLC expected;
	expected.timestamp = 1796347952572018;
	expected.sequence = 8;
	RequireCommitHLC(tester.connection, expected);
	REQUIRE(tester.Query("SELECT legacy.twice(id) FROM legacy.selected")->Fetch<int32_t>(0, 0) == 4);
	REQUIRE(
	    tester.Query("SELECT start_value FROM duckdb_sequences() WHERE schema_name='legacy'")->Fetch<int64_t>(0, 0) ==
	    42);
}

TEST_CASE("Library open migrates numeric field 110 through the native storage reader", "[anybase][migration]") {
	auto path = TestCreatePath("anybase_legacy_metadata.db");
	WriteLegacyMetadataFixture(path);
	// Keep another engine alive while the storage reader upgrades the legacy catalog.
	CAPITester modern;
	REQUIRE(modern.OpenDatabase(nullptr));
	REQUIRE(modern.Query("SELECT sum(i) FROM range(10) t(i)")->Fetch<int64_t>(0, 0) == 45);
	{
		CAPITester tester;
		duckdb_config config = nullptr;
		REQUIRE(duckdb_create_config(&config) == DuckDBSuccess);
		REQUIRE(duckdb_set_config(config, "enable_external_access", "false") == DuckDBSuccess);
		REQUIRE(duckdb_open_ext(path.c_str(), &tester.database, config, nullptr) == DuckDBSuccess);
		duckdb_destroy_config(&config);
		REQUIRE(duckdb_connect(tester.database, &tester.connection) == DuckDBSuccess);
		CheckLegacyMetadataFixture(tester);
		REQUIRE_NO_FAIL(tester.Query("PRAGMA force_checkpoint; CHECKPOINT"));
		CheckLegacyMetadataFixture(tester);
	}
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		CheckLegacyMetadataFixture(tester);
		REQUIRE_NO_FAIL(tester.Query("INSERT INTO legacy.payload(id,label) VALUES(3,'after upgrade')"));
		REQUIRE(tester.Query("SELECT count(*) FROM legacy.payload")->Fetch<int64_t>(0, 0) == 3);
	}
	REQUIRE(modern.Query("SELECT 42")->Fetch<int32_t>(0, 0) == 42);
	DeleteDatabase(path);
}

TEST_CASE("Legacy migration respects a read-only open", "[anybase][migration]") {
	auto path = TestCreatePath("anybase_legacy_metadata_readonly.db");
	WriteLegacyMetadataFixture(path);
	duckdb_config config = nullptr;
	REQUIRE(duckdb_create_config(&config) == DuckDBSuccess);
	REQUIRE(duckdb_set_config(config, "access_mode", "READ_ONLY") == DuckDBSuccess);
	for (idx_t i = 0; i < 2; i++) {
		duckdb_database database = nullptr;
		char *error = nullptr;
		REQUIRE(duckdb_open_ext(path.c_str(), &database, config, &error) == DuckDBError);
		REQUIRE(database == nullptr);
		REQUIRE(error != nullptr);
		REQUIRE(string(error).find("read-write open") != string::npos);
		duckdb_free(error);
	}
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		CheckLegacyMetadataFixture(tester);
	}
	{
		CAPITester tester;
		REQUIRE(duckdb_open_ext(path.c_str(), &tester.database, config, nullptr) == DuckDBSuccess);
		REQUIRE(duckdb_connect(tester.database, &tester.connection) == DuckDBSuccess);
		CheckLegacyMetadataFixture(tester);
	}
	duckdb_destroy_config(&config);
	DeleteDatabase(path);
}

static void WriteLegacyWALFixture(const string &path) {
	duckdb::vector<unsigned char> data(anybase_legacy_wal_fixture_size);
	auto size = duckdb_miniz::mz_ulong(data.size());
	REQUIRE(duckdb_miniz::mz_uncompress(data.data(), &size, anybase_legacy_wal_fixture,
	                                    sizeof(anybase_legacy_wal_fixture)) == duckdb_miniz::MZ_OK);
	REQUIRE(size == data.size());
	std::ofstream output(path + ".wal", std::ios::binary);
	output.write(reinterpret_cast<const char *>(data.data()), data.size());
	REQUIRE(output.good());
}

TEST_CASE("Library migration recovers the legacy WAL before rewriting metadata", "[anybase][migration][wal]") {
	auto path = TestCreatePath("anybase_legacy_metadata_wal.db");
	WriteLegacyMetadataFixture(path);
	WriteLegacyWALFixture(path);
	for (idx_t i = 0; i < 2; i++) {
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		REQUIRE(tester.Query("SELECT count(*) FROM legacy.payload")->Fetch<int64_t>(0, 0) == 3);
		REQUIRE(tester.Query("SELECT label FROM legacy.payload WHERE id=2")->Fetch<string>(0, 0) == "wal update");
		REQUIRE(tester.Query("SELECT label FROM legacy.payload WHERE id=3")->Fetch<string>(0, 0) == "wal row");
		char *error = nullptr;
		REQUIRE(duckdb_get_table_version(tester.connection, "legacy", "payload", &error) == 4);
		REQUIRE(error == nullptr);
		for (auto column : {"id", "label", "mood", "nested"}) {
			REQUIRE(duckdb_get_column_version(tester.connection, "legacy", "payload", column, &error) ==
			        (strcmp(column, "label") == 0 ? 4 : 2));
			REQUIRE(error == nullptr);
		}
		CommitHLC expected;
		expected.timestamp = 1796349304063618;
		expected.sequence = 10;
		RequireCommitHLC(tester.connection, expected);
		REQUIRE_NO_FAIL(tester.Query("PRAGMA force_checkpoint; CHECKPOINT"));
	}
	DeleteDatabase(path);
}

TEST_CASE("Anybase direct queries stream without a prepared statement", "[capi][anybase_streaming_query]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE direct_stream AS SELECT i, 'value-' || i AS s FROM range(5000) t(i)"));
	duckdb_result result;
	SECTION("Direct query") {
		REQUIRE(duckdb_query_streaming(tester.connection, "SELECT * FROM direct_stream ORDER BY i", &result) ==
		        DuckDBSuccess);
	}
	SECTION("Prepared query") {
		duckdb_prepared_statement statement;
		REQUIRE(duckdb_prepare(tester.connection, "SELECT * FROM direct_stream ORDER BY i", &statement) ==
		        DuckDBSuccess);
		REQUIRE(duckdb_execute_prepared_streaming(statement, &result) == DuckDBSuccess);
		duckdb_destroy_prepare(&statement);
	}
	REQUIRE(duckdb_result_is_streaming(result));
	REQUIRE(duckdb_column_count(&result) == 2);
	REQUIRE(string(duckdb_column_name(&result, 1)) == "s");
	auto options = duckdb_arrow_options_with_binary_uuid(&result);
	REQUIRE(options != nullptr);
	duckdb_destroy_arrow_options(&options);
	idx_t count = 0;
	while (auto chunk = duckdb_fetch_chunk(result)) {
		ArrowArray array;
		auto array_ptr = reinterpret_cast<duckdb_arrow_array>(&array);
		REQUIRE(duckdb_result_chunk_arrow_array(&result, chunk, &array_ptr) == DuckDBSuccess);
		REQUIRE(array.length == static_cast<int64_t>(duckdb_data_chunk_get_size(chunk)));
		auto first = count;
		auto &data = *reinterpret_cast<DataChunk *>(chunk);
		for (auto value : data.data[0].Values<int64_t>()) {
			REQUIRE(value.IsValid());
			REQUIRE(value.GetValue() == static_cast<int64_t>(count++));
		}
		duckdb_destroy_data_chunk(&chunk);
		REQUIRE(static_cast<const int64_t *>(array.children[0]->buffers[1])[0] == static_cast<int64_t>(first));
		REQUIRE(array.release != nullptr);
		array.release(&array);
	}
	REQUIRE(count == 5000);
	REQUIRE(duckdb_result_error(&result) == nullptr);
	duckdb_destroy_result(&result);
	REQUIRE_NO_FAIL(tester.Query("SELECT count(*) FROM direct_stream"));
}

TEST_CASE("Anybase direct streaming queries preserve transaction refusal", "[capi][anybase_streaming_query]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	REQUIRE_NO_FAIL(tester.Query("BEGIN"));
	duckdb_result stream;
	REQUIRE(duckdb_query_streaming(tester.connection, "SELECT * FROM range(10000)", &stream) == DuckDBSuccess);
	duckdb_result refused;
	REQUIRE(duckdb_query(tester.connection, "COMMIT", &refused) == DuckDBError);
	REQUIRE(duckdb_result_error(&refused) != nullptr);
	duckdb_destroy_result(&refused);
	duckdb_destroy_result(&stream);
	REQUIRE_NO_FAIL(tester.Query("COMMIT"));
}

TEST_CASE("Anybase direct streaming queries materialize writes", "[capi][anybase_streaming_query]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	REQUIRE(duckdb_query_streaming(tester.connection, "CREATE TABLE direct_write(i INTEGER)", nullptr) ==
	        DuckDBSuccess);
	duckdb_result result;
	REQUIRE(duckdb_query_streaming(tester.connection, "INSERT INTO direct_write VALUES (1) RETURNING i", &result) ==
	        DuckDBSuccess);
	REQUIRE_FALSE(duckdb_result_is_streaming(result));
	REQUIRE(duckdb_value_int32(&result, 0, 0) == 1);
	duckdb_destroy_result(&result);
	REQUIRE(duckdb_query_streaming(tester.connection, "INSERT INTO direct_write VALUES (2) RETURNING i", nullptr) ==
	        DuckDBSuccess);
	auto count = tester.Query("SELECT count(*) FROM direct_write");
	REQUIRE(count->Fetch<int64_t>(0, 0) == 2);
	REQUIRE(duckdb_query_streaming(tester.connection, "SELECT * FROM direct_write", nullptr) == DuckDBSuccess);
	REQUIRE(duckdb_query_streaming(tester.connection,
	                               "SELECT CASE WHEN i=9999 THEN error('discarded result error') ELSE i END "
	                               "FROM range(10000) t(i)",
	                               nullptr) == DuckDBError);
	REQUIRE_NO_FAIL(tester.Query("SELECT 42"));
}

TEST_CASE("Anybase direct streaming queries report errors", "[capi][anybase_streaming_query]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	const char *sql = nullptr;
	SECTION("Missing table") {
		sql = "SELECT * FROM missing_direct_table";
	}
	SECTION("Syntax error") {
		sql = "SELECT FROM";
	}
	SECTION("Multiple statements") {
		sql = "SELECT 1; SELECT 2";
	}
	SECTION("Unbound parameter") {
		sql = "SELECT $1";
	}
	duckdb_result result;
	REQUIRE(duckdb_query_streaming(tester.connection, sql, &result) == DuckDBError);
	REQUIRE(duckdb_result_error(&result) != nullptr);
	duckdb_destroy_result(&result);
	REQUIRE_NO_FAIL(tester.Query("SELECT 42"));
}

TEST_CASE("Anybase direct streaming queries handle invalid arguments", "[capi][anybase_streaming_query]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	duckdb_result result;
	REQUIRE(duckdb_query_streaming(nullptr, "SELECT 1", &result) == DuckDBError);
	duckdb_destroy_result(&result);
	REQUIRE(duckdb_query_streaming(tester.connection, nullptr, &result) == DuckDBError);
	duckdb_destroy_result(&result);
}

TEST_CASE("Anybase direct streaming queries surface fetch errors", "[capi][anybase_streaming_query]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	REQUIRE_NO_FAIL(tester.Query("SET threads=1"));
	REQUIRE_NO_FAIL(tester.Query("SET max_streaming_buffer_size='1KB'"));
	duckdb_result result;
	REQUIRE(duckdb_query_streaming(tester.connection,
	                               "SELECT CASE WHEN i=10000 THEN error('late direct error') ELSE i END "
	                               "FROM range(10001) t(i)",
	                               &result) == DuckDBSuccess);
	idx_t count = 0;
	while (auto chunk = duckdb_fetch_chunk(result)) {
		count += duckdb_data_chunk_get_size(chunk);
		duckdb_destroy_data_chunk(&chunk);
	}
	REQUIRE(count > 0);
	REQUIRE(count < 10001);
	REQUIRE(duckdb_result_error(&result) != nullptr);
	REQUIRE(string(duckdb_result_error(&result)).find("late direct error") != string::npos);
	duckdb_destroy_result(&result);
	REQUIRE_NO_FAIL(tester.Query("SELECT 42"));
}

TEST_CASE("Native metadata migration supports ATTACH", "[anybase][migration]") {
	auto path = TestCreatePath("anybase_legacy_attach.db");
	WriteLegacyMetadataFixture(path);
	string options;
	SECTION("Original storage version") {
	}
	SECTION("Upgrade storage version while attaching") {
		options = " (STORAGE_VERSION 'v2.0.0')";
	}
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(nullptr));
		REQUIRE_NO_FAIL(tester.Query("ATTACH '" + StringUtil::Replace(path, "'", "''") + "' AS old_data" + options));
		REQUIRE_NO_FAIL(tester.Query("USE old_data"));
		CheckLegacyMetadataFixture(tester);
		REQUIRE_NO_FAIL(tester.Query("USE memory"));
		REQUIRE_NO_FAIL(tester.Query("DETACH old_data"));
	}
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		CheckLegacyMetadataFixture(tester);
	}
	DeleteDatabase(path);
}

TEST_CASE("Migration markers preserve upstream extension names on checkpoint and WAL reopen",
          "[anybase][migration][wal]") {
	auto path = TestCreatePath("anybase_legacy_modern_metadata.db");
	WriteLegacyMetadataFixture(path);
	{
		DuckDB db(path);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE_NO_FAIL(con.Query("CREATE TYPE checkpoint_type AS ENUM ('red', 'green')"));
		REQUIRE_NO_FAIL(con.Query("BEGIN"));
		auto &type = Catalog::GetEntry<TypeCatalogEntry>(*con.context, QualifiedName(Identifier("checkpoint_type")));
		type.extension_name = Identifier("core_functions");
		REQUIRE_NO_FAIL(con.Query("COMMIT"));
		REQUIRE_NO_FAIL(con.Query("FORCE CHECKPOINT"));
		REQUIRE_NO_FAIL(con.Query("BEGIN"));
		CreateTypeInfo info;
		info.SetQualifiedName(QualifiedName(Identifier("wal_type")));
		info.type = type.user_type.WithAlias("wal_type");
		info.extension_name = Identifier("core_functions");
		auto &catalog = type.ParentCatalog();
		info.SetQualifiedName(QualifiedName(catalog.GetName(), Identifier("main"), Identifier("wal_type")));
		MetaTransaction::Get(*con.context)
		    .ModifyDatabase(catalog.GetAttached(), DatabaseModificationType::CREATE_CATALOG_ENTRY);
		REQUIRE(catalog.CreateType(*con.context, info));
		REQUIRE_NO_FAIL(con.Query("COMMIT"));
	}
	for (idx_t i = 0; i < 2; i++) {
		DuckDB db(path);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("BEGIN"));
		for (auto name : {"checkpoint_type", "wal_type"}) {
			auto &entry = Catalog::GetEntry<TypeCatalogEntry>(*con.context, QualifiedName(Identifier(name)));
			REQUIRE(entry.extension_name == Identifier("core_functions"));
		}
		REQUIRE_NO_FAIL(con.Query("COMMIT"));
		REQUIRE_NO_FAIL(con.Query("SELECT * FROM legacy.payload"));
	}
	DeleteDatabase(path);
}

TEST_CASE("An interrupted automatic migration recovers through DuckDB checkpoints", "[anybase][migration][wal]") {
	for (auto mode : {"before_header", "after_free_list_write", "before_wal_finish"}) {
		auto path = TestCreatePath(string("anybase_legacy_abort_") + mode + ".db");
		WriteLegacyMetadataFixture(path);
		{
			duckdb_config config = nullptr;
			REQUIRE(duckdb_create_config(&config) == DuckDBSuccess);
			REQUIRE(duckdb_set_config(config, "debug_checkpoint_abort", mode) == DuckDBSuccess);
			duckdb_database db = nullptr;
			char *error = nullptr;
			REQUIRE(duckdb_open_ext(path.c_str(), &db, config, &error) == DuckDBError);
			REQUIRE(db == nullptr);
			REQUIRE(error != nullptr);
			REQUIRE(string(error).find("Checkpoint aborted") != string::npos);
			duckdb_free(error);
			duckdb_destroy_config(&config);
		}
		for (idx_t i = 0; i < 2; i++) {
			CAPITester tester;
			REQUIRE(tester.OpenDatabase(path.c_str()));
			CheckLegacyMetadataFixture(tester);
		}
		DeleteDatabase(path);
	}
}

TEST_CASE("Read-only WAL replay remains available after catalog migration", "[anybase][migration][wal]") {
	auto path = TestCreatePath("anybase_modern_catalog_old_wal.db");
	WriteLegacyMetadataFixture(path);
	{
		CAPITester tester;
		REQUIRE(tester.OpenDatabase(path.c_str()));
		CheckLegacyMetadataFixture(tester);
	}
	WriteLegacyWALFixture(path);
	auto bytes = [](const string &file) {
		std::ifstream input(file, std::ios::binary);
		REQUIRE(input.good());
		return string(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
	};
	auto database_before = bytes(path);
	auto wal_before = bytes(path + ".wal");
	{
		CAPITester tester;
		duckdb_config config = nullptr;
		REQUIRE(duckdb_create_config(&config) == DuckDBSuccess);
		REQUIRE(duckdb_set_config(config, "access_mode", "READ_ONLY") == DuckDBSuccess);
		REQUIRE(duckdb_open_ext(path.c_str(), &tester.database, config, nullptr) == DuckDBSuccess);
		duckdb_destroy_config(&config);
		REQUIRE(duckdb_connect(tester.database, &tester.connection) == DuckDBSuccess);
		REQUIRE(tester.Query("SELECT count(*) FROM legacy.payload")->Fetch<int64_t>(0, 0) == 3);
		CommitHLC expected;
		expected.timestamp = 1796349304063618;
		expected.sequence = 10;
		RequireCommitHLC(tester.connection, expected);
	}
	REQUIRE(bytes(path) == database_before);
	REQUIRE(bytes(path + ".wal") == wal_before);
	DeleteDatabase(path);
}

TEST_CASE("Unknown native metadata formats are rejected before reading payloads", "[anybase][migration]") {
	for (auto version : {idx_t(0), idx_t(1), idx_t(3), NumericLimits<idx_t>::Maximum()}) {
		MemoryStream stream;
		BinarySerializer writer(stream);
		writer.Begin();
		writer.WriteProperty(AnybaseMetadataReader::FORMAT_FIELD_ID, "anybase_metadata_format", version);
		writer.End();
		stream.Rewind();
		BinaryDeserializer reader(stream);
		reader.Begin();
		REQUIRE_THROWS(AnybaseMetadataReader::ReadFormat(reader));
	}
}

TEST_CASE("A modern WAL header overrides legacy catalog metadata semantics", "[anybase][migration][wal]") {
	auto path = TestCreatePath("anybase_legacy_catalog_modern_wal.db");
	WriteLegacyMetadataFixture(path);
	std::ifstream input(path, std::ios::binary);
	string original(std::istreambuf_iterator<char>(input), {});
	input.close();
	{
		DuckDB db(path);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE_NO_FAIL(con.Query("BEGIN"));
		auto catalog_name = DatabaseManager::GetDefaultDatabase(*con.context);
		auto &catalog = Catalog::GetCatalog(*con.context, Identifier(catalog_name));
		CreateTypeInfo info("header_override_type",
		                    LogicalType(LogicalType::VARCHAR).WithAlias("header_override_type"));
		info.SetQualifiedName(QualifiedName(catalog.GetName(), Identifier("main"), Identifier("header_override_type")));
		info.extension_name = Identifier("core_functions");
		MetaTransaction::Get(*con.context)
		    .ModifyDatabase(catalog.GetAttached(), DatabaseModificationType::CREATE_CATALOG_ENTRY);
		REQUIRE(catalog.CreateType(*con.context, info));
		REQUIRE_NO_FAIL(con.Query("COMMIT"));
	}
	{
		std::ofstream output(path, std::ios::binary | std::ios::trunc);
		output.write(original.data(), original.size());
		REQUIRE(output.good());
	}
	for (idx_t i = 0; i < 2; i++) {
		DuckDB db(path);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("BEGIN"));
		auto &entry =
		    Catalog::GetEntry<TypeCatalogEntry>(*con.context, QualifiedName(Identifier("header_override_type")));
		REQUIRE(entry.extension_name == Identifier("core_functions"));
		REQUIRE_NO_FAIL(con.Query("COMMIT"));
		auto result = con.Query("SELECT count(*) FROM legacy.payload");
		REQUIRE_NO_FAIL(*result);
		CHECK_COLUMN(result, 0, {2});
	}
	DeleteDatabase(path);
}
static void OpenCheckpointDiagnosticDatabase(CAPITester &tester, const char *path, bool enabled = true) {
	duckdb_config config = nullptr;
	REQUIRE(duckdb_create_config(&config) == DuckDBSuccess);
	REQUIRE(duckdb_set_config(config, "anybase_checkpoint_diagnostics", enabled ? "true" : "false") == DuckDBSuccess);
	auto status = duckdb_open_ext(path, &tester.database, config, nullptr);
	duckdb_destroy_config(&config);
	REQUIRE(status == DuckDBSuccess);
	REQUIRE(duckdb_connect(tester.database, &tester.connection) == DuckDBSuccess);
}

TEST_CASE("Checkpoint diagnostics are opt-in at database open", "[capi][checkpoint_diagnostics]") {
	CAPITester tester;
	SECTION("Default configuration") {
		REQUIRE(tester.OpenDatabase(nullptr));
	}
	SECTION("Explicitly disabled") {
		OpenCheckpointDiagnosticDatabase(tester, nullptr, false);
	}
	REQUIRE_FALSE(tester.Query("SELECT current_setting('anybase_checkpoint_diagnostics')")->Fetch<bool>(0, 0));
	REQUIRE(tester.Query("SET GLOBAL anybase_checkpoint_diagnostics = true")->HasError());
	REQUIRE(tester.Query("RESET anybase_checkpoint_diagnostics")->HasError());
	char *json = nullptr;
	char *error = nullptr;
	REQUIRE(duckdb_get_checkpoint_diagnostics(tester.database, nullptr, &json, &error) == DuckDBError);
	REQUIRE(json == nullptr);
	REQUIRE(error);
	string message(error);
	duckdb_free(error);
	REQUIRE(message.find("anybase_checkpoint_diagnostics=true") != string::npos);
	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE diagnostic_disabled(i INTEGER)"));
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO diagnostic_disabled VALUES (0)"));
	REQUIRE_NO_FAIL(tester.Query("BEGIN"));
	REQUIRE_NO_FAIL(tester.Query("UPDATE diagnostic_disabled SET i = 1"));
	auto &context = *reinterpret_cast<Connection *>(tester.connection)->context;
	auto database = DatabaseManager::Get(context).GetDatabase(DatabaseManager::GetDefaultDatabase(context));
	auto &transaction = DuckTransaction::Get(context, *database);
	REQUIRE_FALSE(transaction.diagnostics);
	REQUIRE_FALSE(transaction.GetTransactionManager().CheckpointDiagnosticsEnabled());
	REQUIRE_NO_FAIL(tester.Query("COMMIT"));
	REQUIRE_NO_FAIL(tester.Query("FORCE CHECKPOINT"));
	bool registered = false;
	for (idx_t i = 0; i < duckdb_config_count(); i++) {
		const char *name = nullptr;
		const char *description = nullptr;
		REQUIRE(duckdb_get_config_flag(i, &name, &description) == DuckDBSuccess);
		registered |= string(name) == "anybase_checkpoint_diagnostics";
	}
	REQUIRE(registered);
}

static duckdb::unique_ptr<JSONDocument> CheckpointDiagnostics(duckdb_database database, const char *name = nullptr) {
	char *json = nullptr;
	char *error = nullptr;
	auto status = duckdb_get_checkpoint_diagnostics(database, name, &json, &error);
	string message = error ? error : "";
	duckdb_free(error);
	INFO(message);
	REQUIRE(status == DuckDBSuccess);
	REQUIRE(json);
	string text(json);
	duckdb_free(json);
	return JSONDocument::Parse(text.data(), text.size());
}

static idx_t DiagnosticArraySize(JSONValue array) {
	idx_t count = 0;
	array.IterateArray([&](JSONValue) { count++; });
	return count;
}

TEST_CASE("Checkpoint diagnostics do not start transactions and validate inputs", "[capi][checkpoint_diagnostics]") {
	CAPITester tester;
	OpenCheckpointDiagnosticDatabase(tester, nullptr);
	REQUIRE(tester.Query("SELECT current_setting('anybase_checkpoint_diagnostics')")->Fetch<bool>(0, 0));
	REQUIRE(tester.Query("SET GLOBAL anybase_checkpoint_diagnostics = false")->HasError());
	auto snapshot = CheckpointDiagnostics(tester.database);
	auto root = snapshot->GetRoot();
	REQUIRE(root.GetMember("format_version").GetUnsignedInteger() == 1);
	REQUIRE(DiagnosticArraySize(root.GetMember("active_transactions")) == 0);
	REQUIRE(root.GetMember("wal_bytes").GetUnsignedInteger() == 0);
	REQUIRE(root.GetMember("force_checkpoint_waiters").GetUnsignedInteger() == 0);
	char *json = nullptr;
	char *error = nullptr;
	REQUIRE(duckdb_get_checkpoint_diagnostics(nullptr, nullptr, &json, &error) == DuckDBError);
	REQUIRE(json == nullptr);
	REQUIRE(error);
	duckdb_free(error);
	REQUIRE(duckdb_get_checkpoint_diagnostics(tester.database, nullptr, nullptr, nullptr) == DuckDBError);
	REQUIRE(duckdb_get_checkpoint_diagnostics(tester.database, "missing", &json, &error) == DuckDBError);
	REQUIRE(json == nullptr);
	REQUIRE(error);
	duckdb_free(error);
	REQUIRE_NO_FAIL(tester.Query("ATTACH ':memory:' AS diagnostic_attached"));
	auto attached = CheckpointDiagnostics(tester.database, "diagnostic_attached");
	REQUIRE(attached->GetRoot().GetMember("database").GetString() == "diagnostic_attached");
	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE diagnostic_insert(i INTEGER)"));
	REQUIRE_NO_FAIL(tester.Query("BEGIN"));
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO diagnostic_insert VALUES (1)"));
	auto writer = CheckpointDiagnostics(tester.database);
	REQUIRE(DiagnosticArraySize(writer->GetRoot().GetMember("active_transactions")) == 1);
	writer->GetRoot().GetMember("active_transactions").IterateArray([&](JSONValue transaction) {
		REQUIRE_FALSE(transaction.GetMember("read_only").GetBoolean());
		REQUIRE(transaction.GetMember("holds_vacuum_lock").GetBoolean());
	});
	REQUIRE_NO_FAIL(tester.Query("ROLLBACK"));
}

TEST_CASE("Checkpoint diagnostics identify retained locks while FORCE CHECKPOINT waits",
          "[capi][checkpoint_diagnostics]") {
	auto path = TestCreatePath("checkpoint_diagnostics.db");
	DeleteDatabase(path);
	{
		CAPITester tester;
		OpenCheckpointDiagnosticDatabase(tester, path.c_str());
		REQUIRE_NO_FAIL(tester.Query("CREATE TABLE checkpoint_diagnostic_data(i INTEGER)"));
		REQUIRE_NO_FAIL(tester.Query("INSERT INTO checkpoint_diagnostic_data VALUES (0)"));
		REQUIRE_NO_FAIL(tester.Query("CHECKPOINT"));
		REQUIRE_NO_FAIL(tester.Query("SET checkpoint_threshold = '1KB'"));
		duckdb_connection reader = nullptr;
		duckdb_connection checkpoint = nullptr;
		REQUIRE(duckdb_connect(tester.database, &reader) == DuckDBSuccess);
		REQUIRE(duckdb_connect(tester.database, &checkpoint) == DuckDBSuccess);
		struct Connections {
			duckdb_connection &reader;
			duckdb_connection &checkpoint;
			~Connections() {
				duckdb_disconnect(&reader);
				duckdb_disconnect(&checkpoint);
			}
		} connections {reader, checkpoint};
		REQUIRE(duckdb_query(reader, "BEGIN", nullptr) == DuckDBSuccess);
		REQUIRE(duckdb_query(reader, "SELECT * FROM checkpoint_diagnostic_data", nullptr) == DuckDBSuccess);
		for (idx_t i = 0; i < 20; i++) {
			REQUIRE_NO_FAIL(tester.Query("UPDATE checkpoint_diagnostic_data SET i = i + 1"));
		}
		bool interrupt_checkpoint = false;
		SECTION("Finishes after reader commits") {
		}
		SECTION("Interrupted checkpoint clears its waiting state") {
			interrupt_checkpoint = true;
		}
		auto before = CheckpointDiagnostics(tester.database);
		auto root = before->GetRoot();
		REQUIRE(root.GetMember("wal_bytes").GetUnsignedInteger() > 1024);
		REQUIRE(root.GetMember("checkpoint_wal_size_limit").GetUnsignedInteger() == 1000);
		REQUIRE_FALSE(root.GetMember("last_write_checkpoint_allowed").GetBoolean());
		REQUIRE_FALSE(root.GetMember("last_write_checkpoint_reason").GetString().empty());
		REQUIRE(DiagnosticArraySize(root.GetMember("active_transactions")) == 1);
		REQUIRE(DiagnosticArraySize(root.GetMember("retained_committed_transactions")) > 0);
		root.GetMember("active_transactions").IterateArray([&](JSONValue transaction) {
			REQUIRE(transaction.GetMember("pins_oldest_snapshot").GetBoolean());
			REQUIRE_FALSE(transaction.GetMember("holds_checkpoint_lock").GetBoolean());
		});
		bool retained_lock = false;
		root.GetMember("retained_committed_transactions").IterateArray([&](JSONValue transaction) {
			retained_lock |= transaction.GetMember("holds_checkpoint_lock").GetBoolean();
		});
		REQUIRE(retained_lock);
		atomic<bool> done {false};
		duckdb_state checkpoint_status = DuckDBError;
		std::thread worker([&]() {
			checkpoint_status = duckdb_query(checkpoint, "FORCE CHECKPOINT", nullptr);
			done = true;
		});
		struct WorkerGuard {
			std::thread &worker;
			duckdb_connection reader;
			duckdb_connection checkpoint;
			~WorkerGuard() {
				duckdb_interrupt(checkpoint);
				duckdb_query(reader, "ROLLBACK", nullptr);
				if (worker.joinable()) {
					worker.join();
				}
			}
		} worker_guard {worker, reader, checkpoint};
		bool waiting = false;
		auto deadline = steady_clock::now() + std::chrono::seconds(5);
		while (!done && steady_clock::now() < deadline) {
			auto snapshot = CheckpointDiagnostics(tester.database);
			if (snapshot->GetRoot().GetMember("force_checkpoint_waiters").GetUnsignedInteger() > 0) {
				waiting = true;
				break;
			}
			std::this_thread::sleep_for(std::chrono::milliseconds(1));
		}
		REQUIRE(waiting);
		REQUIRE_FALSE(done.load());
		if (interrupt_checkpoint) {
			duckdb_interrupt(checkpoint);
		} else {
			REQUIRE(duckdb_query(reader, "COMMIT", nullptr) == DuckDBSuccess);
		}
		deadline = steady_clock::now() + std::chrono::seconds(5);
		while (!done && steady_clock::now() < deadline) {
			std::this_thread::sleep_for(std::chrono::milliseconds(1));
		}
		REQUIRE(done.load());
		worker.join();
		REQUIRE(checkpoint_status == (interrupt_checkpoint ? DuckDBError : DuckDBSuccess));
		auto finished = CheckpointDiagnostics(tester.database);
		REQUIRE(finished->GetRoot().GetMember("force_checkpoint_waiters").GetUnsignedInteger() == 0);
		if (interrupt_checkpoint) {
			REQUIRE(duckdb_query(reader, "ROLLBACK", nullptr) == DuckDBSuccess);
			REQUIRE_NO_FAIL(tester.Query("CHECKPOINT"));
		}
		auto after = CheckpointDiagnostics(tester.database);
		REQUIRE(after->GetRoot().GetMember("force_checkpoint_waiters").GetUnsignedInteger() == 0);
		REQUIRE(after->GetRoot().GetMember("checkpoint_shared_locks").GetUnsignedInteger() == 0);
		REQUIRE(after->GetRoot().GetMember("wal_bytes").GetUnsignedInteger() == 0);
	}
	DeleteDatabase(path);
}
//end Anybase changes
