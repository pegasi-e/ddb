//begin Anybase changes
#include "catch.hpp"
#include "duckdb/main/appender.hpp"
#include "test_helpers.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/timestamp.hpp"

#include "duckdb.hpp"
#include "duckdb/storage/storage_info.hpp"
#include <numeric>
#include "duckdb/common/types/conflict_manager.hpp"
#include "duckdb/common/types/constraint_conflict_info.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/execution/index/art/art_operator.hpp"
#include "duckdb/execution/index/index_lock.hpp"
#include "duckdb/execution/index/art/node48.hpp"
#include "duckdb/execution/index/art/node256.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/append_state.hpp"
#include "duckdb/storage/table/data_table_info.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/row_group.hpp"
#include "duckdb/storage/table/column_data.hpp"

#include <vector>
#include <random>
#include <algorithm>
#ifndef _WIN32
#include <sys/time.h>
#endif
using namespace duckdb;
using namespace std;
//
// TEST_CASE("merger increments versions", "[merger]") {
// 	duckdb::unique_ptr<QueryResult> result;
// 	DuckDB db(nullptr);
// 	Connection con(db);
//
// 	REQUIRE_NO_FAIL(con.Query("CREATE TABLE integers(i INTEGER PRIMARY KEY, j INTEGER)"));
// 	REQUIRE_NO_FAIL(con.Query("INSERT INTO integers VALUES (1, 16)"));
//
// 	idx_t tableVersion = 0;
// 	idx_t iColumnVersion = 0;
// 	idx_t jColumnVersion = 0;
//
// 	tableVersion = con.context->GetTableVersion("", "integers");
// 	jColumnVersion = con.context->GetColumnVersion("", "integers", "j");
// 	iColumnVersion = con.context->GetColumnVersion("", "integers", "i");
//
// 	result = con.Query("SELECT j FROM integers");
// 	REQUIRE(CHECK_COLUMN(result, 0, {16}));
//
// 	// REQUIRE_NO_FAIL(con.Query("BEGIN TRANSACTION"));
// 	con.context->BeginTransaction(duckdb::timestamp_t(1000), 1);
//
// 	Merger merger(con, "integers");
// 	merger.BeginRow();
// 	merger.Append<int32_t>(1);
// 	merger.Append<int32_t>(18);
// 	merger.EndRow();
//
// 	merger.Flush();
//
// 	REQUIRE_NO_FAIL(con.Query("COMMIT TRANSACTION"));
//
// 	auto newTableVersion = con.context->GetTableVersion("", "integers");
// 	auto newJColumnVersion = con.context->GetColumnVersion("", "integers", "j");
// 	auto newIColumnVersion = con.context->GetColumnVersion("", "integers", "i");
//
// 	REQUIRE(tableVersion + 1 == newTableVersion);
// 	REQUIRE(jColumnVersion + 1 == newJColumnVersion);
// 	REQUIRE(iColumnVersion == newIColumnVersion);
//
// 	con.context->BeginTransaction(duckdb::timestamp_t(2000), 1);
//
// 	Merger merger2(con, "integers");
// 	merger2.BeginRow();
// 	merger2.Append<int32_t>(1);
// 	merger2.Append<int32_t>(22);
// 	merger2.EndRow();
//
// 	merger2.Flush();
//
// 	REQUIRE_NO_FAIL(con.Query("COMMIT TRANSACTION"));
//
// 	newTableVersion = con.context->GetTableVersion("", "integers");
// 	newJColumnVersion = con.context->GetColumnVersion("", "integers", "j");
// 	newIColumnVersion = con.context->GetColumnVersion("", "integers", "i");
//
// 	REQUIRE(tableVersion + 2 == newTableVersion);
// 	REQUIRE(jColumnVersion + 2 == newJColumnVersion);
// 	REQUIRE(iColumnVersion == newIColumnVersion);
//
// 	result = con.Query("SELECT j FROM integers");
// 	REQUIRE(CHECK_COLUMN(result, 0, {22}));
// }
//
// TEST_CASE("Basic merger tests", "[merger]") {
// 	duckdb::unique_ptr<QueryResult> result;
// 	DuckDB db(nullptr);
// 	Connection con(db);
//
// 	REQUIRE_NO_FAIL(con.Query("CREATE TABLE integers(i INTEGER PRIMARY KEY, j INTEGER)"));
// 	REQUIRE_NO_FAIL(con.Query("INSERT INTO integers VALUES (1, 16)"));
//
// 	result = con.Query("SELECT j FROM integers");
// 	REQUIRE(CHECK_COLUMN(result, 0, {16}));
//
// 	REQUIRE_NO_FAIL(con.Query("BEGIN TRANSACTION"));
// 	Merger merger(con, "integers");
// 	merger.BeginRow();
// 	merger.Append<int32_t>(1);
// 	merger.Append<int32_t>(18);
// 	merger.EndRow();
//
// 	merger.Flush();
//
// 	REQUIRE_NO_FAIL(con.Query("COMMIT TRANSACTION"));
//
// 	result = con.Query("SELECT j FROM integers");
// 	REQUIRE(CHECK_COLUMN(result, 0, {18}));
// }
//
// TEST_CASE("Test multiple AppendRow", "[merger]") {
// 	duckdb::unique_ptr<QueryResult> result;
// 	DuckDB db(nullptr);
// 	Connection con(db);
//
// 	REQUIRE_NO_FAIL(con.Query("CREATE TABLE integers(i INTEGER PRIMARY KEY, j INTEGER)"));
//
// 	// append a bunch of values
// 	{
// 		Appender appender(con, "integers");
// 		for (size_t i = 0; i < 2000; i++) {
// 		  appender.AppendRow((int32_t)(i), (int32_t)(i));
// 		}
// 		appender.Close();
// 	}
//
// 	// merge rows
// 	// change even key value
// 	duckdb::vector<duckdb::Value> values;
// 	{
// 		Merger merger(con, "integers");
// 		for (size_t i = 0; i < 2000; i++) {
// 		  if ((i % 2 ) == 0) {
// 		    merger.AppendRow( (int32_t)(i),  (int32_t)(2*i));
// 		    values.push_back(duckdb::Value((int32_t)(2*i)));
// 		  }
// 		  else {
// 		    values.push_back(duckdb::Value((int32_t)i));
// 		  }
// 		}
// 		merger.Close();
// 	}
//
// 	result = con.Query("SELECT j FROM integers");
// 	REQUIRE(CHECK_COLUMN(result, 0, values));
// }
//
// TEST_CASE("Test merging out of key order", "[merger]") {
// 	duckdb::unique_ptr<QueryResult> result;
// 	DuckDB db(nullptr);
// 	Connection con(db);
//
// 	REQUIRE_NO_FAIL(con.Query("CREATE TABLE test(i BIGINT, j VARCHAR, b VARCHAR, PRIMARY KEY (i))"));
//
// 	auto number_of_values = 2000;
// 	std::vector<idx_t> key_ids;
// 	duckdb::vector<duckdb::Value> key_values;
// 	duckdb::vector<duckdb::Value> j_values;
// 	duckdb::vector<duckdb::Value> b_values;
//
// 	// append a bunch of values
// 	Appender appender(con, "test");
// 	for (int32_t i = 0; i < number_of_values; i++) {
// 		auto index_string = std::to_string(i);
// 		appender.AppendRow(i, (string_t)("j-" + index_string), (string_t)("b-" + index_string));
//
// 		key_ids.push_back(i);
// 		key_values.push_back(duckdb::Value(i));
// 		j_values.push_back(duckdb::Value("uj-" + index_string));
// 		b_values.push_back(duckdb::Value("ub-" + index_string));
// 	}
// 	appender.Close();
//
// 	auto rng = std::default_random_engine {random_device{}()};
// 	std::shuffle(std::begin(key_ids), std::end(key_ids), rng);
//
// 	// merge rows
// 	Merger merger(con, "test");
// 	for (idx_t i = 0; i < key_ids.size(); i++) {
// 		int32_t key_value = key_ids[i];
// 		auto j_update_value = j_values[key_value];
// 		auto b_update_value = b_values[key_value];
//
// 		merger.AppendRow(key_value, j_update_value, b_update_value);
// 	}
// 	merger.Close();
//
// 	result = con.Query("SELECT * FROM test");
// 	REQUIRE(CHECK_COLUMN(result, 0, key_values));
// 	REQUIRE(CHECK_COLUMN(result, 1, j_values));
// 	REQUIRE(CHECK_COLUMN(result, 2, b_values));
// }
//
// TEST_CASE("Partial merge tests", "[merger]") {
// 	duckdb::unique_ptr<QueryResult> result;
// 	DuckDB db(nullptr);
// 	Connection con(db);
//
// 	REQUIRE_NO_FAIL(con.Query("CREATE TABLE integers(i BIGINT, b VARCHAR default 'abc', j int, k int default 9, PRIMARY
// KEY (i))"));
//
// 	// append a bunch of values
// 	duckdb::vector<idx_t> values;
// 	Appender appender(con, "integers");
// 	for (idx_t i = 0; i < 1; i++) {
// 		auto num = i;
// 		auto key = "key-" + std::to_string(num);
// 		appender.AppendRow((int64_t)(num), duckdb::Value(key.c_str()), (int32_t) i, (int32_t) i);
// 		values.push_back(num);
// 	}
// 	appender.Close();
//
// 	duckdb::vector<std::string> columns = {"j", "i"};
//
// 	Merger merger(con, "integers");
// 	for (auto &column : columns) {
// 		merger.AddColumn(column);
// 	}
// 	merger.AppendRow(33, 0);
// 	merger.Close();
//
// 	result = con.Query("SELECT b, j, k FROM integers");
// 	REQUIRE(CHECK_COLUMN(result, 0, {"key-0"}));
// 	REQUIRE(CHECK_COLUMN(result, 1, {33}));
// 	REQUIRE(CHECK_COLUMN(result, 2, {0}));
//
// 	duckdb::vector<std::string> columns2 = {"k", "i"};
//
// 	Merger merger2(con, "integers");
// 	for (auto &column : columns2) {
// 		merger2.AddColumn(column);
// 	}
// 	merger2.AppendRow(44, 0);
// 	merger2.Close();
//
// 	result = con.Query("SELECT b, j, k FROM integers");
// 	REQUIRE(CHECK_COLUMN(result, 0, {"key-0"}));
// 	REQUIRE(CHECK_COLUMN(result, 1, {33}));
// 	REQUIRE(CHECK_COLUMN(result, 2, {44}));
// }
//
// TEST_CASE("Merger new rows add defaults", "[merger]") {
// 	duckdb::unique_ptr<QueryResult> result;
// 	DuckDB db(nullptr);
// 	Connection con(db);
//
// 	REQUIRE_NO_FAIL(con.Query("CREATE TABLE integers(i BIGINT, b VARCHAR default 'abc', j int, k int default 9, PRIMARY
// KEY (i))"));
//
// 	// append a bunch of values
// 	duckdb::vector<idx_t> values;
// 	Appender appender(con, "integers");
// 	for (idx_t i = 0; i < 1; i++) {
// 		auto num = i;
// 		auto key = "key-" + std::to_string(num);
// 		appender.AppendRow((int64_t)(num), duckdb::Value(key.c_str()), (int32_t) i, (int32_t) i);
// 		values.push_back(num);
// 	}
// 	appender.Close();
//
// 	duckdb::vector<std::string> columns = {"j", "i"};
//
// 	Merger merger(con, "integers");
// 	for (auto &column : columns) {
// 		merger.AddColumn(column);
// 	}
// 	merger.AppendRow(33, 1);
// 	merger.Close();
//
// 	result = con.Query("SELECT b, j, k FROM integers");
// 	REQUIRE(CHECK_COLUMN(result, 0, {"key-0", "abc"}));
// 	REQUIRE(CHECK_COLUMN(result, 1, {0, 33}));
// 	REQUIRE(CHECK_COLUMN(result, 2, {0, 9}));
// }

static void GroupingQuery(Connection &con, const string &sql) {
	auto result = con.Query(sql);
	REQUIRE_FALSE(result->HasError());
}

TEST_CASE("Unordered Merger grouping preserves full buckets and partial row groups", "[merger][grouping]") {
	DuckDB db(nullptr);
	Connection con(db);
	const idx_t existing = DEFAULT_ROW_GROUP_SIZE + 37;
	const idx_t count = existing + 3;
	GroupingQuery(con, "CREATE TABLE grouping_target(id BIGINT PRIMARY KEY, n BIGINT, s VARCHAR)");
	GroupingQuery(con, "INSERT INTO grouping_target SELECT i, -1, 'initial' FROM range(" + std::to_string(existing) +
	                       ") t(i)");

	std::vector<idx_t> order(count);
	std::iota(order.begin(), order.end(), 0);
	SECTION("Shuffled row IDs within buckets") {
		std::mt19937 rng(20261021);
		std::shuffle(order.begin(), order.end(), rng);
	}
	SECTION("Sorted buckets presented in reverse order") {
		std::sort(order.begin(), order.end(), [](idx_t a, idx_t b) {
			auto a_bucket = a / STANDARD_VECTOR_SIZE;
			auto b_bucket = b / STANDARD_VECTOR_SIZE;
			return a_bucket == b_bucket ? a < b : a_bucket > b_bucket;
		});
	}
	DataChunk batch;
	batch.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::VARCHAR},
	                 count);
	batch.SetCardinality(count);
	for (idx_t r = 0; r < count; ++r) {
		auto id = order[r];
		batch.SetValue(0, r, Value::BIGINT(id));
		batch.SetValue(1, r, id % 7 == 0 ? Value(LogicalType::BIGINT) : Value::BIGINT(id * 3));
		batch.SetValue(
		    2, r, id % 11 == 0 ? Value(LogicalType::VARCHAR) : Value("updated payload for row " + std::to_string(id)));
	}
	GroupingQuery(con, "BEGIN");
	{
		Merger merger(con, "grouping_target");
		merger.AppendDataChunk(batch);
		merger.Close();
	}
	GroupingQuery(con, "COMMIT");
	auto verify = [&]() {
		auto result = con.Query("SELECT count(*), count(*) FILTER (WHERE "
		                        "n IS DISTINCT FROM CASE WHEN id % 7 = 0 THEN NULL ELSE id * 3 END OR "
		                        "s IS DISTINCT FROM CASE WHEN id % 11 = 0 THEN NULL "
		                        "ELSE 'updated payload for row ' || id::VARCHAR END) FROM grouping_target");
		REQUIRE_FALSE(result->HasError());
		REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == int64_t(count));
		REQUIRE(result->Collection().GetValue(1, 0).GetValue<int64_t>() == 0);
	};
	verify();

	// Full-bucket updates must retain transaction rollback behavior.
	for (idx_t r = 0; r < count; ++r) {
		batch.SetValue(1, r, Value::BIGINT(-777));
		batch.SetValue(2, r, Value("rolled back payload"));
	}
	GroupingQuery(con, "BEGIN");
	{
		Merger merger(con, "grouping_target");
		merger.AppendDataChunk(batch);
		merger.Close();
	}
	GroupingQuery(con, "ROLLBACK");
	verify();

	// A duplicate must be rejected before a vector-sized bucket could overflow.
	DataChunk duplicates;
	duplicates.Initialize(Allocator::DefaultAllocator(), batch.GetTypes(), STANDARD_VECTOR_SIZE + 1);
	duplicates.SetCardinality(STANDARD_VECTOR_SIZE + 1);
	for (idx_t r = 0; r <= STANDARD_VECTOR_SIZE; ++r) {
		duplicates.SetValue(0, r, Value::BIGINT(r == STANDARD_VECTOR_SIZE ? 0 : STANDARD_VECTOR_SIZE - 1 - r));
		duplicates.SetValue(1, r, Value::BIGINT(-999));
		duplicates.SetValue(2, r, Value("duplicate payload"));
	}
	GroupingQuery(con, "BEGIN");
	{
		Merger merger(con, "grouping_target");
		merger.AppendDataChunk(duplicates);
		string error;
		try {
			merger.Close();
		} catch (const std::exception &ex) {
			error = ex.what();
		}
		merger.Clear();
		REQUIRE(error.find("can not update the same row twice") != string::npos);
	}
	GroupingQuery(con, "ROLLBACK");
	verify();
}

TEST_CASE("Merger duplicate-target checks preserve ordered and sparse inputs", "[merger][duplicates]") {
	DuckDB db(nullptr);
	Connection con(db);
	GroupingQuery(con, "CREATE TABLE duplicate_target(id BIGINT PRIMARY KEY, n BIGINT)");
	GroupingQuery(con, "INSERT INTO duplicate_target SELECT i, 0 FROM range(8197) t(i) ORDER BY i");
	std::vector<int64_t> keys;
	bool duplicate = false;
	SECTION("Ordered unique targets") {
		keys = {0, 1, 63, 64, 65, 8196};
	}
	SECTION("Unordered targets across bit boundaries") {
		keys = {64, 1, 63, 0, 65, 2, 127, 126};
	}
	SECTION("Adjacent duplicate targets") {
		keys = {0, 63, 63, 8196};
		duplicate = true;
	}
	SECTION("Nonadjacent duplicate targets in a compact range") {
		keys = {64, 0, 63, 64};
		duplicate = true;
	}
	SECTION("Sparse unique targets") {
		keys = {8196, 0, 4096};
	}
	SECTION("Sparse duplicate targets") {
		keys = {8196, 0, 8196};
		duplicate = true;
	}
	SECTION("Single target") {
		keys = {64};
	}

	DataChunk batch;
	batch.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT, LogicalType::BIGINT}, keys.size());
	batch.SetCardinality(keys.size());
	int64_t expected_sum = 0;
	for (idx_t i = 0; i < keys.size(); ++i) {
		batch.SetValue(0, i, Value::BIGINT(keys[i]));
		batch.SetValue(1, i, Value::BIGINT(keys[i] * 3 + 1));
		expected_sum += keys[i] * 3 + 1;
	}
	GroupingQuery(con, "BEGIN");
	{
		Merger merger(con, "duplicate_target");
		merger.AppendDataChunk(batch);
		string error;
		try {
			merger.Close();
		} catch (const std::exception &ex) {
			error = ex.what();
		}
		merger.Clear();
		if (duplicate) {
			REQUIRE(error.find("can not update the same row twice") != string::npos);
		} else {
			REQUIRE(error.empty());
			auto result = con.Query("SELECT sum(n), count(*) FILTER (WHERE n <> 0) FROM duplicate_target");
			REQUIRE_FALSE(result->HasError());
			REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == expected_sum);
			REQUIRE(result->Collection().GetValue(1, 0).GetValue<int64_t>() == int64_t(keys.size()));
		}
	}
	GroupingQuery(con, "ROLLBACK");
	auto result = con.Query("SELECT count(*), sum(n) FROM duplicate_target");
	REQUIRE_FALSE(result->HasError());
	REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == 8197);
	REQUIRE(result->Collection().GetValue(1, 0).GetValue<int64_t>() == 0);
}

TEST_CASE("Merger duplicate-target checks handle transaction-local row IDs", "[merger][duplicates]") {
	DuckDB db(nullptr);
	Connection con(db);
	GroupingQuery(con, "CREATE TABLE local_duplicate_target(id BIGINT PRIMARY KEY, n BIGINT)");
	GroupingQuery(con, "INSERT INTO local_duplicate_target VALUES (-1, 0)");
	GroupingQuery(con, "BEGIN");
	GroupingQuery(con, "INSERT INTO local_duplicate_target SELECT i, 0 FROM range(8197) t(i) ORDER BY i");
	std::vector<int64_t> keys;
	bool duplicate = true;
	SECTION("Ordered local targets") {
		keys = {0, 8196};
		duplicate = false;
	}
	SECTION("Compact unordered local duplicates") {
		for (int64_t i = 15; i >= 0; --i)
			keys.push_back(i);
		keys.push_back(15);
	}
	SECTION("Sparse local duplicates") {
		keys = {8196, 0, 8196};
	}
	DataChunk batch;
	batch.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT, LogicalType::BIGINT}, keys.size());
	batch.SetCardinality(keys.size());
	for (idx_t i = 0; i < keys.size(); ++i) {
		batch.SetValue(0, i, Value::BIGINT(keys[i]));
		batch.SetValue(1, i, Value::BIGINT(17));
	}
	{
		Merger merger(con, "local_duplicate_target");
		merger.AppendDataChunk(batch);
		string error;
		try {
			merger.Close();
		} catch (const std::exception &ex) {
			error = ex.what();
		}
		merger.Clear();
		if (duplicate) {
			REQUIRE(error.find("can not update the same row twice") != string::npos);
		} else {
			REQUIRE(error.empty());
			auto result = con.Query("SELECT sum(n) FROM local_duplicate_target");
			REQUIRE_FALSE(result->HasError());
			REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == 34);
		}
	}
	GroupingQuery(con, "ROLLBACK");
	auto result = con.Query("SELECT count(*), sum(n) FROM local_duplicate_target");
	REQUIRE_FALSE(result->HasError());
	REQUIRE(result->Collection().GetValue(0, 0).GetValue<int64_t>() == 1);
	REQUIRE(result->Collection().GetValue(1, 0).GetValue<int64_t>() == 0);
}

TEST_CASE("Conflict recording deduplicates input positions across indexes", "[merger][conflicts]") {
	unordered_set<column_t> target;
	ConflictInfo info(target);
	const idx_t size = 8197;
	ConflictManager manager(VerifyExistenceType::APPEND, size, &info);
	manager.SetMode(ConflictManagerMode::SCAN);
	REQUIRE_FALSE(manager.HasConflicts());
	REQUIRE_FALSE(manager.AddNull(0));
	REQUIRE_FALSE(manager.HasConflicts());
	const idx_t positions[] = {4096, 0, 8196, 63, 64, 65, 2047, 2048};
	for (idx_t i = 0; i < 8; ++i) {
		REQUIRE_FALSE(manager.AddHit(positions[i], row_t(100 + i)));
	}
	manager.FinishLookup(); // Untargeted DO NOTHING can scan further unique indexes.
	for (idx_t i = 0; i < 8; ++i) {
		REQUIRE_FALSE(manager.AddHit(positions[i], row_t(900 + i)));
	}
	REQUIRE(manager.ConflictCount() == 8);
	for (idx_t i = 0; i < 8; ++i) {
		REQUIRE(manager.GetInvertedSel().get_index(i) == positions[i]);
		REQUIRE(FlatVector::GetData<row_t>(manager.GetRowIds())[i] == row_t(100 + i));
		REQUIRE(manager.GetFirstValidity().RowIsValid(positions[i]));
	}
	REQUIRE(manager.GetFirstInvalidIndex(size).GetIndex() == 0);
	REQUIRE(manager.GetFirstInvalidIndex(size, true).GetIndex() == 1);
	manager.SetMode(ConflictManagerMode::THROW);
	REQUIRE_FALSE(manager.AddHit(4096, 123));
	REQUIRE(manager.AddHit(1, 123));
}

TEST_CASE("Conflict recording preserves empty and finished manager behavior", "[merger][conflicts]") {
	ConflictManager throwing(VerifyExistenceType::APPEND, 2);
	REQUIRE(throwing.AddHit(0, 123));
	REQUIRE_FALSE(throwing.AddNull(1));
	REQUIRE_FALSE(throwing.HasConflicts());
	unordered_set<column_t> target {0};
	ConflictInfo info(target);
	ConflictManager manager(VerifyExistenceType::APPEND, 2, &info);
	manager.SetMode(ConflictManagerMode::SCAN);
	manager.FinishLookup(); // No hits must not finish a scan.
	REQUIRE_FALSE(manager.HasConflicts());
	REQUIRE_FALSE(manager.AddHit(1, 42));
	manager.FinishLookup(); // Duplicate matching indexes must not record new hits.
	REQUIRE_FALSE(manager.AddHit(0, 99));
	REQUIRE(manager.ConflictCount() == 1);
	manager.SetMode(ConflictManagerMode::THROW);
	REQUIRE_FALSE(manager.AddHit(1, 42));
	REQUIRE(manager.AddHit(0, 99));
}

TEST_CASE("Hit dispatch preserves secondary hits and foreign key null checks", "[merger][conflicts]") {
	unordered_set<column_t> target {0};
	ConflictInfo info(target);
	SECTION("Secondary hits respect THROW and finished scans") {
		ConflictManager manager(VerifyExistenceType::APPEND, 4, &info);
		REQUIRE(manager.AddSecondHit(0, 20));
		REQUIRE_FALSE(manager.HasConflicts());
		manager.SetMode(ConflictManagerMode::SCAN);
		REQUIRE_FALSE(manager.AddHit(2, 10));
		REQUIRE_FALSE(manager.AddSecondHit(2, 20));
		REQUIRE(manager.ConflictCount() == 1);

		manager.FinishLookup();
		REQUIRE_FALSE(manager.AddHit(1, 30));
		REQUIRE_FALSE(manager.AddSecondHit(1, 40));
		REQUIRE(manager.ConflictCount() == 1);
		REQUIRE_FALSE(manager.GetFirstValidity().RowIsValid(1));
		manager.SetMode(ConflictManagerMode::THROW);
		REQUIRE_FALSE(manager.AddSecondHit(2, 99));
		REQUIRE(manager.AddSecondHit(1, 99));
		DuckDB db(nullptr);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE dispatch_rows AS SELECT i FROM range(11) t(i)"));
		con.context->RunFunctionInTransaction([&]() {
			auto &table = Catalog::GetEntry<DuckTableEntry>(*con.context, QualifiedName("", "main", "dispatch_rows"));
			auto &transaction = DuckTransaction::Get(*con.context, table.ParentCatalog());
			manager.FinalizeGlobal(transaction, table.GetStorage());
			REQUIRE(FlatVector::GetData<row_t>(manager.GetRowIds())[0] == 10);
		});
	}
	SECTION("Foreign key NULL hits keep their existence-check semantics") {
		ConflictManager manager(VerifyExistenceType::APPEND_FK, 4, &info);
		REQUIRE(manager.AddNull(1));
		REQUIRE_FALSE(manager.HasConflicts());
		manager.SetMode(ConflictManagerMode::SCAN);
		REQUIRE_FALSE(manager.AddNull(1));
		REQUIRE(manager.ConflictCount() == 1);
		REQUIRE(manager.GetFirstValidity().RowIsValid(1));
		manager.SetMode(ConflictManagerMode::THROW);
		REQUIRE_FALSE(manager.AddNull(1));
		REQUIRE(manager.AddNull(2));
		ConflictManager deleting(VerifyExistenceType::DELETE_FK, 4, &info);
		REQUIRE_FALSE(deleting.AddNull(1));
		REQUIRE_FALSE(deleting.HasConflicts());
	}
}

static void ConflictQuery(Connection &con, const string &sql) {
	auto result = con.Query(sql);
	INFO(sql);
	REQUIRE_FALSE(result->HasError());
}
static int64_t ConflictScalar(Connection &con, const string &sql) {
	auto result = con.Query(sql);
	INFO(sql);
	REQUIRE_FALSE(result->HasError());
	return result->Collection().GetValue(0, 0).GetValue<int64_t>();
}

TEST_CASE("SQL conflict checks retain secondary unique and null semantics", "[merger][conflicts]") {
	DuckDB db(nullptr);
	Connection con(db);
	ConflictQuery(con, "CREATE TABLE conflict_target(id INTEGER PRIMARY KEY, u INTEGER UNIQUE, n INTEGER)");
	ConflictQuery(con, "INSERT INTO conflict_target VALUES (1, 10, 100), (2, 20, 200)");
	ConflictQuery(con,
	              "INSERT INTO conflict_target VALUES (1, 10, 999), (3, 20, 999), (4, 40, 400) ON CONFLICT DO NOTHING");
	REQUIRE(ConflictScalar(con, "SELECT count(*) FROM conflict_target") == 3);
	REQUIRE(ConflictScalar(con, "SELECT sum(n) FROM conflict_target") == 700);
	ConflictQuery(con, "INSERT INTO conflict_target VALUES (1, 10, 101) ON CONFLICT(id) DO UPDATE SET n=excluded.n");
	REQUIRE(ConflictScalar(con, "SELECT n FROM conflict_target WHERE id=1") == 101);
	{
		auto result =
		    con.Query("INSERT INTO conflict_target VALUES (5, 20, 500) ON CONFLICT(id) DO UPDATE SET n=excluded.n");
		REQUIRE(result->HasError());
	}
	{
		auto result = con.Query("INSERT INTO conflict_target VALUES (1, 50, 500)");
		REQUIRE(result->HasError());
	}
	// Separate statements avoid the fork's existing multi-row DO NOTHING NULL deduplication behavior.
	ConflictQuery(con, "INSERT INTO conflict_target VALUES (6, NULL, 600) ON CONFLICT DO NOTHING");
	ConflictQuery(con, "INSERT INTO conflict_target VALUES (7, NULL, 700) ON CONFLICT DO NOTHING");
	REQUIRE(ConflictScalar(con, "SELECT count(*) FROM conflict_target WHERE u IS NULL") == 2);
	ConflictQuery(con, "CREATE TABLE conflict_child(id INTEGER REFERENCES conflict_target(id))");
	ConflictQuery(con, "INSERT INTO conflict_child VALUES (1), (NULL)");
	{
		auto result = con.Query("INSERT INTO conflict_child VALUES (999)");
		REQUIRE(result->HasError());
	}
	{
		auto result = con.Query("DELETE FROM conflict_target WHERE id=1");
		REQUIRE(result->HasError());
	}
}

TEST_CASE("Conflict checks choose visible row IDs after delete and reinsertion", "[merger][conflicts]") {
	DuckDB db(nullptr);
	Connection writer(db), reader(db);
	ConflictQuery(writer, "CREATE TABLE conflict_visible(id INTEGER PRIMARY KEY, n INTEGER)");
	ConflictQuery(writer, "INSERT INTO conflict_visible VALUES (1, 10)");
	ConflictQuery(reader, "BEGIN");
	REQUIRE(ConflictScalar(reader, "SELECT n FROM conflict_visible WHERE id=1") == 10);
	ConflictQuery(writer, "BEGIN");
	ConflictQuery(writer, "DELETE FROM conflict_visible WHERE id=1");
	ConflictQuery(writer, "INSERT INTO conflict_visible VALUES (1, 20)");
	ConflictQuery(writer, "COMMIT");
	ConflictQuery(writer, "INSERT INTO conflict_visible VALUES (1, 30) ON CONFLICT(id) DO UPDATE SET n=excluded.n");
	REQUIRE(ConflictScalar(writer, "SELECT n FROM conflict_visible WHERE id=1") == 30);
	REQUIRE(ConflictScalar(reader, "SELECT n FROM conflict_visible WHERE id=1") == 10);
	ConflictQuery(reader, "COMMIT");
}

TEST_CASE("ART prefix comparisons preserve string hits and misses at word boundaries",
          "[merger][conflicts][artprefix]") {
	DuckDB db(nullptr);
	Connection con(db);
	std::vector<idx_t> lengths;
	for (idx_t n = 0; n <= 33; n++) {
		lengths.push_back(n);
	}
	for (idx_t n : {63, 64, 127, 238, 239, 240, 241, 479, 480, 511}) {
		lengths.push_back(n);
	}
	for (auto n : lengths) {
		INFO("shared prefix length: " << n);
		ConflictQuery(con, "CREATE TABLE prefix_target(k VARCHAR PRIMARY KEY, v INTEGER)");
		string base(n, 'a');
		set<string> keys {base, base + "suffix", base + "other", base.substr(0, n / 2), base + string("\0tail", 5)};
		set<idx_t> positions;
		for (idx_t i = 0; i < MinValue<idx_t>(n, 34); i++) {
			positions.insert(i);
		}
		if (n) {
			positions.insert(n / 2);
			positions.insert(n - 1);
		}
		if (n > 239) {
			positions.insert(239);
		}
		for (auto pos : positions) {
			auto mismatch = base;
			mismatch[pos] = 'b';
			keys.insert(mismatch);
		}
		int32_t value = 0;
		// Insert longer keys before their shorter prefixes to exercise bounded misses.
		for (auto it = keys.rbegin(); it != keys.rend(); ++it) {
			auto &key = *it;
			auto inserted = con.Query("INSERT INTO prefix_target VALUES (?, ?)", key, value);
			REQUIRE_FALSE(inserted->HasError());
			value++;
		}
		value = 10000;
		for (auto &key : keys) {
			auto duplicate = con.Query("INSERT INTO prefix_target VALUES (?, -1)", key);
			REQUIRE(duplicate->HasError());
			auto updated = con.Query(
			    "INSERT INTO prefix_target VALUES (?, ?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", key, value);
			REQUIRE_FALSE(updated->HasError());
			auto fetched = con.Query("SELECT v FROM prefix_target WHERE k=?", key);
			REQUIRE_FALSE(fetched->HasError());
			auto chunk = fetched->Fetch();
			REQUIRE(chunk);
			REQUIRE(chunk->size() == 1);
			REQUIRE(chunk->GetValue(0, 0).GetValue<int32_t>() == value);
			value++;
		}
		auto missing = base + "__missing__";
		auto inserted =
		    con.Query("INSERT INTO prefix_target VALUES (?, -7) ON CONFLICT(k) DO UPDATE SET v=excluded.v", missing);
		REQUIRE_FALSE(inserted->HasError());
		REQUIRE(ConflictScalar(con, "SELECT count(*) FROM prefix_target") == int64_t(keys.size() + 1));
		auto fetched = con.Query("SELECT v FROM prefix_target WHERE k=?", missing);
		REQUIRE_FALSE(fetched->HasError());
		auto chunk = fetched->Fetch();
		REQUIRE(chunk);
		REQUIRE(chunk->size() == 1);
		REQUIRE(chunk->GetValue(0, 0).GetValue<int32_t>() == -7);
		ConflictQuery(con, "DROP TABLE prefix_target");
	}
}

TEST_CASE("ART lookup dispatch preserves node types and terminal node identity", "[merger][conflicts][artdispatch]") {
	DuckDB db(nullptr);
	Connection con(db);
	ConflictQuery(con, "CREATE TABLE dispatch_target(k INTEGER)");
	ConflictQuery(con, "CREATE UNIQUE INDEX dispatch_idx ON dispatch_target(k)");
	con.context->RunFunctionInTransaction([&]() {
		auto &table =
		    Catalog::GetEntry<TableCatalogEntry>(*con.context, INVALID_CATALOG, DEFAULT_SCHEMA, "dispatch_target");
		auto index = table.GetStorage().GetDataTableInfo()->GetIndexes().FindEntry("dispatch_idx");
		REQUIRE(index);
		auto handle = index->GetWriteHandle<ART>();
		auto &art = *handle.operator->();
		IndexLock lock(art);
		data_t byte = 0;
		ARTKey key(&byte, 1);
		ARTKey empty_key;
		NodePtr empty;
		REQUIRE_FALSE(ARTOperator::Lookup(art, empty, empty_key, 0));
		for (auto type :
		     {NType::LEAF, NType::LEAF_INLINED, NType::NODE_7_LEAF, NType::NODE_15_LEAF, NType::NODE_256_LEAF}) {
			NodePtr terminal;
			terminal.SetMetadata(static_cast<uint8_t>(type));
			REQUIRE(ARTOperator::Lookup(art, terminal, empty_key, 0).Get() == terminal);
		}
		for (auto metadata : {1, 2, 3, 4, 5, 6, 42, 0}) {
			NodePtr gate;
			gate.SetMetadata(static_cast<uint8_t>(metadata | 0x80));
			REQUIRE(ARTOperator::Lookup(art, gate, empty_key, 0).Get() == gate);
		}
		NodePtr invalid;
		invalid.SetMetadata(42);
		REQUIRE_THROWS_WITH(ARTOperator::Lookup(art, invalid, key, 0),
		                    Catch::Matchers::Contains("Invalid node type for GetAllocatorIdx: 42."));
		// Interleaved lookups must defer later errors and skip NULL lanes.
		{
			array<ARTKey, 8> batch_keys;
			array<ARTOperator::LookupResult, 8> results;
			for (idx_t i = 1; i < 8; i++)
				batch_keys[i] = key;
			ARTOperator::LookupBatch(art, invalid, batch_keys.data(), 5, results);
			REQUIRE_FALSE(results[0].leaf);
			REQUIRE_FALSE(results[0].error);
			for (idx_t i = 1; i < 5; i++) {
				REQUIRE_FALSE(results[i].leaf);
				REQUIRE(bool(results[i].error));
				REQUIRE_THROWS_WITH(std::rethrow_exception(results[i].error),
				                    Catch::Matchers::Contains("Invalid node type for GetAllocatorIdx: 42."));
			}
			NodePtr terminal;
			terminal.SetMetadata(static_cast<uint8_t>(NType::LEAF_INLINED));
			terminal.SetRowId(77);
			ARTOperator::LookupBatch(art, terminal, batch_keys.data(), 8, results);
			REQUIRE_FALSE(results[0].leaf);
			for (idx_t i = 1; i < 8; i++) {
				REQUIRE(results[i].leaf.Get() == terminal);
				REQUIRE_FALSE(results[i].error);
			}
		}
		const NType types[] = {NType::NODE_4, NType::NODE_16, NType::NODE_48, NType::NODE_256};
		const idx_t capacities[] = {4, 16, 48, 256};
		for (idx_t t = 0; t < 4; t++) {
			INFO("internal node type: " << static_cast<int>(types[t]));
			NodePtr root;
			NodePtr::New(art, root, types[t]);
			for (idx_t i = 0; i < capacities[t] - 1; i++) {
				auto child_byte = static_cast<uint8_t>((i * 73) & 255);
				NodePtr child;
				child.SetMetadata(static_cast<uint8_t>(NType::LEAF_INLINED));
				child.SetRowId(1000 + child_byte);
				NodePtr::InsertChild(art, root, child_byte, child);
			}
			REQUIRE(root.GetType() == types[t]);
			for (idx_t base = 0; base < 256; base += 8) {
				array<data_t, 8> bytes;
				array<ARTKey, 8> batch_keys;
				array<ARTOperator::LookupResult, 8> results;
				for (idx_t i = 0; i < 8; i++) {
					bytes[i] = static_cast<data_t>(base + i);
					batch_keys[i] = ARTKey(&bytes[i], 1);
				}
				ARTOperator::LookupBatch(art, root, batch_keys.data(), 8, results);
				for (idx_t i = 0; i < 8; i++) {
					REQUIRE_FALSE(results[i].error);
					auto expected = ARTOperator::Lookup(art, root, batch_keys[i], 0);
					REQUIRE(bool(results[i].leaf) == bool(expected));
					if (expected) {
						REQUIRE(results[i].leaf.Get() == expected.Get());
					}
				}
			}
			for (idx_t b = 0; b < 256; b++) {
				byte = static_cast<data_t>(b);
				auto expected = root.GetChildNode(art, byte);
				auto actual = ARTOperator::Lookup(art, root, key, 0);
				REQUIRE(bool(actual) == bool(expected));
				if (actual) {
					REQUIRE(actual.Get() == expected.Get());
				}
				if (actual) {
					REQUIRE(actual.Get().GetRowId() == row_t(1000 + b));
				}
			}
			// Small nodes retain an entry for an empty child and must report corruption.
			root.ReplaceChild(art, 0, NodePtr());
			byte = 0;
			if (types[t] == NType::NODE_256) {
				REQUIRE_FALSE(ARTOperator::Lookup(art, root, key, 0));
			} else {
				REQUIRE_THROWS_AS(ARTOperator::Lookup(art, root, key, 0), InternalException);
			}
			NodePtr::FreeNode(art, root);
		}
	});
}

TEST_CASE("ART buffer lookup pins survive collisions and unwind before allocator mutation", "[merger][bufferreuse]") {
	DuckDB db(nullptr);
	Connection con(db);
	ConflictQuery(con, "CREATE TABLE buffer_pin_target(k INTEGER)");
	ConflictQuery(con, "CREATE UNIQUE INDEX buffer_pin_idx ON buffer_pin_target(k)");
	con.context->RunFunctionInTransaction([&]() {
		auto &table =
		    Catalog::GetEntry<TableCatalogEntry>(*con.context, INVALID_CATALOG, DEFAULT_SCHEMA, "buffer_pin_target");
		auto index = table.GetStorage().GetDataTableInfo()->GetIndexes().FindEntry("buffer_pin_idx");
		REQUIRE(index);
		auto handle = index->GetWriteHandle<ART>();
		auto &art = *handle.operator->();
		IndexLock lock(art);
		auto &blocks = NodePtr::GetAllocator(art, NType::NODE_256).block_manager;
		// Two segments per buffer force 300 buffers, exceeding the 256-entry cache bound.
		FixedSizeAllocator allocator(blocks.GetBlockSize() / 3, blocks);
		std::vector<IndexPointer> pointers;
		for (idx_t i = 0; i < 600; i++) {
			auto ptr = allocator.New();
			Store<uint64_t>(1000 + i, allocator.Get(ptr, true));
			pointers.push_back(ptr);
		}
		duckdb::unique_ptr<SegmentHandle> retained_handle;
		{
			FixedSizeAllocator::LookupCache cache;
			cache.Bind(allocator);
			auto first_handle = allocator.GetReadHandle(pointers[0]);
			retained_handle = make_uniq<SegmentHandle>(std::move(first_handle));
			for (idx_t pass = 0; pass < 3; pass++) {
				for (idx_t r = 0; r < pointers.size(); r++) {
					auto i = pass % 2 ? pointers.size() - 1 - r : r;
					auto read_handle = allocator.GetReadHandle(pointers[i]);
					REQUIRE(Load<uint64_t>(read_handle.GetPtr()) == 1000 + i);
					REQUIRE(Load<uint64_t>(retained_handle->GetPtr()) == 1000);
				}
			}
			// Preserve a read-to-dirty transition for an already cached buffer.
			Store<uint64_t>(777, allocator.Get(pointers[0], true));
			REQUIRE(Load<uint64_t>(allocator.Get(pointers[0], false)) == 777);
			REQUIRE(Load<uint64_t>(retained_handle->GetPtr()) == 777);
		}
		REQUIRE(Load<uint64_t>(retained_handle->GetPtr()) == 777);
		{
			auto uncached_handle = allocator.GetReadHandle(pointers[1]);
			*retained_handle = std::move(uncached_handle);
			REQUIRE(Load<uint64_t>(retained_handle->GetPtr()) == 1001);
		}
		retained_handle.reset();
		try {
			FixedSizeAllocator::LookupCache cache;
			cache.Bind(allocator);
			auto read_handle = allocator.GetReadHandle(pointers[0]);
			REQUIRE(Load<uint64_t>(read_handle.GetPtr()) == 777);
			throw InvalidInputException("exercise cache cleanup");
		} catch (const InvalidInputException &) {
		}
		for (auto ptr : pointers)
			allocator.Free(ptr);
		allocator.Reset();
		auto ptr = allocator.New();
		Store<uint64_t>(123, allocator.Get(ptr, true));
		REQUIRE(Load<uint64_t>(allocator.Get(ptr, false)) == 123);
		allocator.Free(ptr);
	});
}

TEST_CASE("Large Merger buffer reuse survives cold indexes rollback and checkpoint", "[merger][bufferreuse]") {
	auto path = TestDirectoryPath() + "/merger_buffer_reuse.db";
	DeleteDatabase(path);
	const idx_t count = 8193;
	{
		DuckDB db(path);
		Connection con(db);
		ConflictQuery(con, "CREATE TABLE buffer_merge_target(k VARCHAR PRIMARY KEY, v BIGINT)");
		ConflictQuery(
		    con,
		    "INSERT INTO buffer_merge_target SELECT repeat(md5(i::VARCHAR),4) || i::VARCHAR, -1 FROM range(8193) t(i)");
		ConflictQuery(con, "CHECKPOINT");
	}
	{
		DuckDB db(path);
		Connection con(db);
		auto result = con.Query("SELECT k FROM buffer_merge_target ORDER BY rowid DESC");
		REQUIRE_FALSE(result->HasError());
		DataChunk batch;
		batch.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR, LogicalType::BIGINT}, count);
		batch.SetCardinality(count);
		idx_t row = 0;
		while (auto chunk = result->Fetch()) {
			for (idx_t i = 0; i < chunk->size(); i++) {
				batch.SetValue(0, row, chunk->GetValue(0, i));
				batch.SetValue(1, row, Value::BIGINT(row * 7));
				row++;
			}
		}
		REQUIRE(row == count);
		for (bool rollback : {true, false}) {
			ConflictQuery(con, "BEGIN");
			{
				Merger merger(con, "buffer_merge_target");
				merger.AppendDataChunk(batch);
				merger.Close();
			}
			REQUIRE(ConflictScalar(con, "SELECT count(*) FROM buffer_merge_target WHERE v>=0") == int64_t(count));
			ConflictQuery(con, rollback ? "ROLLBACK" : "COMMIT");
			if (rollback) {
				REQUIRE(ConflictScalar(con, "SELECT count(*) FROM buffer_merge_target WHERE v=-1") == int64_t(count));
			}
			ConflictQuery(con, "CHECKPOINT");
		}
	}
	{
		DuckDB db(path);
		Connection con(db);
		REQUIRE(ConflictScalar(con, "SELECT count(*) FROM buffer_merge_target") == int64_t(count));
		REQUIRE(ConflictScalar(con, "SELECT sum(v) FROM buffer_merge_target") == int64_t(7 * count * (count - 1) / 2));
		ConflictQuery(con, "DROP TABLE buffer_merge_target");
		ConflictQuery(con, "CHECKPOINT");
	}
	DeleteDatabase(path);
}

TEST_CASE("Large Merger conflict verification reports the first input error after nulls",
          "[merger][bufferreuse][interleave]") {
	DuckDB db(nullptr);
	Connection con(db);
	ConflictQuery(con, "CREATE TABLE first_error_target(id BIGINT PRIMARY KEY, u BIGINT UNIQUE)");
	ConflictQuery(con, "INSERT INTO first_error_target SELECT i, i FROM range(8193) t(i)");
	DataChunk batch;
	batch.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT, LogicalType::BIGINT}, 8193);
	batch.SetCardinality(8193);
	for (idx_t i = 0; i < batch.size(); i++) {
		batch.SetValue(0, i, Value::BIGINT(8193 + i));
		batch.SetValue(1, i, i == 0 ? Value(LogicalType::BIGINT) : Value::BIGINT(i == 2 ? 0 : i == 3 ? 1 : 8193 + i));
	}
	ConflictQuery(con, "BEGIN");
	string error;
	{
		Merger merger(con, "first_error_target");
		try {
			merger.AppendDataChunk(batch);
			merger.Close();
		} catch (const std::exception &ex) {
			error = ex.what();
		}
		merger.Clear();
	}
	REQUIRE(error.find("u: 0") != string::npos);
	ConflictQuery(con, "ROLLBACK");
	REQUIRE(ConflictScalar(con, "SELECT count(*) FROM first_error_target") == 8193);
	ConflictQuery(con, "CHECKPOINT");
}

TEST_CASE("Merger reuses update state across global and shuffled local targets", "[merger][updatereuse]") {
	DuckDB db(nullptr);
	Connection con(db);
	const idx_t committed = STANDARD_VECTOR_SIZE * 3 + 31;
	const idx_t local = STANDARD_VECTOR_SIZE * 2 + 19;
	const idx_t total = committed + local;
	GroupingQuery(con, "CREATE TABLE reuse_mixed(id BIGINT PRIMARY KEY, n BIGINT CHECK(n >= 0), s VARCHAR)");
	GroupingQuery(con,
	              "INSERT INTO reuse_mixed SELECT i, 0, 'initial' FROM range(" + std::to_string(committed) + ") t(i)");
	GroupingQuery(con, "BEGIN");
	GroupingQuery(con, "INSERT INTO reuse_mixed SELECT i, 0, 'initial' FROM range(" + std::to_string(committed) + ", " +
	                       std::to_string(total) + ") t(i)");
	std::vector<idx_t> order(total);
	std::iota(order.begin(), order.end(), 0);
	std::mt19937 rng(20261021);
	std::shuffle(order.begin(), order.end(), rng);
	DataChunk batch;
	batch.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::VARCHAR},
	                 total);
	batch.SetCardinality(total);
	for (idx_t r = 0; r < total; r++) {
		auto id = order[r];
		batch.SetValue(0, r, Value::BIGINT(id));
		batch.SetValue(1, r, id % 7 == 0 ? Value(LogicalType::BIGINT) : Value::BIGINT(id * 3));
		batch.SetValue(2, r, Value("long updated payload for target " + std::to_string(id)));
	}
	{
		Merger merger(con, "reuse_mixed");
		merger.AppendDataChunk(batch);
		merger.Close();
	}
	REQUIRE(ConflictScalar(con, "SELECT count(*) FROM reuse_mixed") == int64_t(total));
	REQUIRE(ConflictScalar(con, "SELECT count(*) FROM reuse_mixed WHERE n IS DISTINCT FROM CASE WHEN id % 7 = 0 THEN "
	                            "NULL ELSE id * 3 END OR s <> 'long updated payload for target ' || id::VARCHAR") == 0);
	GroupingQuery(con, "ROLLBACK");
	REQUIRE(ConflictScalar(con, "SELECT count(*) FROM reuse_mixed") == int64_t(committed));
	REQUIRE(ConflictScalar(con, "SELECT count(*) FROM reuse_mixed WHERE n <> 0 OR s <> 'initial'") == 0);
	// A failing flush must release all reusable state before a later successful merge.
	batch.SetValue(1, total - 1, Value::BIGINT(-1));
	GroupingQuery(con, "BEGIN");
	{
		Merger merger(con, "reuse_mixed");
		merger.AppendDataChunk(batch);
		REQUIRE_THROWS(merger.Close());
		merger.Clear();
	}
	GroupingQuery(con, "ROLLBACK");
	{
		Merger merger(con, "reuse_mixed");
		merger.AppendRow(int64_t(0), int64_t(17), "valid after failure");
		merger.Close();
	}
	REQUIRE(ConflictScalar(con, "SELECT n FROM reuse_mixed WHERE id=0") == 17);
}

TEST_CASE("Merger fetch reuse preserves compressed nullable columns and skipped vectors", "[merger][updatereuse]") {
	string compression;
	SECTION("Uncompressed") {
		compression = "uncompressed";
	}
	SECTION("Run length encoding") {
		compression = "rle";
	}
	SECTION("Bit packing") {
		compression = "bitpacking";
	}
	auto path = TestCreatePath("merger_fetch_reuse_" + compression + ".db");
	DeleteDatabase(path);
	const idx_t rows = DEFAULT_ROW_GROUP_SIZE + 37;
	{
		DuckDB db(path);
		Connection con(db);
		GroupingQuery(con, "SET force_compression='" + compression + "'");
		GroupingQuery(con, "CREATE TABLE reuse_disk(id BIGINT PRIMARY KEY, n BIGINT, v INTEGER, s VARCHAR)");
		GroupingQuery(con, "INSERT INTO reuse_disk SELECT i, CASE WHEN i % 5 = 0 THEN NULL ELSE i % 100 END, CASE WHEN "
		                   "i % 3 = 0 THEN NULL ELSE 7 END, 'initial long payload' FROM range(" +
		                       std::to_string(rows) + ") t(i)");
		GroupingQuery(con, "CHECKPOINT");
	}
	{
		DuckDB db(path);
		Connection con(db);
		std::vector<idx_t> ids;
		for (idx_t i = 0; i < rows; i++) {
			if ((i / STANDARD_VECTOR_SIZE) % 3 != 1)
				ids.push_back(i);
		}
		std::reverse(ids.begin(), ids.end());
		DataChunk batch;
		batch.Initialize(Allocator::DefaultAllocator(),
		                 {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::INTEGER, LogicalType::VARCHAR},
		                 ids.size());
		batch.SetCardinality(ids.size());
		for (idx_t r = 0; r < ids.size(); r++) {
			auto id = ids[r];
			batch.SetValue(0, r, Value::BIGINT(id));
			batch.SetValue(1, r, id % 7 == 0 ? Value(LogicalType::BIGINT) : Value::BIGINT(id * 11));
			batch.SetValue(2, r, id % 11 == 0 ? Value(LogicalType::INTEGER) : Value::INTEGER(99));
			batch.SetValue(3, r, Value("updated long payload for " + std::to_string(id)));
		}
		auto merge = [&]() {
			Merger merger(con, "reuse_disk");
			merger.AppendDataChunk(batch);
			merger.Close();
		};
		GroupingQuery(con, "BEGIN");
		merge();
		GroupingQuery(con, "ROLLBACK");
		REQUIRE(
		    ConflictScalar(
		        con,
		        "SELECT count(*) FROM reuse_disk WHERE n IS DISTINCT FROM CASE WHEN id % 5 = 0 THEN NULL ELSE id % 100 "
		        "END OR v IS DISTINCT FROM CASE WHEN id % 3 = 0 THEN NULL ELSE 7 END OR s <> 'initial long payload'") ==
		    0);
		merge();
		GroupingQuery(con, "CHECKPOINT");
	}
	{
		DuckDB db(path);
		Connection con(db);
		REQUIRE(ConflictScalar(con, "SELECT count(*) FROM reuse_disk") == int64_t(rows));
		REQUIRE(
		    ConflictScalar(
		        con, "SELECT count(*) FROM reuse_disk WHERE n IS DISTINCT FROM CASE WHEN (id // " +
		                 std::to_string(STANDARD_VECTOR_SIZE) +
		                 ") % 3 = 1 THEN CASE WHEN id % 5 = 0 THEN NULL ELSE id % 100 END ELSE CASE WHEN id % 7 = 0 "
		                 "THEN NULL ELSE id * 11 END END OR v IS DISTINCT FROM CASE WHEN (id // " +
		                 std::to_string(STANDARD_VECTOR_SIZE) +
		                 ") % 3 = 1 THEN CASE WHEN id % 3 = 0 THEN NULL ELSE 7 END ELSE CASE WHEN id % 11 = 0 THEN "
		                 "NULL ELSE 99 END END OR s <> CASE WHEN (id // " +
		                 std::to_string(STANDARD_VECTOR_SIZE) +
		                 ") % 3 = 1 THEN 'initial long payload' ELSE 'updated long payload for ' || id::VARCHAR END") ==
		    0);
	}
	DeleteDatabase(path);
}

TEST_CASE("Merger validity no-op guard preserves overlays snapshots and rollback", "[merger][validityreuse]") {
	bool ordered = false;
	SECTION("Shuffled numeric gather") {
	}
	SECTION("Ordered numeric range views") {
		ordered = true;
	}
	auto path = TestCreatePath("merger_validity_noop.db");
	DeleteDatabase(path);
	const idx_t rows = STANDARD_VECTOR_SIZE * 2 + 13;
	{
		DuckDB db(path);
		Connection con(db), reader(db);
		GroupingQuery(con, "CREATE TABLE validity_noop(id BIGINT PRIMARY KEY, n BIGINT)");
		GroupingQuery(con, "INSERT INTO validity_noop SELECT i, i FROM range(" + std::to_string(rows) + ") t(i)");
		GroupingQuery(con, "CHECKPOINT");
		auto merge = [&](int64_t generation, bool nulls) {
			DataChunk batch;
			batch.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT, LogicalType::BIGINT}, rows);
			batch.SetCardinality(rows);
			for (idx_t i = 0; i < rows; i++) {
				auto id = ordered ? i : rows - 1 - i;
				batch.SetValue(0, i, Value::BIGINT(id));
				batch.SetValue(1, i,
				               nulls && id % 3 == 0 ? Value(LogicalType::BIGINT) : Value::BIGINT(generation + id));
			}
			Merger merger(con, "validity_noop");
			merger.AppendDataChunk(batch);
			merger.Close();
		};
		merge(1000, false);
		GroupingQuery(reader, "BEGIN");
		REQUIRE(ConflictScalar(reader, "SELECT n FROM validity_noop WHERE id=0") == 1000);
		GroupingQuery(con, "BEGIN");
		merge(2000, true);
		merge(3000, false); // Original storage is all valid, but the overlay must still be updated.
		REQUIRE(ConflictScalar(con, "SELECT count(*) FROM validity_noop WHERE n IS DISTINCT FROM id+3000") == 0);
		REQUIRE(ConflictScalar(reader, "SELECT n FROM validity_noop WHERE id=0") == 1000);
		GroupingQuery(con, "ROLLBACK");
		REQUIRE(ConflictScalar(con, "SELECT count(*) FROM validity_noop WHERE n IS DISTINCT FROM id+1000") == 0);
		GroupingQuery(reader, "ROLLBACK");

		GroupingQuery(reader, "BEGIN");
		REQUIRE(ConflictScalar(reader, "SELECT n FROM validity_noop WHERE id=0") == 1000);
		GroupingQuery(con, "BEGIN");
		merge(2000, true);
		REQUIRE(reader.Query("UPDATE validity_noop SET n=NULL WHERE id=0")->HasError());
		GroupingQuery(reader, "ROLLBACK");
		GroupingQuery(con, "COMMIT");
		REQUIRE(ConflictScalar(con, "SELECT count(*) FROM validity_noop WHERE n IS DISTINCT FROM CASE WHEN id%3=0 THEN "
		                            "NULL ELSE id+2000 END") == 0);
		merge(4000, false);
		GroupingQuery(con, "CHECKPOINT");
		merge(5000, false); // Re-enter the no-overlay path after checkpointing.
		GroupingQuery(con, "CHECKPOINT");
	}
	{
		DuckDB db(path);
		Connection con(db);
		REQUIRE(ConflictScalar(con, "SELECT count(*) FROM validity_noop WHERE n IS DISTINCT FROM id+5000") == 0);
	}
	DeleteDatabase(path);
}

TEST_CASE("Merger numeric gather refreshes validity and checks constraints", "[merger][payloadreuse]") {
	DuckDB db(nullptr);
	Connection con(db);
	bool ordered = false;
	SECTION("Shuffled numeric gather") {
	}
	SECTION("Ordered numeric range views") {
		ordered = true;
	}
	const idx_t rows = STANDARD_VECTOR_SIZE * 3 + 17;
	GroupingQuery(con,
	              "CREATE TABLE gather_numeric(id BIGINT PRIMARY KEY, n BIGINT CHECK(n>=0), d DOUBLE, u USMALLINT)");
	GroupingQuery(con, "INSERT INTO gather_numeric SELECT i, i, i::DOUBLE, (i%65535)::USMALLINT FROM range(" +
	                       std::to_string(rows) + ") t(i)");
	auto merge = [&](bool invalid) {
		DataChunk batch;
		batch.Initialize(Allocator::DefaultAllocator(),
		                 {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::DOUBLE, LogicalType::USMALLINT}, rows);
		batch.SetCardinality(rows);
		for (idx_t i = 0; i < rows; i++) {
			auto id = ordered ? i : rows - 1 - i;
			batch.SetValue(0, i, Value::BIGINT(id));
			batch.SetValue(1, i,
			               invalid && id == rows - 1              ? Value::BIGINT(-1)
			               : (id / STANDARD_VECTOR_SIZE) % 2 == 0 ? Value(LogicalType::BIGINT)
			                                                      : Value::BIGINT(id + 1000000));
			batch.SetValue(2, i, Value::DOUBLE(double(id) + 0.5));
			batch.SetValue(3, i, Value::USMALLINT((id + 3) % 65535));
		}
		Merger merger(con, "gather_numeric");
		merger.AppendDataChunk(batch);
		merger.Close();
	};
	GroupingQuery(con, "BEGIN");
	REQUIRE_THROWS(merge(true));
	GroupingQuery(con, "ROLLBACK");
	REQUIRE(ConflictScalar(
	            con, "SELECT count(*) FROM gather_numeric WHERE n IS DISTINCT FROM id OR d<>id OR u<>id%65535") == 0);
	merge(false);
	REQUIRE(ConflictScalar(con, "SELECT count(*) FROM gather_numeric WHERE n IS DISTINCT FROM CASE WHEN (id // " +
	                                std::to_string(STANDARD_VECTOR_SIZE) +
	                                ")%2=0 THEN NULL ELSE id+1000000 END OR d<>id+0.5 OR u<>(id+3)%65535") == 0);
	// Updated values lie outside the old range: statistics must not prune matching rows.
	REQUIRE(ConflictScalar(con, "SELECT count(*) FROM gather_numeric WHERE n>=1000000") ==
	        int64_t(STANDARD_VECTOR_SIZE + 17));
	REQUIRE(ConflictScalar(con, "SELECT count(*) FROM gather_numeric WHERE d>=" + std::to_string(rows - 1) + ".5") ==
	        1);
}

static void AddReferenceNumericStatistics(BaseStatistics &stats, const Value &value) {
	if (value.IsNull()) {
		stats.SetHasNullFast();
		return;
	}
	stats.SetHasNoNullFast();
	switch (value.type().InternalType()) {
	case PhysicalType::BOOL:
		stats.UpdateNumericStats<bool>(value.GetValueUnsafe<bool>());
		break;
	case PhysicalType::INT8:
		stats.UpdateNumericStats<int8_t>(value.GetValueUnsafe<int8_t>());
		break;
	case PhysicalType::INT16:
		stats.UpdateNumericStats<int16_t>(value.GetValueUnsafe<int16_t>());
		break;
	case PhysicalType::INT32:
		stats.UpdateNumericStats<int32_t>(value.GetValueUnsafe<int32_t>());
		break;
	case PhysicalType::INT64:
		stats.UpdateNumericStats<int64_t>(value.GetValueUnsafe<int64_t>());
		break;
	case PhysicalType::INT128:
		stats.UpdateNumericStats<hugeint_t>(value.GetValueUnsafe<hugeint_t>());
		break;
	case PhysicalType::UINT8:
		stats.UpdateNumericStats<uint8_t>(value.GetValueUnsafe<uint8_t>());
		break;
	case PhysicalType::UINT16:
		stats.UpdateNumericStats<uint16_t>(value.GetValueUnsafe<uint16_t>());
		break;
	case PhysicalType::UINT32:
		stats.UpdateNumericStats<uint32_t>(value.GetValueUnsafe<uint32_t>());
		break;
	case PhysicalType::UINT64:
		stats.UpdateNumericStats<uint64_t>(value.GetValueUnsafe<uint64_t>());
		break;
	case PhysicalType::UINT128:
		stats.UpdateNumericStats<uhugeint_t>(value.GetValueUnsafe<uhugeint_t>());
		break;
	case PhysicalType::FLOAT:
		stats.UpdateNumericStats<float>(value.GetValueUnsafe<float>());
		break;
	case PhysicalType::DOUBLE:
		stats.UpdateNumericStats<double>(value.GetValueUnsafe<double>());
		break;
	case PhysicalType::INTERVAL:
		stats.UpdateNumericStats<interval_t>(value.GetValueUnsafe<interval_t>());
		break;
	default:
		throw InternalException("Unexpected statistics test type");
	}
}

TEST_CASE("Merger numeric statistics match generic merging across NULLs and boundaries", "[merger][statistics]") {
	DuckDB db(nullptr);
	Connection con(db);
	struct StatsCase {
		string type;
		string low;
		string high;
	};
	const StatsCase cases[] = {
	    {"BOOLEAN", "false", "true"},
	    {"TINYINT", "-128", "127"},
	    {"SMALLINT", "-32768", "32767"},
	    {"INTEGER", "-2147483648", "2147483647"},
	    {"BIGINT", "-9223372036854775808", "9223372036854775807"},
	    {"HUGEINT", "'-170141183460469231731687303715884105728'", "'170141183460469231731687303715884105727'"},
	    {"UTINYINT", "0", "255"},
	    {"USMALLINT", "0", "65535"},
	    {"UINTEGER", "0", "4294967295"},
	    {"UBIGINT", "0", "18446744073709551615"},
	    {"UHUGEINT", "0", "'340282366920938463463374607431768211455'"},
	    {"FLOAT", "'-Infinity'", "'Infinity'"},
	    {"DOUBLE", "'-Infinity'", "'Infinity'"},
	    {"FLOAT", "'-0.0'", "'0.0'"},
	    {"DOUBLE", "'-0.0'", "'0.0'"},
	    {"DECIMAL(4,2)", "-99.99", "99.99"},
	    {"DECIMAL(9,2)", "-9999999.99", "9999999.99"},
	    {"DECIMAL(18,2)", "-9999999999999999.99", "9999999999999999.99"},
	    {"DECIMAL(38,2)", "'-999999999999999999999999999999999999.99'", "'999999999999999999999999999999999999.99'"},
	    {"INTERVAL", "'-2 months'", "'90 days'"},
	    {"UUID", "'00000000-0000-0000-0000-000000000000'", "'ffffffff-ffff-ffff-ffff-ffffffffffff'"},
	};
	for (idx_t case_idx = 0; case_idx < sizeof(cases) / sizeof(cases[0]); case_idx++) {
		auto &test = cases[case_idx];
		INFO(test.type);
		auto name = "stats_case_" + std::to_string(case_idx);
		ConflictQuery(con, "CREATE TABLE " + name + "(id INTEGER PRIMARY KEY, v " + test.type + ")");
		ConflictQuery(con, "INSERT INTO " + name + " VALUES (0,NULL),(1,NULL)");
		ConflictQuery(con, "CHECKPOINT");
		std::vector<std::pair<string, string>> rounds = {
		    {"NULL", "NULL"}, {test.low, test.high}, {test.high, test.low}, {"NULL", test.low}};
		if (test.type == "FLOAT" || test.type == "DOUBLE") {
			rounds.emplace_back("'NaN'", "'Infinity'");
			rounds.emplace_back("'-Infinity'", "'-0.0'");
			rounds.emplace_back("'0.0'", "'NaN'");
			rounds.emplace_back("'NaN'", "'NaN'");
		}
		duckdb::unique_ptr<BaseStatistics> expected;
		for (auto &round : rounds) {
			auto input =
			    con.Query("SELECT 0::INTEGER AS id, CAST(" + round.first + " AS " + test.type +
			              ") AS v UNION ALL SELECT 1::INTEGER, CAST(" + round.second + " AS " + test.type + ")");
			REQUIRE(!input->HasError());
			DataChunk batch;
			batch.Initialize(Allocator::DefaultAllocator(), input->GetTypes());
			while (auto part = input->Fetch()) {
				batch.Append(*part);
			}
			auto &type = batch.data[1].GetType();
			if (!expected) {
				expected = BaseStatistics::CreateEmpty(type).ToUnique();
			}
			auto update_stats = BaseStatistics::CreateEmpty(type);
			for (idx_t r = 0; r < batch.size(); r++) {
				AddReferenceNumericStatistics(update_stats, batch.GetValue(1, r));
			}
			expected->Merge(update_stats);
			Merger merger(con, name);
			merger.AppendDataChunk(batch);
			merger.Close();
			con.context->RunFunctionInTransaction([&]() {
				auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, INVALID_CATALOG, DEFAULT_SCHEMA,
				                                                   Identifier(name));
				auto group = table.GetStorage().GetRowGroupCollection()->GetRowGroupByRowNumber(0);
				auto actual = group->GetNode().GetStatistics(1);
				REQUIRE(actual);
				REQUIRE(actual->ToString() == expected->ToString());
				REQUIRE(NumericStats::IsConstant(*actual) == NumericStats::IsConstant(*expected));
			});
		}
	}
}
TEST_CASE("Merger identity schema and reordered defaults preserve values", "[merger][schema]") {
	DuckDB db(nullptr);
	Connection con(db);
	GroupingQuery(con, "CREATE TABLE schema_merge(id BIGINT PRIMARY KEY, n BIGINT DEFAULT 42 CHECK(n>=0), "
	                   "s VARCHAR DEFAULT 'default payload longer than inline storage')");
	{
		Merger merger(con, "schema_merge");
		merger.AppendRow(int64_t(1), int64_t(10), "first payload longer than inline storage");
		merger.Close();
	}
	GroupingQuery(con, "CHECKPOINT");
	GroupingQuery(con, "BEGIN");
	{
		Merger merger(con, "schema_merge");
		merger.AddColumn(Identifier("id"));
		merger.AddColumn(Identifier("n"));
		merger.AddColumn(Identifier("s"));
		merger.AppendRow(int64_t(1), int64_t(20), "replacement payload longer than inline storage");
		merger.AppendRow(int64_t(2), Value(LogicalType::BIGINT), Value(LogicalType::VARCHAR));
		merger.Close();
	}
	REQUIRE(ConflictScalar(con, "SELECT count(*) FROM schema_merge WHERE (id=1 AND n=20 AND "
	                            "s='replacement payload longer than inline storage') OR "
	                            "(id=2 AND n IS NULL AND s IS NULL)") == 2);
	GroupingQuery(con, "ROLLBACK");
	REQUIRE(ConflictScalar(con, "SELECT count(*) FROM schema_merge WHERE id=1 AND n=10 AND "
	                            "s='first payload longer than inline storage'") == 1);
	{
		Merger merger(con, "schema_merge");
		merger.AddColumn(Identifier("s"));
		merger.AddColumn(Identifier("n"));
		merger.AddColumn(Identifier("id"));
		merger.AppendRow("reordered payload longer than inline storage", int64_t(30), int64_t(1));
		merger.Close();
	}
	{
		Merger merger(con, "schema_merge");
		merger.AddColumn(Identifier("id"));
		merger.AppendRow(int64_t(3));
		merger.Close();
	}
	REQUIRE(ConflictScalar(con, "SELECT count(*) FROM schema_merge WHERE (id=1 AND n=30 AND "
	                            "s='reordered payload longer than inline storage') OR "
	                            "(id=3 AND n=42 AND s='default payload longer than inline storage')") == 2);
}
//end Anybase changes
