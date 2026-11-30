// Repeated primary-key Merger updates on the nine-column MRID workload.
#include "duckdb.hpp"
#include "duckdb/main/appender.hpp"
#include "duckdb/common/types/uuid.hpp"
#include <algorithm>
#include <array>
#include <chrono>
#include <iomanip>
#include <iostream>
#include <numeric>
#include <random>
#include <stdexcept>
#include <vector>

using namespace duckdb;
using Clock = std::chrono::steady_clock;
static uint64_t Mix(uint64_t x) {
	x = (x ^ (x >> 30)) * UINT64_C(0xbf58476d1ce4e5b9);
	x = (x ^ (x >> 27)) * UINT64_C(0x94d049bb133111eb);
	return x ^ (x >> 31);
}
static void Query(Connection &con, const std::string &sql) {
	auto result = con.Query(sql);
	if (result->HasError()) throw std::runtime_error(result->GetError());
}
static double Ms(Clock::time_point a, Clock::time_point b) {
	return std::chrono::duration<double, std::milli>(b - a).count();
}
static const duckdb::vector<LogicalType> TYPES = {
    LogicalType::UUID, LogicalType::INTEGER, LogicalType::UINTEGER, LogicalType::TIMESTAMP,
    LogicalType::USMALLINT, LogicalType::USMALLINT, LogicalType::DOUBLE, LogicalType::USMALLINT, LogicalType::DOUBLE};
// Independently regenerate every payload cell from its row and last update generation.
static void Fill(DataChunk &chunk, idx_t r, idx_t id, uint64_t generation, uint64_t seed, hugeint_t key) {
	auto state = Mix(seed ^ Mix(id) ^ Mix(generation + 1));
	auto next = [&]() { state += UINT64_C(0x9e3779b97f4a7c15); return Mix(state); };
	FlatVector::GetData<hugeint_t>(chunk.data[0])[r] = key;
	FlatVector::GetData<int32_t>(chunk.data[1])[r] = int32_t(int64_t(next() % UINT64_C(4294967296)) - INT64_C(2147483648));
	FlatVector::GetData<uint32_t>(chunk.data[2])[r] = uint32_t(next());
	FlatVector::GetData<timestamp_t>(chunk.data[3])[r] = timestamp_t(INT64_C(1577836800000000) + int64_t(next() % UINT64_C(315576000000000)));
	FlatVector::GetData<uint16_t>(chunk.data[4])[r] = uint16_t(next());
	FlatVector::GetData<uint16_t>(chunk.data[5])[r] = uint16_t(next());
	FlatVector::GetData<double>(chunk.data[6])[r] = double(next() >> 11) * (2000000.0 / 9007199254740992.0) - 1000000.0;
	FlatVector::GetData<uint16_t>(chunk.data[7])[r] = uint16_t(next());
	FlatVector::GetData<double>(chunk.data[8])[r] = double(next() >> 11) * (2000000.0 / 9007199254740992.0) - 1000000.0;
}
int main(int argc, char **argv) {
	try {
		// start Anybase changes
		if (argc < 5 || argc > 8) throw std::runtime_error("Usage: uuid_benchmark DATABASE ROWS ITERATIONS SEED [UPDATES [ORDER [LAYOUT]]]");
		// end Anybase changes
		const idx_t rows = std::stoull(argv[2]), iterations = std::stoull(argv[3]);
		const uint64_t seed = std::stoull(argv[4]);
		if (rows < 4 || rows % 4 || !iterations) throw std::runtime_error("Rows must be positive and divisible by four; iterations must be positive");
		// start Anybase changes
		const idx_t updates = argc >= 6 ? std::stoull(argv[5]) : rows / 4;
		if (!updates || updates > rows) throw std::runtime_error("Updates must be between 1 and rows");
		const std::string input_order = argc >= 7 ? argv[6] : "random";
		const std::string layout = argc >= 8 ? argv[7] : "insertion";
		if (input_order != "random" && input_order != "primary-key" && input_order != "row-id" &&
		    input_order != "prefix-8" && input_order != "prefix-gather")
			throw std::runtime_error("Unknown input order");
		if (layout != "insertion" && layout != "primary-key") throw std::runtime_error("Unknown storage layout");
		// end Anybase changes
		DuckDB db(argv[1]);
		Connection con(db);
		Query(con, "SET threads=1");
		Query(con, "SET checkpoint_threshold='1TB'");
		Query(con, "CREATE TABLE target(MRID UUID PRIMARY KEY, RDFLAGS INTEGER, DFLAGS UINTEGER, SCTIME TIMESTAMP, LFLAGS USMALLINT, ESFLAGS USMALLINT, PREP DOUBLE, EFLAGS USMALLINT, DIS DOUBLE)");
		std::vector<hugeint_t> keys(rows);
		std::vector<idx_t> order(rows), last_generation(rows, 0);
		std::iota(order.begin(), order.end(), 0);
		// Two independent pseudorandom words, with UUID version/variant bits.
		// Keys are retained for sampling; the PRIMARY KEY validates uniqueness.
		for (idx_t id = 0; id < rows; ++id) {
			uint64_t high = (Mix(seed + id) & UINT64_C(0xffffffffffff0fff)) | UINT64_C(0x4000);
			uint64_t low = (Mix(seed ^ Mix(id)) & UINT64_C(0x3fffffffffffffff)) | UINT64_C(0x8000000000000000);
			keys[id] = UUID::FromUHugeint(uhugeint_t(high, low));
		}
		// start Anybase changes
		std::vector<idx_t> load_order = order, physical_position(rows), selected(updates);
		if (layout == "primary-key") {
			std::sort(load_order.begin(), load_order.end(), [&](idx_t a, idx_t b) { return keys[a] < keys[b]; });
		}
		for (idx_t i = 0; i < rows; ++i) physical_position[load_order[i]] = i;
		uint64_t workload_fingerprint = 0;
		std::vector<idx_t> partitioned(input_order == "prefix-8" || input_order == "prefix-gather" ? updates : 0);
		// end Anybase changes
		DataChunk chunk;
		chunk.Initialize(Allocator::DefaultAllocator(), TYPES);
		const auto setup_start = Clock::now();
		Query(con, "BEGIN");
		{
			Appender initial(con, "target");
			for (idx_t offset = 0; offset < rows; offset += STANDARD_VECTOR_SIZE) {
				chunk.Reset();
				chunk.SetCardinality(std::min<idx_t>(STANDARD_VECTOR_SIZE, rows - offset));
				// start Anybase changes
				for (idx_t r = 0; r < chunk.size(); ++r) {
					auto id = load_order[offset + r];
					Fill(chunk, r, id, 0, seed, keys[id]);
				}
				// end Anybase changes
				initial.AppendDataChunk(chunk);
			}
			initial.Close();
		}
		Query(con, "COMMIT");
		Query(con, "CHECKPOINT");
		std::cerr << "Loaded " << rows << " rows in " << Ms(setup_start, Clock::now()) << " ms\n";
		// One application-sized columnar batch, without STANDARD_VECTOR_SIZE padding/slicing.
		DataChunk batch;
		batch.Initialize(Allocator::DefaultAllocator(), TYPES, updates);
		batch.SetCardinality(updates);
		// start Anybase changes
		DataChunk reordered;
		SelectionVector prefix_selection;
		if (input_order == "prefix-gather") {
			reordered.Initialize(Allocator::DefaultAllocator(), TYPES, updates);
			prefix_selection.Initialize(updates);
		}
		// end Anybase changes
		std::mt19937_64 rng(seed);
		std::cout << "iteration,rows,update_rows,prepare_ms,reorder_ms,append_ms,final_flush_ms,commit_ms,total_ms\n" << std::setprecision(12);
		for (idx_t iteration = 1; iteration <= iterations; ++iteration) {
			const auto prepare = Clock::now();
			// Partial Fisher-Yates: uniform sampling without replacement, independently each iteration.
			for (idx_t i = 0; i < updates; ++i) {
				std::uniform_int_distribution<idx_t> pick(i, rows - 1);
				std::swap(order[i], order[pick(rng)]);
			}
			// start Anybase changes
			// Never reorder the sampling state: every mode must select identical keys each iteration.
			std::copy(order.begin(), order.begin() + updates, selected.begin());
			for (auto id : selected) workload_fingerprint += Mix(id ^ Mix(iteration));
			const auto order_start = Clock::now();
			if (input_order == "primary-key") {
				std::sort(selected.begin(), selected.end(), [&](idx_t a, idx_t b) { return keys[a] < keys[b]; });
			} else if (input_order == "row-id") {
				std::sort(selected.begin(), selected.end(), [&](idx_t a, idx_t b) { return physical_position[a] < physical_position[b]; });
			} else if (input_order == "prefix-8") {
				// Stable O(N) partition by the first ART key byte; each bucket remains unordered.
				auto prefix = [&](idx_t id) { return (uint64_t(keys[id].upper) ^ (UINT64_C(1) << 63)) >> 56; };
				std::array<idx_t, 256> offsets = {};
				for (auto id : selected) offsets[prefix(id)]++;
				idx_t position = 0;
				for (auto &offset : offsets) { auto count = offset; offset = position; position += count; }
				for (auto id : selected) partitioned[offsets[prefix(id)]++] = id;
				selected.swap(partitioned);
			}
			double reorder_ms = Ms(order_start, Clock::now());
			// end Anybase changes
			for (idx_t r = 0; r < updates; ++r) {
				// start Anybase changes
				auto id = selected[r];
				// end Anybase changes
				Fill(batch, r, id, iteration, seed, keys[id]);
				last_generation[id] = iteration;
			}
			// start Anybase changes
			if (input_order == "prefix-gather") {
				const auto gather_start = Clock::now();
				auto prefix = [&](idx_t id) { return (uint64_t(keys[id].upper) ^ (UINT64_C(1) << 63)) >> 56; };
				std::array<idx_t, 256> offsets = {};
				for (auto id : selected) offsets[prefix(id)]++;
				idx_t position = 0;
				for (auto &offset : offsets) { auto count = offset; offset = position; position += count; }
				for (idx_t i = 0; i < updates; i++) prefix_selection.set_index(offsets[prefix(selected[i])]++, i);
				reordered.Reset();
				batch.Copy(reordered, prefix_selection, updates, 0);
				reorder_ms += Ms(gather_start, Clock::now());
			}
			auto &input_batch = input_order == "prefix-gather" ? reordered : batch;
			// end Anybase changes
			const auto prepared = Clock::now();
			const auto start = Clock::now();
			Query(con, "BEGIN");
			Merger merger(con, "target");
			const auto append_start = Clock::now();
			merger.AppendDataChunk(input_batch); // One API call for the entire update RecordBatch.
			const auto appended = Clock::now();
			merger.Close(); // Append auto-flushes the entire oversized batch; Close handles any remainder.
			const auto flushed = Clock::now();
			Query(con, "COMMIT");
			const auto committed = Clock::now();
			std::cout << iteration << ',' << rows << ',' << updates << ',' << Ms(prepare, prepared) << ',' << reorder_ms << ','
			          << Ms(append_start, appended) << ',' << Ms(appended, flushed) << ',' << Ms(flushed, committed)
			          << ',' << Ms(start, committed) << std::endl;
		}
		// Full final-state check also covers untouched rows and detects inserted/lost keys.
		std::sort(order.begin(), order.end(), [&](idx_t a, idx_t b) { return keys[a] < keys[b]; });
		auto actual = con.SendQuery("SELECT * FROM target ORDER BY MRID");
		if (actual->HasError()) throw std::runtime_error(actual->GetError());
		idx_t verified = 0;
		while (auto part = actual->Fetch()) {
			for (idx_t r = 0; r < part->size(); ++r) {
				if (verified >= rows) throw std::runtime_error("Extra rows after merge");
				auto id = order[verified++];
				Fill(chunk, 0, id, last_generation[id], seed, keys[id]);
				for (idx_t c = 0; c < TYPES.size(); ++c) {
					if (part->GetValue(c, r).IsNull() || part->GetValue(c, r) != chunk.GetValue(c, 0))
						throw std::runtime_error("Verification failed: row " + std::to_string(id) + " column " + std::to_string(c));
				}
			}
		}
		if (verified != rows) throw std::runtime_error("Missing rows after merge");
		std::cerr << "Verified all " << verified * TYPES.size() << " cells after " << iterations << " iterations\n";
		// start Anybase changes
		std::cerr << "Workload fingerprint " << workload_fingerprint << " order=" << input_order << " layout=" << layout << "\n";
		// end Anybase changes
	} catch (const std::exception &ex) {
		std::cerr << ex.what() << '\n';
		return 1;
	}
}
