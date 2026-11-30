// Standalone benchmark for the custom Merger API (not SQL MERGE INTO).
#include "duckdb.hpp"
#include "duckdb/main/appender.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <numeric>
#include <stdexcept>
#include <thread>
#include <vector>
#include <sys/resource.h>
#ifdef __APPLE__
#include <mach/mach.h>
#else
#include <unistd.h>
#endif

using namespace duckdb;
using Clock = std::chrono::steady_clock;

static uint64_t Mix(uint64_t x) {
	x = (x ^ (x >> 30)) * UINT64_C(0xbf58476d1ce4e5b9);
	x = (x ^ (x >> 27)) * UINT64_C(0x94d049bb133111eb);
	return x ^ (x >> 31);
}

static int64_t Payload(idx_t id, idx_t column, uint64_t seed) {
	return int64_t(Mix(seed ^ (id * UINT64_C(0x9e3779b97f4a7c15)) ^ column) % 1000000000) + 1;
}

static uint64_t ResidentBytes() {
#ifdef __APPLE__
	mach_task_basic_info_data_t info;
	mach_msg_type_number_t count = MACH_TASK_BASIC_INFO_COUNT;
	if (task_info(mach_task_self(), MACH_TASK_BASIC_INFO, reinterpret_cast<task_info_t>(&info), &count) != KERN_SUCCESS) {
		throw std::runtime_error("task_info failed");
	}
	return info.resident_size;
#else
	std::ifstream statm("/proc/self/statm");
	uint64_t virtual_pages, resident_pages;
	if (!(statm >> virtual_pages >> resident_pages)) {
		throw std::runtime_error("Cannot read /proc/self/statm");
	}
	return resident_pages * uint64_t(sysconf(_SC_PAGESIZE));
#endif
}

static uint64_t LifetimePeakBytes() {
	rusage usage;
	if (getrusage(RUSAGE_SELF, &usage) != 0) {
		throw std::runtime_error("getrusage failed");
	}
#ifdef __APPLE__
	return usage.ru_maxrss;
#else
	return uint64_t(usage.ru_maxrss) * 1024;
#endif
}

// Sample only the measured merge operation. RSS is a process measurement,
// not live allocation accounting; allocator caching and database pages count.
class MemorySampler {
public:
	MemorySampler() : peak(ResidentBytes()), worker([this]() {
		while (!stop.load()) {
			try {
				Sample();
			} catch (...) {
				failed.store(true);
				return;
			}
			std::this_thread::sleep_for(std::chrono::milliseconds(1));
		}
	}) {
	}
	~MemorySampler() {
		Stop();
	}
	void Sample() {
		auto value = ResidentBytes();
		auto previous = peak.load();
		while (previous < value && !peak.compare_exchange_weak(previous, value)) {
		}
	}
	uint64_t Finish() {
		Sample();
		Stop();
		if (failed.load()) {
			throw std::runtime_error("Memory sampling failed");
		}
		return peak.load();
	}

private:
	void Stop() {
		stop.store(true);
		if (worker.joinable()) {
			worker.join();
		}
	}
	std::atomic<uint64_t> peak;
	std::atomic<bool> stop {false};
	std::atomic<bool> failed {false};
	std::thread worker;
};

static duckdb::unique_ptr<MaterializedQueryResult> Query(Connection &con, const std::string &sql) {
	auto result = con.Query(sql);
	if (result->HasError()) {
		throw std::runtime_error(result->GetError());
	}
	return result;
}

static std::string Quote(const std::string &s) {
	std::string result = "'";
	for (auto c : s) {
		result += c;
		if (c == '\'') {
			result += c;
		}
	}
	return result + "'";
}

static double Milliseconds(Clock::time_point begin, Clock::time_point end) {
	return std::chrono::duration<double, std::milli>(end - begin).count();
}

int main(int argc, char **argv) {
	try {
		if (argc != 6) {
			throw std::runtime_error("Usage: merge_benchmark DATABASE ROWS COLUMNS ROW_GROUP_SIZE SEED");
		}
		const idx_t rows = std::stoull(argv[2]);
		const idx_t columns = std::stoull(argv[3]);
		const idx_t row_group_size = std::stoull(argv[4]);
		const uint64_t seed = std::stoull(argv[5]);
		if (rows < 2 || rows >= BaseAppender::DEFAULT_FLUSH_COUNT || columns < 2 ||
		    !row_group_size || row_group_size % STANDARD_VECTOR_SIZE) {
			throw std::runtime_error("Require 2 <= rows < automatic flush threshold, columns >= 2, and vector-aligned row groups");
		}
		DuckDB db(nullptr);
		Connection con(db);
		Query(con, "SET threads=1");
		Query(con, "ATTACH " + Quote(argv[1]) + " AS bench (ROW_GROUP_SIZE " +
		               std::to_string(row_group_size) + ", STORAGE_VERSION 'v1.2.0')");
		Query(con, "USE bench");
		// Keep checkpoint I/O outside the merge/commit measurement.
		Query(con, "SET checkpoint_threshold='1TB'");
		std::string schema = "CREATE TABLE target(id BIGINT PRIMARY KEY";
		for (idx_t c = 1; c < columns; ++c) {
			schema += ", c" + std::to_string(c) + " BIGINT";
		}
		Query(con, schema + ")");
		duckdb::vector<LogicalType> types(columns, LogicalType::BIGINT);
		DataChunk chunk;
		chunk.Initialize(Allocator::DefaultAllocator(), types);
		{
			Appender initial(con, "target");
			for (idx_t offset = 0; offset < rows; offset += STANDARD_VECTOR_SIZE) {
				const idx_t size = std::min<idx_t>(STANDARD_VECTOR_SIZE, rows - offset);
				chunk.Reset();
				chunk.SetCardinality(size);
				for (idx_t c = 0; c < columns; ++c) {
					auto data = FlatVector::GetData<int64_t>(chunk.data[c]);
					for (idx_t r = 0; r < size; ++r) {
						data[r] = c == 0 ? int64_t(offset + r) : -Payload(offset + r, c, seed);
					}
				}
				initial.AppendDataChunk(chunk);
			}
			initial.Close();
		}
		Query(con, "CHECKPOINT");
		auto layout = Query(con, "SELECT count(DISTINCT row_group_id) FROM pragma_storage_info('target')");
		const auto groups = layout->GetValue(0, 0).GetValue<int64_t>();
		if (groups != int64_t((rows + row_group_size - 1) / row_group_size)) {
			throw std::runtime_error("Unexpected storage row-group layout");
		}

		std::vector<idx_t> order(rows);
		std::iota(order.begin(), order.end(), 0);
		uint64_t random_state = seed;
		for (idx_t i = rows - 1; i > 0; --i) {
			random_state += UINT64_C(0x9e3779b97f4a7c15);
			std::swap(order[i], order[Mix(random_state) % (i + 1)]);
		}
		if (std::is_sorted(order.begin(), order.end())) {
			throw std::runtime_error("Seed produced sorted input; choose a different seed");
		}
		// Prepare all random values outside timing; keep the same input alive
		// through every measured phase and include it in the RSS baseline.
		DataChunk input;
		input.Initialize(Allocator::DefaultAllocator(), types, rows);
		input.SetCardinality(rows);
		for (idx_t c = 0; c < columns; ++c) {
			auto data = FlatVector::GetData<int64_t>(input.data[c]);
			for (idx_t r = 0; r < rows; ++r) {
				const auto id = order[r];
				data[r] = c == 0 ? int64_t(id) : Payload(id, c, seed);
			}
		}
		Query(con, "BEGIN TRANSACTION");
		Merger merger(con, "target");
		MemorySampler sampler;
		const auto rss_before = ResidentBytes();
		const auto start = Clock::now();
		merger.AppendDataChunk(input); // One full RecordBatch; no caller-side chunking.
		const auto buffered = Clock::now();
		const auto rss_buffered = ResidentBytes();
		sampler.Sample();
		const auto flush_start = Clock::now();
		merger.Flush(); // Exactly one flush: all keys conflict with committed rows.
		const auto flushed = Clock::now();
		const auto rss_flushed = ResidentBytes();
		sampler.Sample();
		const auto commit_start = Clock::now();
		Query(con, "COMMIT");
		const auto committed = Clock::now();
		const auto rss_committed = ResidentBytes();
		const auto sampled_peak = sampler.Finish();
		const auto lifetime_peak = LifetimePeakBytes();
		merger.Close();

		// Verify every cell, not just sums: detects row/column misalignment.
		auto actual = Query(con, "SELECT * FROM target ORDER BY id");
		idx_t verified = 0;
		while (auto batch = actual->Fetch()) {
			for (idx_t r = 0; r < batch->size(); ++r, ++verified) {
				for (idx_t c = 0; c < columns; ++c) {
					const int64_t expected = c == 0 ? int64_t(verified) : Payload(verified, c, seed);
					auto value = batch->GetValue(c, r);
					if (value.IsNull() || value.GetValue<int64_t>() != expected) {
						throw std::runtime_error("Verification failed at row " + std::to_string(verified) +
						                         " column " + std::to_string(c));
					}
				}
			}
		}
		if (verified != rows) {
			throw std::runtime_error("Row count changed during merge");
		}
		std::cout << "{\"rows\":" << rows << ",\"columns\":" << columns << ",\"seed\":" << seed
		          << ",\"row_groups\":" << groups << ",\"row_group_size\":" << row_group_size
		          << ",\"append_ms\":" << Milliseconds(start, buffered)
		          << ",\"flush_ms\":" << Milliseconds(flush_start, flushed)
		          << ",\"commit_ms\":" << Milliseconds(commit_start, committed)
		          << ",\"total_ms\":" << Milliseconds(start, committed)
		          << ",\"rss_before_bytes\":" << rss_before << ",\"rss_buffered_bytes\":" << rss_buffered
		          << ",\"rss_flushed_bytes\":" << rss_flushed << ",\"rss_committed_bytes\":" << rss_committed
		          << ",\"sampled_peak_bytes\":" << sampled_peak
		          << ",\"sampled_peak_delta_bytes\":" << (sampled_peak > rss_before ? sampled_peak - rss_before : 0)
		          << ",\"lifetime_peak_before_verification_bytes\":" << lifetime_peak
		          << ",\"verified_cells\":" << verified * columns << "}\n";
	} catch (const std::exception &ex) {
		std::cerr << ex.what() << '\n';
		return 1;
	}
}
