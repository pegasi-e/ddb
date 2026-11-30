// Opt-in diagnostics for the custom Merger path. No clocks or output when disabled.
#pragma once

#include <array>
#include <chrono>
#include <cstdio>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <mutex>

namespace duckdb {

#define MERGER_PROFILE_PHASES(X) \
 X(FLUSH, "flush") \
 X(CONTEXT, "context_merge") \
 X(CONTEXT_SETUP, "context_catalog_bind_setup") \
 X(DEFAULTS, "resolve_defaults_reorder") \
 X(STORAGE, "storage_merge") \
 X(APPEND_INIT, "initialize_local_append") \
 X(COALESCE, "coalesce_merge_chunk") \
 X(GLOBAL_CONFLICTS, "global_conflict_handling") \
 X(LOCAL_CONFLICTS, "local_conflict_handling") \
 X(CONFLICT_PROBE, "constraint_check_index_probe") \
 X(ART_VERIFY, "art_verify_constraint") \
 X(ART_KEYS, "art_key_preparation") \
 X(ART_LOOKUP, "art_lookup_and_record_conflicts") \
 X(CONFLICT_FINALIZE, "conflict_finalize") \
 X(DUPLICATES, "duplicate_target_check") \
 X(GROUP, "group_updates_by_row_group") \
 X(GROUP_SORT, "sort_group_selection") \
 X(UNORDERED, "unordered_update_dispatch") \
 X(ORDERED, "ordered_update_dispatch") \
 X(ACTION, "perform_conflict_update") \
 X(UPDATE_CHUNK, "create_update_chunk") \
 X(UPDATE_INIT, "initialize_update_state") \
 X(TABLE_UPDATE, "data_table_update") \
 X(UPDATE_CONSTRAINTS, "verify_update_constraints") \
 X(ROW_GROUP_UPDATE, "row_group_collection_update") \
 X(ROW_UPDATE, "row_group_update_columns") \
 X(COLUMN_UPDATE, "column_data_update") \
 X(FETCH_BASE, "fetch_base_column_data") \
 X(SEGMENT_UPDATE, "update_segment") \
 X(UPDATE_STATS, "update_segment_statistics") \
 X(SORT_IDS, "update_segment_sort_ids") \
 X(SEGMENT_LOCK, "update_segment_lock") \
 X(SEGMENT_FORMAT, "update_segment_vector_format") \
 X(EFFECTIVE, "update_segment_effective_updates") \
 X(ROOT_INIT, "update_segment_root_setup") \
 X(BASE_PIN, "update_segment_base_pin") \
 X(VERSION_CHECK, "update_segment_conflict_chain") \
 X(UNDO_SETUP, "update_segment_undo_setup") \
 X(UNDO_ALLOC, "update_segment_undo_allocation") \
 X(SEGMENT_MERGE, "update_segment_merge_values") \
 X(UNDO_VALUES, "update_merge_capture_undo") \
 X(BASE_VALUES, "update_merge_rebuild_base") \
 X(INITIAL_VALUES, "update_segment_initial_values") \
 X(INSERTS, "append_nonconflicting_rows") \
 X(APPEND_FINALIZE, "finalize_local_append") \
 X(RESET, "reset_appender_collection")

enum class MergerProfilePhase {
#define MERGER_PHASE_ENUM(id, name) id,
 MERGER_PROFILE_PHASES(MERGER_PHASE_ENUM)
#undef MERGER_PHASE_ENUM
 COUNT
};

struct MergerProfileData;
class MergerProfileScope;
inline MergerProfileData *&ActiveMergerProfile() {
	static thread_local MergerProfileData *active = nullptr;
	return active;
}
struct MergerProfileData {
	struct Timing {
		uint64_t inclusive_ns = 0, exclusive_ns = 0, calls = 0;
	};
	std::array<Timing, static_cast<size_t>(MergerProfilePhase::COUNT)> phases;
	MergerProfileScope *top = nullptr;
	uint64_t rows = 0, groups = 0, selection_slots = 0;
	uint64_t segment_sorts = 0, segment_sort_fast_paths = 0;
	uint64_t group_sorts = 0, group_sort_fast_paths = 0;
	uint64_t initial_base_nodes = 0, merged_base_nodes = 0, dense_base_nodes = 0;
	uint64_t fresh_transaction_nodes = 0, reused_transaction_nodes = 0;
	uint64_t merge_input_rows = 0, merge_base_rows = 0, merge_undo_rows = 0;
	uint64_t numeric_merges = 0, validity_merges = 0, string_merges = 0;
	uint64_t effective_empty_calls = 0;
	uint64_t rebuilt_base_rows = 0, captured_undo_rows = 0;
	uint64_t rebuilt_base_bytes = 0, captured_undo_bytes = 0;
};

class MergerProfileScope {
public:
	explicit MergerProfileScope(MergerProfilePhase phase) : profile(ActiveMergerProfile()), phase(phase) {
		if (profile) {
			parent = profile->top;
			profile->top = this;
			start = Clock::now();
		}
	}
	~MergerProfileScope() {
		Finish();
	}
	void Finish() {
		if (!profile) return;
		auto ns = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count());
		auto &timing = profile->phases[static_cast<size_t>(phase)];
		timing.inclusive_ns += ns;
		timing.exclusive_ns += ns - children_ns;
		timing.calls++;
		if (parent) parent->children_ns += ns;
		profile->top = parent;
		profile = nullptr;
	}
	MergerProfileScope(const MergerProfileScope &) = delete;
	MergerProfileScope &operator=(const MergerProfileScope &) = delete;
private:
	using Clock = std::chrono::steady_clock;
	MergerProfileData *profile;
	MergerProfilePhase phase;
	MergerProfileScope *parent = nullptr;
	Clock::time_point start;
	uint64_t children_ns = 0;
};

class MergerFlushProfile {
public:
	static bool Enabled() {
		static const bool enabled = []() {
			auto value = std::getenv("DUCKDB_MERGER_PROFILE");
			return value && std::strcmp(value, "1") == 0;
		}();
		return enabled;
	}
	MergerFlushProfile(bool enabled, uint64_t rows) : enabled(enabled && !ActiveMergerProfile()) {
		if (this->enabled) {
			data.rows = rows;
			ActiveMergerProfile() = &data;
		}
	}
	~MergerFlushProfile() {
		if (!enabled) return;
		ActiveMergerProfile() = nullptr;
		// Emission is outside all timed scopes. Serialize concurrent flush reports.
		static std::mutex output_lock;
		std::lock_guard<std::mutex> guard(output_lock);
		std::fprintf(stderr, "MERGER_PROFILE {\"rows\":%llu,\"groups\":%llu,\"selection_slots\":%llu,"
		             "\"segment_sorts\":%llu,\"segment_sort_fast_paths\":%llu,"
		             "\"group_sorts\":%llu,\"group_sort_fast_paths\":%llu,\"completed\":%s,\"phases\":{",
		             static_cast<unsigned long long>(data.rows), static_cast<unsigned long long>(data.groups),
		             static_cast<unsigned long long>(data.selection_slots),
		             static_cast<unsigned long long>(data.segment_sorts),
		             static_cast<unsigned long long>(data.segment_sort_fast_paths),
		             static_cast<unsigned long long>(data.group_sorts),
		             static_cast<unsigned long long>(data.group_sort_fast_paths),
		             std::uncaught_exception() ? "false" : "true");
		const char *names[] = {
#define MERGER_PHASE_NAME(id, name) name,
		 MERGER_PROFILE_PHASES(MERGER_PHASE_NAME)
#undef MERGER_PHASE_NAME
		};
		bool first = true;
		for (size_t i = 0; i < data.phases.size(); ++i) {
			auto &p = data.phases[i];
			if (!p.calls) continue;
			std::fprintf(stderr, "%s\"%s\":{\"inclusive_ms\":%.6f,\"exclusive_ms\":%.6f,\"calls\":%llu}",
			             first ? "" : ",", names[i], p.inclusive_ns / 1e6, p.exclusive_ns / 1e6,
			             static_cast<unsigned long long>(p.calls));
			first = false;
		}
		std::fprintf(stderr, "},\"update_counters\":{"
		             "\"initial_base_nodes\":%llu,\"merged_base_nodes\":%llu,\"dense_base_nodes\":%llu,"
		             "\"fresh_transaction_nodes\":%llu,\"reused_transaction_nodes\":%llu,"
		             "\"merge_input_rows\":%llu,\"merge_base_rows\":%llu,\"merge_undo_rows\":%llu,"
		             "\"numeric_merges\":%llu,\"validity_merges\":%llu,\"string_merges\":%llu,"
		             "\"effective_empty_calls\":%llu,\"rebuilt_base_rows\":%llu,\"captured_undo_rows\":%llu,"
		             "\"rebuilt_base_bytes\":%llu,\"captured_undo_bytes\":%llu}}\n",
		             static_cast<unsigned long long>(data.initial_base_nodes),
		             static_cast<unsigned long long>(data.merged_base_nodes),
		             static_cast<unsigned long long>(data.dense_base_nodes),
		             static_cast<unsigned long long>(data.fresh_transaction_nodes),
		             static_cast<unsigned long long>(data.reused_transaction_nodes),
		             static_cast<unsigned long long>(data.merge_input_rows),
		             static_cast<unsigned long long>(data.merge_base_rows),
		             static_cast<unsigned long long>(data.merge_undo_rows),
		             static_cast<unsigned long long>(data.numeric_merges),
		             static_cast<unsigned long long>(data.validity_merges),
		             static_cast<unsigned long long>(data.string_merges),
		             static_cast<unsigned long long>(data.effective_empty_calls),
		             static_cast<unsigned long long>(data.rebuilt_base_rows),
		             static_cast<unsigned long long>(data.captured_undo_rows),
		             static_cast<unsigned long long>(data.rebuilt_base_bytes),
		             static_cast<unsigned long long>(data.captured_undo_bytes));
	}
private:
	bool enabled;
	MergerProfileData data;
};
#undef MERGER_PROFILE_PHASES
} // namespace duckdb
