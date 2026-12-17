//begin Anybase changes
#include "duckdb/transaction/cdc_write_state.hpp"

#include "duckdb/catalog/catalog_set.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/storage/table/column_data.hpp"
#include "duckdb/storage/table/update_segment.hpp"
#include "duckdb/storage/storage_index.hpp"
#include "duckdb/transaction/append_info.hpp"
#include "duckdb/transaction/delete_info.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/update_info.hpp"
#include "duckdb/function/change_data_capature_function.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/common/types/selection_vector.hpp"

#include <algorithm>
#include <bitset>

namespace duckdb {

void ChangeDataCapture::EmitChange(const cdc_event_type type, const char *transaction_id, const char *commit_hlc,
                                   const idx_t column_count, const idx_t table_version, idx_t *updated_column_index,
                                   const char *table_name, const char **column_names, idx_t *column_versions,
                                   const duckdb_data_chunk values, const duckdb_data_chunk previous_values) const {
	if (function != nullptr) {
		function(type, transaction_id, commit_hlc, column_count, table_version, updated_column_index, table_name,
		         column_names, column_versions, values, previous_values);
	}
}

CDCWriteState::CDCWriteState(DuckTransaction &transaction_p)
    : transaction(transaction_p) {
}

void CDCWriteState::EmitDelete(DeleteInfo &info) {
	auto table = &info.table->GetStorage();
	auto number_of_rows = info.count;
	auto ptr = transaction.context.lock();

	auto &config = DBConfig::GetConfig(info.table->GetStorage().db.GetDatabase());
	auto table_version = table->GetVersion();
	auto &column_definitions = table->Columns();
	auto columnCount = column_definitions.size();
	auto column_names = vector<const char *>(columnCount);
	auto deleted_column_versions = vector<uint64_t>(columnCount);
	for (idx_t i = 0; i < columnCount; i++) {
		column_names[i] = strdup(column_definitions[i].GetName().c_str());
		deleted_column_versions[i] = table->GetColumnVersion(i);
	}

	auto base_row = info.base_row;
	if (!info.is_consecutive) {
		idx_t lowest_row = UINT64_MAX;
		idx_t highest_row = 0;
		for (idx_t i = 0; i < info.count; i++) {
			const auto row_offset = info.GetRows()[i];
			if (row_offset < lowest_row) {
				lowest_row = row_offset;
			}

			if (row_offset > highest_row) {
				highest_row = row_offset;
			}
		}

		number_of_rows = highest_row - lowest_row + 1;
		base_row = info.base_row + lowest_row;
	}

	table->ScanTableSegment(transaction, base_row, number_of_rows, [&](DataChunk &chunk) {
		auto delete_chunk = make_uniq<DataChunk>();
		delete_chunk->Initialize(*ptr, chunk.GetTypes(), chunk.size());
		delete_chunk->Append(chunk);
		delete_chunk->Flatten();

		if (!info.is_consecutive) {
			SelectionVector sel(info.count);
			auto delete_rows = info.GetRows();
			for (idx_t i = 0; i < info.count; i++) {
				sel.set_index(i, info.base_row + delete_rows[i] - base_row);
			}
			delete_chunk->Slice(sel, info.count);
		}

		delete_chunk->Flatten();
		std::ostringstream oss;
		oss << transaction.meta_startTime.value << ":" << transaction.meta_sequenceNumber;
		const auto t_id = strdup(oss.str().c_str());

		std::ostringstream hlc_oss;
		hlc_oss << transaction.commit_hlc.timestamp << ":" << transaction.commit_hlc.sequence;
		const auto c_hlc = strdup(hlc_oss.str().c_str());

		config.change_data_capture.EmitChange(DUCKDB_CDC_EVENT_DELETE, t_id, c_hlc, columnCount, table_version, nullptr,
		                                      table->GetTableName().c_str(), column_names.data(),
		                                      deleted_column_versions.data(), nullptr,
		                                      reinterpret_cast<duckdb_data_chunk>(delete_chunk.release()));

		if (columnCount > 0) {
			for (idx_t i = 0; i < columnCount; i++) {
				free((void *)column_names[i]);
			}
		}

		free(t_id);
		free(c_hlc);
	});
}

void CDCWriteState::EmitInsert(AppendInfo &info) {
	auto ptr = transaction.context.lock();
	auto table = &info.table->GetStorage();

	table->ScanTableSegment(transaction, info.start_row, info.count, [&](DataChunk &chunk) {
		auto table_version = table->GetVersion();

		auto insert_chunk = make_uniq<DataChunk>();
		insert_chunk->Initialize(*ptr, chunk.GetTypes(), chunk.size());
		insert_chunk->Append(chunk);
		insert_chunk->Flatten();

		auto &column_definitions = table->Columns();
		auto columnCount = column_definitions.size();
		auto column_names = vector<const char *>(columnCount);
		auto column_versions = vector<uint64_t>(columnCount);
		for (idx_t i = 0; i < columnCount; i++) {
			column_names[i] = strdup(column_definitions[i].GetName().c_str());
			column_versions[i] = table->GetColumnVersion(i);
		}

		auto &config = DBConfig::GetConfig(info.table->GetStorage().db.GetDatabase());
		std::ostringstream oss;
		oss << transaction.meta_startTime.value << ":" << transaction.meta_sequenceNumber;
		const auto t_id = strdup(oss.str().c_str());

		std::ostringstream hlc_oss;
		hlc_oss << transaction.commit_hlc.timestamp << ":" << transaction.commit_hlc.sequence;
		const auto c_hlc = strdup(hlc_oss.str().c_str());

		config.change_data_capture.EmitChange(DUCKDB_CDC_EVENT_INSERT, t_id, c_hlc, column_names.size(), table_version,
		                                      nullptr, table->GetTableName().c_str(), column_names.data(),
		                                      column_versions.data(),
		                                      reinterpret_cast<duckdb_data_chunk>(insert_chunk.release()), nullptr);

		if (columnCount > 0) {
			for (idx_t i = 0; i < columnCount; i++) {
				free((void *)column_names[i]);
			}
		}

		free(t_id);
		free(c_hlc);
	});
}

void CDCWriteState::QueueUpdate(UpdateInfo &info, const UndoBufferPointer &entry) {
	auto table = &info.table->GetStorage();
	if (update_table != table || update_row_group_start != info.row_group_start ||
	    update_vector_index != info.vector_index) {
		Flush();
		update_table = table;
		update_row_group_start = info.row_group_start;
		update_vector_index = info.vector_index;
	}
	pending_updates.push_back(entry);
}

void CDCWriteState::Flush() {
	if (pending_updates.empty()) {
		return;
	}

	auto &table = *update_table;
	const auto table_name = table.GetTableName().GetIdentifierName();
	auto &column_definitions = table.Columns();
	auto table_types = table.GetTypes();
	vector<idx_t> column_ids;
	if (transaction.HasInvolvedColumns(table_name)) {
		column_ids = transaction.GetInvolvedColumns(table_name);
	}

	// Undo entries carry per-column selections. Retain the union of their physical tuple offsets.
	std::bitset<STANDARD_VECTOR_SIZE> updated_tuples;
	vector<UndoBufferReference> pinned_updates;
	vector<idx_t> update_offsets;
	pinned_updates.reserve(pending_updates.size());
	update_offsets.reserve(pending_updates.size());
	for (const auto &entry : pending_updates) {
		pinned_updates.push_back(entry.Pin());
		auto &info = UpdateInfo::Get(pinned_updates.back());
		auto target = std::find(column_ids.begin(), column_ids.end(), info.column_index);
		update_offsets.push_back(static_cast<idx_t>(target - column_ids.begin()));
		if (target == column_ids.end()) {
			column_ids.push_back(info.column_index);
		}
		const auto tuples = info.GetTuples();
		for (idx_t i = 0; i < info.N; i++) {
			updated_tuples.set(tuples[i]);
		}
	}

	vector<string> column_names;
	vector<uint64_t> column_versions;
	vector<StorageIndex> column_indexes;
	vector<LogicalType> types;
	for (const auto column : column_ids) {
		column_names.push_back(column_definitions[column].GetName().GetIdentifierName());
		column_versions.push_back(table.GetColumnVersion(column));
		column_indexes.emplace_back(column);
		types.push_back(table_types[column]);
	}

	vector<const char *> callback_columns;
	for (const auto &name : column_names) {
		callback_columns.push_back(name.c_str());
	}

	SelectionVector selection(STANDARD_VECTOR_SIZE);
	idx_t count = 0;
	idx_t scan_count = 0;
	for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; i++) {
		if (updated_tuples.test(i)) {
			selection.set_index(count++, i);
			scan_count = i + 1;
		}
	}

	auto context = transaction.context.lock();
	auto &config = DBConfig::GetConfig(table.db.GetDatabase());
	const auto transaction_id =
	    to_string(transaction.meta_startTime.value) + ":" + to_string(transaction.meta_sequenceNumber);
	const auto commit_hlc = to_string(transaction.commit_hlc.timestamp) + ":" + to_string(transaction.commit_hlc.sequence);
	const auto row_start = update_row_group_start + update_vector_index * STANDARD_VECTOR_SIZE;
	table.ScanTableSegment(transaction, row_start, scan_count, column_indexes, types, [&](DataChunk &chunk) {
		DataChunk before;
		before.Initialize(*context, types, chunk.size());
		before.Append(chunk);
		// Undo the changes against the committed image before selecting rows for the callback.
		for (idx_t i = pinned_updates.size(); i > 0; i--) {
			auto &info = UpdateInfo::Get(pinned_updates[i - 1]);
			info.segment->FetchAndApplyUpdate(info, before.data[update_offsets[i - 1]]);
		}

		// The callback owns both images, including any strings borrowed from the scan or undo entries.
		auto current = make_uniq<DataChunk>();
		auto previous = make_uniq<DataChunk>();
		current->Initialize(*context, types, count);
		previous->Initialize(*context, types, count);
		current->Append(chunk, selection, count);
		previous->Append(before, selection, count);
		config.change_data_capture.EmitChange(
		    DUCKDB_CDC_EVENT_UPDATE, transaction_id.c_str(), commit_hlc.c_str(), column_names.size(), table.GetVersion(),
		    nullptr, table_name.c_str(), callback_columns.data(), column_versions.data(),
		    reinterpret_cast<duckdb_data_chunk>(current.release()), reinterpret_cast<duckdb_data_chunk>(previous.release()));
	});

	pending_updates.clear();
	update_table = nullptr;
}

void CDCWriteState::EmitEntry(UndoFlags type, data_ptr_t data, const UndoBufferPointer &entry) {
	if (type != UndoFlags::UPDATE_TUPLE) {
		Flush(); // Flush existing updates if they exist
	}

	switch (type) {
	case UndoFlags::CATALOG_ENTRY: {
		// Not supported
		break;
	}
	case UndoFlags::INSERT_TUPLE: {
		// append:
		auto info = reinterpret_cast<AppendInfo *>(data);
		if (!info->table->GetStorage().IsTemporary()) {
			EmitInsert(*info);
		}
		break;
	}
	case UndoFlags::DELETE_TUPLE: {
		// deletion:
		auto info = reinterpret_cast<DeleteInfo *>(data);
		if (!info->table->GetStorage().IsTemporary()) {
			EmitDelete(*info);
		}
		break;
	}
	case UndoFlags::UPDATE_TUPLE: {
		// update:
		auto info = reinterpret_cast<UpdateInfo *>(data);
		if (!info->segment->column_data.GetTableInfo().IsTemporary()) {
			QueueUpdate(*info, entry);
		}
		break;
	}
	case UndoFlags::SEQUENCE_VALUE: {
		// Not Supported
		break;
	}
	default:
		throw InternalException("UndoBuffer - don't know how to commit this type!");
	}
}

void CDCWriteState::EmitTransactionEntry(CDC_EVENT_TYPE type) {
	if (transaction.context.expired()) {
		return;
	}

	auto context = transaction.context.lock();
	auto &config = DBConfig::GetConfig(*context);
	std::ostringstream oss;
	oss << transaction.meta_startTime.value << ":" << transaction.meta_sequenceNumber;
	const auto t_id = strdup(oss.str().c_str());

	std::ostringstream hlc_oss;
	hlc_oss << transaction.commit_hlc.timestamp << ":" << transaction.commit_hlc.sequence;
	const auto c_hlc = strdup(hlc_oss.str().c_str());

	config.change_data_capture.EmitChange(type, t_id, c_hlc, 0, 0, nullptr, nullptr, nullptr, nullptr, nullptr,
	                                      nullptr);

	free(t_id);
	free(c_hlc);
}
} // namespace duckdb
//end Anybase changes
