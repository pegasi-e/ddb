//begin Anybase changes
//===----------------------------------------------------------------------===//
//                          DuckDB
//
//  duckdb/transaction/cdc_write_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/catalog_entry/sequence_catalog_entry.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/transaction/update_info.hpp"
#include "duckdb.h"

namespace duckdb {
class DataChunk;
class DuckTransaction;
class DataTable;
struct DeleteInfo;
struct AppendInfo;
struct StorageIndex;

class CDCWriteState {
public:
	explicit CDCWriteState(DuckTransaction &transaction);

public:
	void EmitEntry(UndoFlags type, data_ptr_t data, const UndoBufferPointer &entry);
	void EmitTransactionEntry(CDC_EVENT_TYPE type);
	void Flush();

private:
	void EmitDelete(DeleteInfo &info);
	void QueueUpdate(UpdateInfo &info, const UndoBufferPointer &entry);
	void EmitInsert(AppendInfo &info);

private:
	DuckTransaction &transaction;
	DataTable *update_table = nullptr;
	idx_t update_row_group_start = 0;
	idx_t update_vector_index = 0;
	vector<UndoBufferPointer> pending_updates;
};

} // namespace duckdb
//end Anybase changes
