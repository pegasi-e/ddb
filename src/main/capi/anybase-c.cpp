//begin Anybase changes
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/main/capi/capi_internal.hpp"
#include "duckdb/transaction/timestamp_manager.hpp"
#include "duckdb/common/arrow/arrow.hpp"
#include "duckdb/common/arrow/arrow_converter.hpp"
#include "duckdb/common/arrow/arrow_appender.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"
#include "duckdb/main/query_result_stream.hpp"

using duckdb::Appender;
using duckdb::AppenderWrapper;
using duckdb::ArrowAppender;
using duckdb::ArrowConverter;
using duckdb::ArrowResultWrapper;
using duckdb::ArrowTableFunction;
using duckdb::Connection;
using duckdb::DataChunk;
using duckdb::ErrorData;
using duckdb::LogicalType;

duckdb_state duckdb_query_streaming(duckdb_connection connection, const char *query, duckdb_result *out_result) {
	if (out_result) {
		memset(out_result, 0, sizeof(duckdb_result));
	}
	if (!connection || !query) {
		return DuckDBError;
	}
	auto &conn = *reinterpret_cast<Connection *>(connection);
	try {
		auto result = conn.Submit(query);
		if (!out_result || result->HasError() || !duckdb::StreamsByDefault(result->GetStatementType(), *result)) {
			result->Complete();
			return duckdb::DuckDBTranslateResult(std::move(result), out_result);
		}
		return duckdb::DuckDBTranslateStreamResult(duckdb::make_uniq<duckdb::QueryResultStream<>>(std::move(result)),
		                                           out_result);
	} catch (...) {
		return DuckDBError;
	}
}

uint64_t duckdb_get_hlc_timestamp() {
	return duckdb::TimestampManager::GetHLCTimestamp();
}

void duckdb_set_hlc_timestamp(uint64_t ts) {
	duckdb::TimestampManager::SetHLCTimestamp(ts);
}

duckdb_state duckdb_create_arrow_appender(duckdb_result *result, duckdb_arrow_appender *out_arrow_appender) {
	if (!result || !out_arrow_appender) {
		return DuckDBError;
	}

	if (!result->internal_data) {
		return DuckDBError;
	}

	auto &result_data = *(reinterpret_cast<duckdb::DuckDBResultData *>(result->internal_data));
	if (result_data.result_set_type == duckdb::CAPIResultSetType::CAPI_RESULT_TYPE_DEPRECATED) {
		return DuckDBError;
	}
	if (result_data.IsStreaming()) {
		// This API is only supported for materialized query results
		return DuckDBError;
	}

	auto options = result_data.result->client_properties;
	options.uuid_as_binary_array = true;
	std::unordered_map<idx_t, const duckdb::shared_ptr<duckdb::ArrowTypeExtensionData>> extension_type_cast;
	auto &materialized = result_data.Retained();
	auto &collection = materialized.Collection();
	auto chunk_count = collection.ChunkCount();

	auto appender =
	    new ArrowAppender(collection.Types(), chunk_count * STANDARD_VECTOR_SIZE, options, extension_type_cast);
	*out_arrow_appender = reinterpret_cast<duckdb_arrow_appender>(appender);

	return DuckDBSuccess;
}

duckdb_state duckdb_arrow_appender_destroy(duckdb_arrow_appender *arrow_appender) {
	if (!arrow_appender || !*arrow_appender) {
		return DuckDBError;
	}
	auto appender = reinterpret_cast<ArrowAppender *>(*arrow_appender);
	if (appender) {
		delete appender;
	}
	*arrow_appender = nullptr;
	return DuckDBSuccess;
}

duckdb_state duckdb_arrow_appender_append_chunk(duckdb_arrow_appender arrow_appender, duckdb_data_chunk chunk) {
	if (!arrow_appender || !chunk) {
		return DuckDBError;
	}
	auto appender = reinterpret_cast<ArrowAppender *>(arrow_appender);
	auto dchunk = reinterpret_cast<duckdb::DataChunk *>(chunk);
	appender->Append(*dchunk, 0, dchunk->size(), dchunk->size());

	return DuckDBSuccess;
}

duckdb_state duckdb_arrow_appender_finalize(duckdb_arrow_appender arrow_appender, duckdb_arrow_array *out_array) {
	if (!arrow_appender || !out_array) {
		return DuckDBError;
	}
	auto appender = reinterpret_cast<ArrowAppender *>(arrow_appender);
	auto *p_array = reinterpret_cast<ArrowArray *>(*out_array);
	*p_array = appender->Finalize();

	return DuckDBSuccess;
}

duckdb_state duckdb_result_to_arrow(duckdb_result *result, duckdb_arrow_array *out_array) {
	if (!out_array) {
		return DuckDBSuccess;
	}

	if (result == nullptr) {
		return DuckDBError;
	}

	if (!result->internal_data) {
		return DuckDBError;
	}
	auto &result_data = *(reinterpret_cast<duckdb::DuckDBResultData *>(result->internal_data));
	if (result_data.result_set_type == duckdb::CAPIResultSetType::CAPI_RESULT_TYPE_DEPRECATED) {
		return DuckDBError;
	}
	if (result_data.IsStreaming()) {
		// This API is only supported for materialized query results
		return DuckDBError;
	}
	result_data.result_set_type = duckdb::CAPIResultSetType::CAPI_RESULT_TYPE_MATERIALIZED;
	auto &materialized = result_data.Retained();
	auto options = materialized.client_properties;
	// We have to clone this because ToArrowArray moves the options causing the original to be zeroed out
	auto properties = duckdb::ClientProperties(options);
	properties.uuid_as_binary_array = true;

	std::unordered_map<idx_t, const duckdb::shared_ptr<duckdb::ArrowTypeExtensionData>> extension_type_cast;
	// The Arrow appender std::moves the type vector, so we need to make a copy
	duckdb::vector<LogicalType> types;
	for (idx_t i = 0; i < materialized.ColumnCount(); i++) {
		types.push_back(materialized.GetTypes()[i]);
	}

	ArrowAppender appender(types, materialized.RowCount(), properties, extension_type_cast);

	auto chunk = materialized.Fetch();
	while (chunk) {
		appender.Append(*chunk, 0, chunk->size(), chunk->size());
		chunk = materialized.Fetch();
	}

	auto *p_array = reinterpret_cast<ArrowArray *>(*out_array);
	*p_array = appender.Finalize();

	return DuckDBSuccess;
}

duckdb_arrow_options duckdb_arrow_options_with_binary_uuid(duckdb_result *result) {
	if (!result || !result->internal_data) {
		return nullptr;
	}
	auto &result_data = *(reinterpret_cast<duckdb::DuckDBResultData *>(result->internal_data));
	if (!result_data.result && !result_data.stream) {
		return nullptr;
	}
	auto options = result_data.GetClientProperties();
	options.uuid_as_binary_array = true;
	auto arrow_options_wrapper = new duckdb::CClientArrowOptionsWrapper(options);
	return reinterpret_cast<duckdb_arrow_options>(arrow_options_wrapper);
}

duckdb_state duckdb_result_chunk_arrow_array(duckdb_result *result, duckdb_data_chunk chunk,
                                             duckdb_arrow_array *out_array) {
	if (!chunk || !result || !out_array) {
		return DuckDBError;
	}

	if (!result->internal_data) {
		return DuckDBError;
	}

	auto dchunk = reinterpret_cast<duckdb::DataChunk *>(chunk);
	auto &result_data = *(reinterpret_cast<duckdb::DuckDBResultData *>(result->internal_data));

	if (!result_data.result && !result_data.stream) {
		return DuckDBError;
	}

	std::unordered_map<idx_t, const duckdb::shared_ptr<duckdb::ArrowTypeExtensionData>> extension_type_cast;
	auto options = result_data.GetClientProperties();
	// We have to clone this because ToArrowArray moves the options causing the original to be zeroed out
	auto properties = duckdb::ClientProperties(options);
	properties.uuid_as_binary_array = true;

	auto types = dchunk->GetTypes();

	ArrowAppender appender(types, STANDARD_VECTOR_SIZE, properties, extension_type_cast);
	appender.Append(*dchunk, 0, dchunk->size(), dchunk->size());

	auto *p_array = reinterpret_cast<ArrowArray *>(*out_array);
	*p_array = appender.Finalize();

	return DuckDBSuccess;
}

duckdb_state duckdb_result_get_chuck_as_arrow(duckdb_result *result, idx_t chunk_index, duckdb_arrow_array *out_array) {
	if (!out_array) {
		return DuckDBSuccess;
	}

	if (result == nullptr) {
		return DuckDBError;
	}

	if (!result->internal_data) {
		return DuckDBError;
	}
	auto &result_data = *(reinterpret_cast<duckdb::DuckDBResultData *>(result->internal_data));
	if (result_data.result_set_type == duckdb::CAPIResultSetType::CAPI_RESULT_TYPE_DEPRECATED) {
		return DuckDBError;
	}
	if (result_data.IsStreaming()) {
		// This API is only supported for materialized query results
		return DuckDBError;
	}

	result_data.result_set_type = duckdb::CAPIResultSetType::CAPI_RESULT_TYPE_MATERIALIZED;
	auto &materialized = result_data.Retained();
	auto &collection = materialized.Collection();
	auto options = materialized.client_properties;
	auto properties = duckdb::ClientProperties(options);
	properties.uuid_as_binary_array = true;

	auto chunk_count = collection.ChunkCount();
	if (chunk_index >= chunk_count) {
		return DuckDBError;
	}

	std::unordered_map<idx_t, const duckdb::shared_ptr<duckdb::ArrowTypeExtensionData>> extension_type_cast;
	auto chunk = duckdb::make_uniq<duckdb::DataChunk>();
	chunk->Initialize(duckdb::Allocator::DefaultAllocator(), collection.Types());
	collection.FetchChunk(chunk_index, *chunk);

	auto types = chunk->GetTypes();

	ArrowAppender appender(types, STANDARD_VECTOR_SIZE, properties, extension_type_cast);
	appender.Append(*chunk, 0, chunk->size(), chunk->size());

	auto *p_array = reinterpret_cast<ArrowArray *>(*out_array);
	*p_array = appender.Finalize();

	return DuckDBSuccess;
}

duckdb_state duckdb_data_chunks_to_arrow_array(duckdb_result result, duckdb_data_chunk *chunks, idx_t number_of_chunks,
                                               duckdb_arrow_array *out_array) {
	if (!chunks || number_of_chunks == 0 || !out_array) {
		return DuckDBSuccess;
	}

	auto &result_data = *(reinterpret_cast<duckdb::DuckDBResultData *>(result.internal_data));
	auto options = result_data.result->client_properties;
	auto properties = duckdb::ClientProperties(options);
	properties.uuid_as_binary_array = true;
	auto chunk_count = number_of_chunks;
	auto first_chunk = reinterpret_cast<duckdb::DataChunk *>(chunks[0]);
	auto types = first_chunk->GetTypes();
	std::unordered_map<idx_t, const duckdb::shared_ptr<duckdb::ArrowTypeExtensionData>> extension_type_cast;
	ArrowAppender appender(types, chunk_count * STANDARD_VECTOR_SIZE, properties, extension_type_cast);
	for (idx_t i = 0; i < chunk_count; i++) {
		auto chunk = reinterpret_cast<duckdb::DataChunk *>(chunks[i]);
		appender.Append(*chunk, 0, chunk->size(), chunk->size());
	}

	auto *p_array = reinterpret_cast<ArrowArray *>(*out_array);
	*p_array = appender.Finalize();

	return DuckDBSuccess;
}

duckdb_state duckdb_data_chunk_column_to_arrow_array(duckdb_connection connection, duckdb_data_chunk *chunks,
                                                     idx_t number_of_chunks, idx_t column_index,
                                                     duckdb_arrow_array *out_array) {
	if (!chunks || number_of_chunks == 0 || !out_array) {
		return DuckDBSuccess;
	}

	auto options = ((Connection *)connection)->context->GetClientProperties();
	auto chunk_count = number_of_chunks;
	auto first_chunk = reinterpret_cast<duckdb::DataChunk *>(chunks[0]);
	auto type = first_chunk->GetTypes()[column_index];
	if (type == LogicalType::UUID) {
		options.uuid_as_binary_array = true;
	}
	auto types = duckdb::vector<duckdb::LogicalType> {type};
	std::unordered_map<idx_t, const duckdb::shared_ptr<duckdb::ArrowTypeExtensionData>> extension_type_cast;
	ArrowAppender appender(types, chunk_count * STANDARD_VECTOR_SIZE, options, extension_type_cast);
	for (idx_t i = 0; i < chunk_count; i++) {
		auto chunk = reinterpret_cast<duckdb::DataChunk *>(chunks[i]);
		appender.Append(*chunk, 0, column_index, 0, chunk->size(), chunk->size());
	}

	auto *p_array = reinterpret_cast<ArrowArray *>(*out_array);
	*p_array = appender.Finalize();

	return DuckDBSuccess;
}

duckdb_data_chunk duckdb_create_data_chunk_copy(duckdb_data_chunk *chunk) {
	if (!chunk) {
		return nullptr;
	}

	auto dchunk = reinterpret_cast<duckdb::DataChunk *>(*chunk);

	auto new_chunk = new duckdb::DataChunk();
	new_chunk->Initialize(duckdb::Allocator::DefaultAllocator(), dchunk->GetTypes());

	dchunk->Copy(*new_chunk);

	return reinterpret_cast<duckdb_data_chunk>(new_chunk);
}

idx_t duckdb_get_table_version(const duckdb_connection connection, const char *schema, const char *table,
                               char **error) {
	auto *ddbConnection = reinterpret_cast<Connection *>(connection);

	try {
		return ddbConnection->context->GetTableVersion(schema, table);
	} catch (std::exception &ex) {
		if (error) {
			ErrorData parsed_error(ex);
			*error = strdup(parsed_error.Message().c_str());
		}
		return 0;
	} catch (...) { // LCOV_EXCL_START
		if (error) {
			*error = strdup("Unknown error");
		}
		return 0;
	} // LCOV_EXCL_STOP
}

idx_t duckdb_get_column_version(const duckdb_connection connection, const char *schema, const char *table,
                                const char *column, char **error) {
	auto *ddbConnection = reinterpret_cast<Connection *>(connection);

	try {
		return ddbConnection->context->GetColumnVersion(schema, table, column);
	} catch (std::exception &ex) {
		if (error) {
			ErrorData parsed_error(ex);
			*error = strdup(parsed_error.Message().c_str());
		}
		return 0;
	} catch (...) { // LCOV_EXCL_START
		if (error) {
			*error = strdup("Unknown error");
		}
		return 0;
	} // LCOV_EXCL_STOP
}

duckdb_state duckdb_get_table_and_column_versions(duckdb_connection connection, const char *schema, const char *table,
                                                  const char *const *columns, idx_t column_count, idx_t *out_versions,
                                                  idx_t *out_table_version, char **error) {
	if (error) {
		*error = nullptr;
	}
	try {
		if (!connection || !table || !out_table_version || (column_count && (!columns || !out_versions))) {
			throw duckdb::InvalidInputException("Invalid argument(s) to duckdb_get_table_and_column_versions");
		}
		auto *ddb_connection = reinterpret_cast<Connection *>(connection);
		idx_t table_version;
		auto versions = ddb_connection->context->GetColumnVersions(schema, table, columns, column_count, table_version);
		for (idx_t i = 0; i < column_count; i++) {
			out_versions[i] = versions[i];
		}
		*out_table_version = table_version;
		return DuckDBSuccess;
	} catch (std::exception &ex) {
		if (error) {
			ErrorData parsed_error(ex);
			*error = strdup(parsed_error.Message().c_str());
		}
	} catch (...) { // LCOV_EXCL_START
		if (error) {
			*error = strdup("Unknown error");
		}
	} // LCOV_EXCL_STOP
	return DuckDBError;
}

duckdb_state duckdb_begin_transaction(const duckdb_connection connection, const int64_t micro_seconds,
                                      const uint64_t sequence, char **error) {
	const auto *ddbConnection = reinterpret_cast<Connection *>(connection);

	try {
		ddbConnection->context->BeginTransaction(duckdb::timestamp_t(micro_seconds), sequence);
		return DuckDBSuccess;
	} catch (std::exception &ex) {
		if (error) {
			ErrorData parsed_error(ex);
			*error = strdup(parsed_error.Message().c_str());
		}
	} catch (...) { // LCOV_EXCL_START
		if (error) {
			*error = strdup("Unknown error");
		}
	} // LCOV_EXCL_STOP

	return DuckDBError;
}

idx_t duckdb_estimated_row_count(const duckdb_connection connection, const char *catalog, const char *schema,
                                 const char *table, char **error) {
	auto *ddbConnection = reinterpret_cast<Connection *>(connection);

	try {
		return ddbConnection->context->GetEstimatedTotalRows(catalog, schema, table);
	} catch (std::exception &ex) {
		if (error) {
			ErrorData parsed_error(ex);
			*error = strdup(parsed_error.Message().c_str());
		}
		return 0;
	} catch (...) { // LCOV_EXCL_START
		if (error) {
			*error = strdup("Unknown error");
		}
		return 0;
	} // LCOV_EXCL_STOP
}

void duckdb_set_cdc_callback(duckdb_database db, duckdb_change_data_capture_callback_t function) {
	auto wrapper = reinterpret_cast<duckdb::DatabaseWrapper *>(db);
	auto &config = duckdb::DBConfig::GetConfig(*wrapper->database->instance);
	config.change_data_capture.function = function;
}

duckdb_error_data duckdb_append_arrow(duckdb_connection connection, duckdb_appender appender,
                                      struct ArrowArray *arrow_array, struct ArrowSchema *schema) {
	if (!connection || !schema || !arrow_array || !appender) {
		return duckdb_create_error_data(DUCKDB_ERROR_INVALID_INPUT, "Invalid argument(s) to duckdb_append_arrow");
	}

	const auto ddbConnection = reinterpret_cast<Connection *>(connection);
	auto arrow_schema = duckdb::make_uniq<duckdb::ArrowTableSchema>();
	try {
		duckdb::ArrowTableFunction::PopulateArrowTableSchema(*ddbConnection->context, *arrow_schema, *schema);
	} catch (const duckdb::Exception &ex) {
		return duckdb_create_error_data(DUCKDB_ERROR_INVALID_INPUT, ex.what());
	} catch (const std::exception &ex) {
		return duckdb_create_error_data(DUCKDB_ERROR_INVALID_INPUT, ex.what());
	} catch (...) {
		return duckdb_create_error_data(DUCKDB_ERROR_INVALID_INPUT, "Unknown error occurred during conversion");
	}

	auto &types = arrow_schema->GetTypes();
	auto &arrow_types = arrow_schema->GetColumns();
	auto *appender_wrapper = reinterpret_cast<AppenderWrapper *>(appender);
	auto &appender_instance = appender_wrapper->appender;

	auto dchunk = duckdb::make_uniq<duckdb::DataChunk>();
	dchunk->Initialize(*ddbConnection->context, types, duckdb::NumericCast<idx_t>(arrow_array->length));
	dchunk->SetCardinality(duckdb::NumericCast<idx_t>(arrow_array->length));

	for (idx_t i = 0; i < dchunk->ColumnCount(); i++) {
		auto &parent_array = *arrow_array;
		auto &array = parent_array.children[i];
		auto arrow_type = arrow_types.at(i);
		auto array_physical_type = arrow_type->GetPhysicalType();
		auto array_state = duckdb::make_uniq<duckdb::ArrowArrayScanState>(*ddbConnection->context);
		// We need to make sure that our chunk will hold the ownership
		array_state->owned_data = duckdb::make_shared_ptr<duckdb::ArrowArrayWrapper>();
		array_state->owned_data->arrow_array = *arrow_array;
		// We set it to nullptr to effectively transfer the ownership
		arrow_array->release = nullptr;

		try {
			switch (array_physical_type) {
			case duckdb::ArrowArrayPhysicalType::DICTIONARY_ENCODED:
				duckdb::ArrowToDuckDBConversion::ColumnArrowToDuckDBDictionary(dchunk->data[i], *array, 0, *array_state,
				                                                               dchunk->size(), *arrow_type);
				break;
			case duckdb::ArrowArrayPhysicalType::RUN_END_ENCODED:
				duckdb::ArrowToDuckDBConversion::ColumnArrowToDuckDBRunEndEncoded(
				    dchunk->data[i], *array, 0, *array_state, dchunk->size(), *arrow_type);
				break;
			case duckdb::ArrowArrayPhysicalType::DEFAULT:
				duckdb::ArrowToDuckDBConversion::SetValidityMask(dchunk->data[i], *array, 0, dchunk->size(),
				                                                 parent_array.offset, -1);

				duckdb::ArrowToDuckDBConversion::ColumnArrowToDuckDB(dchunk->data[i], *array, 0, *array_state,
				                                                     dchunk->size(), *arrow_type);
				break;
			default:
				return duckdb_create_error_data(DUCKDB_ERROR_NOT_IMPLEMENTED,
				                                "Only Default Physical Types are currently supported");
			}
		} catch (const duckdb::Exception &ex) {
			return duckdb_create_error_data(DUCKDB_ERROR_INVALID_INPUT, ex.what());
		} catch (const std::exception &ex) {
			return duckdb_create_error_data(DUCKDB_ERROR_INVALID_INPUT, ex.what());
		} catch (...) {
			return duckdb_create_error_data(DUCKDB_ERROR_INVALID_INPUT, "Unknown error occurred during conversion");
		}
	}

	DataChunk slice;
	slice.InitializeEmpty(types);
	const idx_t total_size = dchunk->size();

	for (idx_t offset = 0; offset < total_size; offset += STANDARD_VECTOR_SIZE) {
		idx_t count = duckdb::MinValue<idx_t>(STANDARD_VECTOR_SIZE, total_size - offset);
		slice.Reference(*dchunk);
		slice.Slice(offset, count);
		try {
			appender_instance->AppendDataChunk(slice);
		} catch (std::exception &ex) {
			return duckdb_create_error_data(DUCKDB_ERROR_INVALID_INPUT, ex.what());
		} catch (...) { // LCOV_EXCL_START
			return duckdb_create_error_data(DUCKDB_ERROR_INVALID_INPUT, "Unknown appender error");
		} // LCOV_EXCL_STOP
	}

	return nullptr;
}

duckdb_state duckdb_commit_transaction(duckdb_connection connection, int64_t *out_timestamp, uint64_t *out_sequence,
                                       bool *out_has_commit_hlc, char **out_error) {
	if (out_timestamp) {
		*out_timestamp = 0;
	}
	if (out_sequence) {
		*out_sequence = 0;
	}
	if (out_has_commit_hlc) {
		*out_has_commit_hlc = false;
	}
	if (out_error) {
		*out_error = nullptr;
	}
	if (!connection || !out_timestamp || !out_sequence || !out_has_commit_hlc) {
		if (out_error) {
			*out_error = strdup("connection and commit HLC output pointers cannot be nullptr");
		}
		return DuckDBError;
	}
	try {
		reinterpret_cast<Connection *>(connection)
		    ->context->CommitWithHLC(*out_timestamp, *out_sequence, *out_has_commit_hlc);
		return DuckDBSuccess;
	} catch (std::exception &ex) {
		if (out_error) {
			ErrorData error(ex);
			*out_error = strdup(error.Message().c_str());
		}
		return DuckDBError;
	}
}

duckdb_state duckdb_set_commit_hlc(duckdb_connection connection, int64_t timestamp, uint64_t sequence,
                                   char **out_error) {
	if (out_error) {
		*out_error = nullptr;
	}
	if (!connection) {
		if (out_error) {
			*out_error = strdup("connection cannot be nullptr");
		}
		return DuckDBError;
	}
	try {
		reinterpret_cast<Connection *>(connection)->context->SetCommitHLC(timestamp, sequence);
		return DuckDBSuccess;
	} catch (std::exception &ex) {
		if (out_error) {
			ErrorData error(ex);
			*out_error = strdup(error.Message().c_str());
		}
		return DuckDBError;
	}
}

duckdb_state duckdb_get_commit_hlc(duckdb_connection connection, int64_t *out_timestamp, uint64_t *out_sequence) {
	if (!connection || !out_timestamp || !out_sequence) {
		return DuckDBError;
	}
	auto &context = *reinterpret_cast<Connection *>(connection)->context;
	try {
		duckdb::CommitHLC hlc;
		context.RunFunctionInTransaction([&]() {
			auto &manager = duckdb::DatabaseManager::Get(context);
			auto db = manager.GetDatabase(duckdb::DatabaseManager::GetDefaultDatabase(context));
			if (!db || !db->GetTransactionManager().IsDuckTransactionManager()) {
				throw duckdb::InvalidInputException("Commit HLC requires a DuckDB database");
			}
			hlc = duckdb::DuckTransactionManager::Get(*db).GetCommitHLC();
		});
		*out_timestamp = hlc.timestamp;
		*out_sequence = hlc.sequence;
		return DuckDBSuccess;
	} catch (std::exception &) {
		return DuckDBError;
	}
}
duckdb_state duckdb_get_checkpoint_diagnostics(duckdb_database database, const char *database_name, char **out_json,
                                               char **out_error) {
	if (out_json) {
		*out_json = nullptr;
	}
	if (out_error) {
		*out_error = nullptr;
	}
	try {
		if (!database || !out_json) {
			throw duckdb::InvalidInputException("database and out_json cannot be nullptr");
		}
		auto &instance = *reinterpret_cast<duckdb::DatabaseWrapper *>(database)->database->instance;
		auto &manager = duckdb::DatabaseManager::Get(instance);
		auto db = manager.GetDatabase(database_name ? duckdb::Identifier(database_name) : manager.GetDefaultDatabase());
		if (!db || !db->GetTransactionManager().IsDuckTransactionManager()) {
			throw duckdb::InvalidInputException("Checkpoint diagnostics require an attached DuckDB database");
		}
		auto result = duckdb::DuckTransactionManager::Get(*db).GetCheckpointDiagnostics();
		*out_json = strdup(result.c_str());
		if (!*out_json) {
			throw std::bad_alloc();
		}
		return DuckDBSuccess;
	} catch (std::exception &ex) {
		if (out_error) {
			*out_error = strdup(ex.what());
		}
	} catch (...) {
		if (out_error) {
			*out_error = strdup("Unknown checkpoint diagnostic error");
		}
	}
	return DuckDBError;
}
//end Anybase changes
