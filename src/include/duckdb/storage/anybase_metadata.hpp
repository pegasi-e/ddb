//begin Anybase changes
#pragma once
#include "duckdb/common/serializer/deserializer.hpp"

namespace duckdb {
class StorageManager;

struct AnybaseMetadataReader : SerializationData::CustomData {
	static constexpr field_id_t FORMAT_FIELD_ID = 61002;
	static constexpr idx_t CURRENT_FORMAT = 2;
	AnybaseMetadataReader(StorageManager &storage, bool detect_legacy, bool legacy = false);
	static string GetType() {
		return "anybase_metadata";
	}
	static idx_t ReadFormat(Deserializer &deserializer);
	static Identifier ReadExtensionName(Deserializer &deserializer, CatalogType type);
	static idx_t LegacyCommitVersion(Deserializer &deserializer);
	StorageManager &storage;
	bool detect_legacy;
	bool legacy;
	idx_t legacy_commit_version = 0;
};
} // namespace duckdb
//end Anybase changes
