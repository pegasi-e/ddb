//begin Anybase changes
#include "duckdb/storage/anybase_metadata.hpp"
#include "duckdb/storage/storage_manager.hpp"

namespace duckdb {
AnybaseMetadataReader::AnybaseMetadataReader(StorageManager &storage, bool detect_legacy, bool legacy)
    : storage(storage), detect_legacy(detect_legacy), legacy(detect_legacy && legacy) {
}

idx_t AnybaseMetadataReader::ReadFormat(Deserializer &deserializer) {
	if (!deserializer.CanDeserializeProperty(FORMAT_FIELD_ID, "anybase_metadata_format")) {
		return 0;
	}
	auto format = deserializer.ReadProperty<idx_t>(FORMAT_FIELD_ID, "anybase_metadata_format");
	if (format != CURRENT_FORMAT) {
		throw SerializationException("Unsupported Anybase metadata format %llu", format);
	}
	return format;
}

static optional_ptr<AnybaseMetadataReader> GetAnybaseMetadataState(Deserializer &deserializer) {
	auto &data = deserializer.GetSerializationData();
	if (data.customs.find(AnybaseMetadataReader::GetType()) == data.customs.end()) {
		return nullptr;
	}
	return data.GetCustom<AnybaseMetadataReader>();
}

Identifier AnybaseMetadataReader::ReadExtensionName(Deserializer &deserializer, CatalogType type) {
	auto state = GetAnybaseMetadataState(deserializer);
	if (state) {
		state->legacy_commit_version = 0;
	}
	// Historical writers always emitted numeric 110, including zero; schemas and tables never persist extension names.
	if (state && state->detect_legacy && (type == CatalogType::SCHEMA_ENTRY || type == CatalogType::TABLE_ENTRY)) {
		state->legacy = deserializer.CanDeserializeProperty(110, "legacy_commit_version");
	}
	if (state && state->legacy) {
		if (deserializer.CanDeserializeProperty(110, "legacy_commit_version")) {
			state->legacy_commit_version = deserializer.ReadProperty<idx_t>(110, "legacy_commit_version");
			state->storage.MarkAnybaseLegacyMetadata();
		}
		return Identifier();
	}
	return deserializer.ReadPropertyWithDefault<Identifier>(110, "extension_name");
}

idx_t AnybaseMetadataReader::LegacyCommitVersion(Deserializer &deserializer) {
	auto state = GetAnybaseMetadataState(deserializer);
	return state ? state->legacy_commit_version : 0;
}
} // namespace duckdb
//end Anybase changes
