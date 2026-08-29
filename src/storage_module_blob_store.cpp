#include "storage_module_blob_store.h"

#include <nlohmann/json.hpp>

#include "base64.h"
#include "logos_sdk.h"

using json = nlohmann::json;
using namespace cloud_data_core;

StorageModuleBlobStore::StorageModuleBlobStore(LogosModuleContext& context) : context_(context) {}

BlobOpResult StorageModuleBlobStore::uploadInit(const std::string& filename, int64_t chunkSize) {
    StdLogosResult res = context_.modules().storage_module.uploadInit(filename, chunkSize);
    if (!res.success) return {false, "", res.error};
    return {true, res.value.get<std::string>(), ""};
}

BlobOpResult StorageModuleBlobStore::uploadChunk(const std::string& sessionId, const std::string& chunk) {
    StdLogosResult res = context_.modules().storage_module.uploadChunk(sessionId, chunk);
    return {res.success, "", res.error};
}

BlobOpResult StorageModuleBlobStore::uploadFinalize(const std::string& sessionId) {
    StdLogosResult res = context_.modules().storage_module.uploadFinalize(sessionId);
    if (!res.success) return {false, "", res.error};
    return {true, res.value.get<std::string>(), ""};
}

BlobOpResult StorageModuleBlobStore::downloadChunks(const std::string& cid, bool local, int64_t chunkSize) {
    StdLogosResult res = context_.modules().storage_module.downloadChunks(cid, local, chunkSize);
    if (!res.success) return {false, "", res.error};
    return {true, res.value.get<std::string>(), ""};
}

StorageModuleBlobStore::UploadProgressEvent StorageModuleBlobStore::parseUploadProgress(const std::string& payload) {
    UploadProgressEvent ev;
    json obj = json::parse(payload, nullptr, false);
    if (obj.is_discarded() || !obj.is_object()) return ev;
    ev.success = obj.value("success", false);
    ev.sessionId = obj.value("sessionId", std::string());
    return ev;
}

StorageModuleBlobStore::DownloadProgressEvent StorageModuleBlobStore::parseDownloadProgress(const std::string& payload) {
    DownloadProgressEvent ev;
    json obj = json::parse(payload, nullptr, false);
    if (obj.is_discarded() || !obj.is_object()) return ev;
    if (!obj.value("success", false)) return ev;
    const std::string sessionId = obj.value("sessionId", std::string());
    if (sessionId.empty() || !obj.contains("chunk")) return ev;

    ev.success = true;
    ev.sessionId = sessionId;
    const std::string decoded = base64Decode(obj["chunk"].get<std::string>());
    ev.chunk.assign(decoded.begin(), decoded.end());
    return ev;
}

StorageModuleBlobStore::DownloadDoneEvent StorageModuleBlobStore::parseDownloadDone(const std::string& payload) {
    DownloadDoneEvent ev;
    json obj = json::parse(payload, nullptr, false);
    if (obj.is_discarded() || !obj.is_object()) return ev;
    ev.sessionId = obj.value("sessionId", std::string());
    ev.success = obj.value("success", false);
    return ev;
}
