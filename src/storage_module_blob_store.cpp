#include "storage_module_blob_store.h"

#include <array>
#include <nlohmann/json.hpp>

#include "logos_sdk.h"

using json = nlohmann::json;
using namespace cloud_data_core;

namespace {

// Minimal RFC 4648 base64 decoder. storage_module's downloadChunks()
// delivers each chunk independently base64-encoded (see
// storage_module_plugin.h's storageDownloadProgress payload); decoding each
// chunk on arrival and concatenating raw bytes is correct regardless of
// where chunk boundaries fall, whereas concatenating the base64 text first
// would break if an interior chunk's encoding happens to include padding.
std::string base64Decode(const std::string& input) {
    static const auto table = [] {
        std::array<int, 256> t{};
        t.fill(-1);
        const std::string chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        for (int i = 0; i < 64; ++i) t[static_cast<unsigned char>(chars[i])] = i;
        return t;
    }();

    std::string out;
    int val = 0, bits = -8;
    for (unsigned char c : input) {
        if (c == '=') break;
        if (table[c] == -1) continue;
        val = (val << 6) + table[c];
        bits += 6;
        if (bits >= 0) {
            out.push_back(static_cast<char>((val >> bits) & 0xFF));
            bits -= 8;
        }
    }
    return out;
}

} // namespace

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
