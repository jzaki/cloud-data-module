#include "cloud_data_module_plugin.h"

#include <nlohmann/json.hpp>

// Generated umbrella from metadata.json#dependencies: gives modules() its
// typed delivery_module / storage_module wrappers. Must be included in the
// .cpp, not the header — see forum-sample-app's use-another-module skill
// ("logos_sdk.h in the .cpp, not the header").
#include "logos_sdk.h"

using json = nlohmann::json;
using namespace cloud_data_core;

#ifndef CLOUD_DATA_MODULE_VERSION
#define CLOUD_DATA_MODULE_VERSION "unknown"
#endif

CloudDataModuleImpl::CloudDataModuleImpl()
    : transport_(*this), blobStore_(*this) {}

CloudDataModuleImpl::~CloudDataModuleImpl() = default;

bool CloudDataModuleImpl::init(const std::string& dataDir, const std::string& peerId) {
    if (engine_) return true;

    EngineConfig config;
    config.appName = kAppName;
    config.topicVersion = kTopicVersion;
    config.snapshotOpThreshold = kSnapshotOpThreshold;
    config.storageChunkSize = kStorageChunkSize;

    auto engine = std::make_unique<CloudDataEngine>(dataDir, peerId, config, transport_, blobStore_);
    if (!engine->open()) return false;

    engine->setOnDocumentChanged(
        [this](const std::string& collectionId, const std::string& docId,
               const std::string& json, const std::string& origin) {
            documentChanged(collectionId, docId, json, origin);
        });

    engine_ = std::move(engine);
    ensureDeliveryNodeStarted();
    return true;
}

void CloudDataModuleImpl::ensureDeliveryNodeStarted() {
    // Minimal config: relies on WakuNodeConf defaults for mode/preset/
    // network, matching delivery_module's own unit-test pattern for a
    // valid createNode() call. Any listening ports it needs are
    // auto-assigned (see delivery_module_plugin.cpp's applyPortDefaults).
    StdLogosResult createRes = modules().delivery_module.createNode(R"({"logLevel":"INFO"})");
    if (!createRes.success) {
        // "Context already initialized" means some other already-loaded
        // module owns this delivery_module node — it's the owner's job to
        // start it, not ours. Any other failure just means sync stays
        // unavailable; local put/get/query/remove are unaffected.
        return;
    }

    StdLogosResult startRes = modules().delivery_module.start();
    (void)startRes; // best-effort: startup failure only affects sync/durability
}

std::string CloudDataModuleImpl::moduleVersion() const {
    return CLOUD_DATA_MODULE_VERSION;
}

void CloudDataModuleImpl::onContextReady() {
    modules().delivery_module.onMessageReceived(
        [this](const std::string& messageHash, const std::string& contentTopic,
               const std::vector<uint8_t>& payload, int64_t timestamp) {
            (void)messageHash;
            (void)timestamp;
            if (engine_) engine_->handleIncomingMessage(contentTopic, payload);
        });

    modules().storage_module.onStorageUploadProgress([this](const std::string& payload) {
        if (!engine_) return;
        auto ev = StorageModuleBlobStore::parseUploadProgress(payload);
        engine_->onBlobUploadProgress(ev.success, ev.sessionId);
    });
    modules().storage_module.onStorageDownloadProgress([this](const std::string& payload) {
        if (!engine_) return;
        auto ev = StorageModuleBlobStore::parseDownloadProgress(payload);
        engine_->onBlobDownloadProgress(ev.success, ev.sessionId, ev.chunk);
    });
    modules().storage_module.onStorageDownloadDone([this](const std::string& payload) {
        if (!engine_) return;
        auto ev = StorageModuleBlobStore::parseDownloadDone(payload);
        engine_->onBlobDownloadDone(ev.success, ev.sessionId);
    });
}

StdLogosResult CloudDataModuleImpl::declareSchema(const std::string& collectionId, const std::string& schemaJson) {
    if (!engine_) return {false, {}, "cloud_data_module not initialized"};
    EngineResult r = engine_->declareSchema(collectionId, schemaJson);
    return {r.success, r.value, r.error};
}

StdLogosResult CloudDataModuleImpl::put(const std::string& collectionId, const std::string& docId,
                                          const std::string& jsonStr) {
    if (!engine_) return {false, {}, "cloud_data_module not initialized"};
    EngineResult r = engine_->put(collectionId, docId, jsonStr);
    return {r.success, r.value, r.error};
}

StdLogosResult CloudDataModuleImpl::get(const std::string& collectionId, const std::string& docId) {
    if (!engine_) return {false, {}, "cloud_data_module not initialized"};
    EngineResult r = engine_->get(collectionId, docId);
    return {r.success, r.value, r.error};
}

StdLogosResult CloudDataModuleImpl::query(const std::string& collectionId, const std::string& filterJson) {
    if (!engine_) return {false, {}, "cloud_data_module not initialized"};
    EngineResult r = engine_->query(collectionId, filterJson);
    return {r.success, r.value, r.error};
}

StdLogosResult CloudDataModuleImpl::remove(const std::string& collectionId, const std::string& docId) {
    if (!engine_) return {false, {}, "cloud_data_module not initialized"};
    EngineResult r = engine_->remove(collectionId, docId);
    return {r.success, r.value, r.error};
}

StdLogosResult CloudDataModuleImpl::subscribe(const std::string& collectionId, const std::string& docId) {
    if (!engine_) return {false, {}, "cloud_data_module not initialized"};
    EngineResult r = engine_->subscribe(collectionId, docId);
    return {r.success, r.value, r.error};
}
