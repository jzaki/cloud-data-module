#include "cloud_data_module_plugin.h"

// Generated umbrella from metadata.json#dependencies: gives modules() its
// typed delivery_module / storage_module wrappers. Must be included in the
// .cpp, not the header — see forum-sample-app's use-another-module skill
// ("logos_sdk.h in the .cpp, not the header").
#include "logos_sdk.h"

using namespace cloud_data_core;

#ifndef CLOUD_DATA_MODULE_VERSION
#define CLOUD_DATA_MODULE_VERSION "unknown"
#endif

CloudDataModuleImpl::CloudDataModuleImpl() : transport_(*this), blobStore_(*this) {}

CloudDataModuleImpl::~CloudDataModuleImpl() = default;

bool CloudDataModuleImpl::init(const std::string& dataDir, const std::string& peerId) {
    if (engine_) return true;

    EngineConfig config;
    config.appName = kAppName;
    config.topicVersion = kTopicVersion;
    config.snapshotOpThreshold = kSnapshotOpThreshold;
    config.storageChunkSize = kStorageChunkSize;
    config.storeQueryTimeoutMs = kStoreQueryTimeoutMs;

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
    // Layered ("wrapper-less") createNode config: every key here is one the
    // layered parser consumes, so delivery routes it through
    // messagingOverrides and applies the structured defaults — ephemeral p2p
    // ports, plus the host's per-instance localStoragePath.
    //
    // Adding any bare WakuNodeConf key (logLevel, tcpPort, relay, ...) at the
    // top level would flip delivery's isFlatShape() check and reclassify this
    // as the legacy flat shape, which loses both of those defaults: since
    // logos-delivery-module#79 the module no longer zeroes listening ports on
    // the flat path, so a flat config binds upstream's fixed defaults
    // (tcp 60000) and side-by-side instances collide. Tuning keys belong
    // inside messagingOverrides/channelsOverrides/kernelConf instead.
    //
    // No preset, so this node joins no network: sync is best-effort and the
    // host owns real node lifecycle (see README.md "Node lifecycle").
    StdLogosResult createRes = modules().delivery_module.createNode(R"({"mode":"Edge"})");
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
    // Every handler below can fire before init() has built the engine (the
    // framework readies the context independently of the app's init() call),
    // hence the engine_ guard on each.
    modules().delivery_module.onMessageReceived(
        [this](const std::string& messageHash, const std::string& contentTopic,
               const std::vector<uint8_t>& payload, int64_t timestamp) {
            (void)messageHash;
            (void)timestamp;
            // Snapshot-pointer messages share the same messageReceived event
            // as regular ops; the engine routes on topic shape.
            if (engine_) engine_->handleIncomingMessage(contentTopic, payload);
        });

    // Registered alongside — not instead of — onMessageReceived: the module
    // uses channels when the node supports them and plain send()/subscribe()
    // otherwise, and a host-owned node can be either. Both handlers are
    // idempotent by opId (see store_->applyRemoteOp), so an op that somehow
    // arrives on both paths merges once and is dropped the second time.
    modules().delivery_module.onChannelMessageReceived(
        [this](const std::string& channelId, const std::string& senderId,
               const std::vector<uint8_t>& payload, int64_t timestamp) {
            (void)senderId;
            (void)timestamp;
            // channelId is the content topic (see CloudDataEngine's
            // ensureChannel), so the same topic-shape routing applies.
            if (engine_) engine_->handleIncomingMessage(channelId, payload);
        });

    // The outbox has always recorded a row per broadcast; these two events
    // are what finally resolve those rows, and what lets the engine's outbox
    // flush tell a delivered op from one that needs re-sending.
    modules().delivery_module.onChannelMessageSent(
        [this](const std::string& channelId, const std::string& requestId, int64_t timestamp) {
            (void)channelId;
            (void)timestamp;
            if (engine_) engine_->onOutboxResolved(requestId, true);
        });
    modules().delivery_module.onChannelMessageError(
        [this](const std::string& channelId, const std::string& requestId,
               const std::string& error, int64_t timestamp) {
            (void)channelId;
            (void)error;
            (void)timestamp;
            if (engine_) engine_->onOutboxResolved(requestId, false);
        });

    // Same bookkeeping for the send() fallback path. Without these, a row
    // broadcast over send() would sit "pending" forever and the outbox flush
    // would re-send it on every put().
    modules().delivery_module.onMessageSent(
        [this](const std::string& requestId, const std::string& messageHash, int64_t timestamp) {
            (void)messageHash;
            (void)timestamp;
            if (engine_) engine_->onOutboxResolved(requestId, true);
        });
    modules().delivery_module.onMessageError(
        [this](const std::string& requestId, const std::string& messageHash,
               const std::string& error, int64_t timestamp) {
            (void)messageHash;
            (void)error;
            (void)timestamp;
            if (engine_) engine_->onOutboxResolved(requestId, false);
        });

    // The blob-store adapter owns storage_module's wire format, so what
    // reaches the engine is already a parsed (success, sessionId, bytes).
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

// --- Public API: EngineResult -> StdLogosResult translation -----------------

StdLogosResult CloudDataModuleImpl::declareSchema(const std::string& collectionId,
                                                    const std::string& schemaJson) {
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

StdLogosResult CloudDataModuleImpl::setStorePeer(const std::string& peerAddr) {
    if (!engine_) return {false, {}, "cloud_data_module not initialized"};
    EngineResult r = engine_->setStorePeer(peerAddr);
    return {r.success, r.value, r.error};
}
