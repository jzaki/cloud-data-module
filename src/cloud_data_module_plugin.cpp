#include "cloud_data_module_plugin.h"

#include <array>
#include <nlohmann/json.hpp>

// Generated umbrella from metadata.json#dependencies: gives modules() its
// typed delivery_module / storage_module wrappers. Must be included in the
// .cpp, not the header — see forum-sample-app's use-another-module skill
// ("logos_sdk.h in the .cpp, not the header").
#include "logos_sdk.h"

#include "sync_engine.h"

using json = nlohmann::json;

#ifndef CLOUD_DATA_MODULE_VERSION
#define CLOUD_DATA_MODULE_VERSION "unknown"
#endif

namespace {

// Chunk size passed to storage_module's manual upload/download session
// APIs. v1 snapshots are uploaded/downloaded in a single chunk, so this
// only bounds how large a document's op history can get before
// beginSnapshotUpload()/downloadChunks() would need real multi-chunk
// streaming (not implemented yet — see beginSnapshotUpload).
constexpr int64_t kStorageChunkSize = 65536;

// Timeout handed to delivery_module.storeQuery() for cold-start backfill.
// Bounded deliberately: backfill runs inline in subscribe(), so a store peer
// that never answers must not hang the caller indefinitely.
constexpr int64_t kStoreQueryTimeoutMs = 10000;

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

CloudDataModuleImpl::CloudDataModuleImpl() {}

CloudDataModuleImpl::~CloudDataModuleImpl() {
    if (store_) store_->close();
}

bool CloudDataModuleImpl::init(const std::string& dataDir, const std::string& peerId) {
    if (initialized_) return true;
    dataDir_ = dataDir;
    peerId_ = peerId;
    store_ = std::make_unique<CloudDataStore>(dataDir);
    if (!store_->open()) return false;
    initialized_ = true;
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

bool CloudDataModuleImpl::ensureChannel(const std::string& topic) {
    {
        std::lock_guard<std::mutex> lock(channelsMutex_);
        if (!channelsAvailable_) return false;
        if (channels_.count(topic) != 0) return true;
    }

    // An unknown channel id is not an error for channelExists(), so "false"
    // just means "not open in this node yet" — including after a restart,
    // where the persisted channel state survives and channelCreate()
    // re-opens it rather than starting from scratch.
    bool open = false;
    StdLogosResult exists = modules().delivery_module.channelExists(topic);
    if (exists.success && exists.value.is_string()) {
        open = exists.value.get<std::string>() == "true";
    }

    if (!open) {
        // channelId == contentTopic: see the channels_ comment in the header.
        StdLogosResult created = modules().delivery_module.channelCreate(topic, topic, peerId_);
        if (!created.success) {
            std::lock_guard<std::mutex> lock(channelsMutex_);
            channelsAvailable_ = false;
            return false;
        }
    }

    std::lock_guard<std::mutex> lock(channelsMutex_);
    channels_.insert(topic);
    return true;
}

std::string CloudDataModuleImpl::publish(const std::string& topic,
                                          const std::vector<uint8_t>& payload) {
    StdLogosResult res = ensureChannel(topic)
        ? modules().delivery_module.channelSend(topic, payload)
        : modules().delivery_module.send(topic, payload);
    if (!res.success || !res.value.is_string()) return {};
    return res.value.get<std::string>();
}

void CloudDataModuleImpl::broadcastOp(const std::string& topic,
                                       const std::vector<uint8_t>& payload) {
    const std::string payloadText(payload.begin(), payload.end());
    std::string requestId = publish(topic, payload);
    if (requestId.empty()) {
        // The publish call itself failed, so there is no request id to key
        // the row by and no event will ever resolve it. Park it under a
        // locally generated id anyway: without a row, a failed broadcast
        // would be lost entirely rather than retried by flushOutbox().
        requestId = "local-" + std::to_string(store_->nextPeerCounter(peerId_));
    }
    store_->enqueueOutbox(requestId, topic, payloadText);
}

bool CloudDataModuleImpl::joinTopic(const std::string& topic) {
    if (ensureChannel(topic)) return true;
    return modules().delivery_module.subscribe(topic).success;
}

void CloudDataModuleImpl::flushOutbox() {
    if (!store_) return;

    for (const auto& entry : store_->pendingOutbox()) {
        const std::vector<uint8_t> payload(entry.payload.begin(), entry.payload.end());
        const std::string requestId = publish(entry.contentTopic, payload);
        if (requestId.empty() || requestId == entry.requestId) continue;

        // request_id is the primary key, so a re-issued row moves to the new
        // id rather than leaving a duplicate behind under the old one.
        store_->deleteOutbox(entry.requestId);
        store_->enqueueOutbox(requestId, entry.contentTopic, entry.payload);
    }
}

StdLogosResult CloudDataModuleImpl::setStorePeer(const std::string& peerAddr) {
    std::lock_guard<std::mutex> lock(storePeerMutex_);
    storePeerAddr_ = peerAddr;
    return {true, {}, ""};
}

void CloudDataModuleImpl::backfillFromStore(const std::string& collectionId,
                                             const std::string& docId,
                                             const std::string& topic) {
    std::string peerAddr;
    {
        std::lock_guard<std::mutex> lock(storePeerMutex_);
        peerAddr = storePeerAddr_;
    }
    if (peerAddr.empty()) return;

    // Only useful for a cold start: a peer that already has local history
    // will converge through live ops and the snapshot-pointer path.
    if (store_->get(collectionId, docId).has_value()) return;

    json storeQueryReq;
    storeQueryReq["requestId"] =
        "cloud-data-backfill-" + std::to_string(store_->nextPeerCounter(peerId_));
    storeQueryReq["includeData"] = true;
    storeQueryReq["paginationForward"] = true;
    storeQueryReq["contentTopics"] = json::array({topic});

    StdLogosResult res =
        modules().delivery_module.storeQuery(storeQueryReq.dump(), peerAddr, kStoreQueryTimeoutMs);
    if (!res.success) return; // best-effort: storeQuery is explicitly unstable upstream

    // StoreQueryResponseHex: { "messages": [ { "message": { "payload": base64 } } ] }.
    // The response reaches us either already parsed or as a JSON string,
    // depending on how the generated wrapper surfaces the FFI payload.
    json response = res.value;
    if (response.is_string()) {
        response = json::parse(response.get<std::string>(), nullptr, false);
    }
    if (response.is_discarded() || !response.is_object() || !response.contains("messages")) return;
    const json& messages = response["messages"];
    if (!messages.is_array()) return;

    for (const auto& entry : messages) {
        if (!entry.is_object() || !entry.contains("message")) continue;
        const json& message = entry["message"];
        if (!message.is_object() || !message.contains("payload")) continue;
        if (!message["payload"].is_string()) continue;

        const std::string decoded = base64Decode(message["payload"].get<std::string>());
        handleIncomingOp(std::vector<uint8_t>(decoded.begin(), decoded.end()));
    }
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
            // Snapshot-pointer messages share the same messageReceived event
            // as regular ops; route on topic shape (see sync_engine.h).
            if (contentTopic.find("/snapshot-ptr/proto") != std::string::npos) {
                handleSnapshotPointer(payload);
            } else {
                handleIncomingOp(payload);
            }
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
            // channelId is the content topic (see ensureChannel), so the
            // same topic-shape routing as the subscribe() path applies.
            if (channelId.find("/snapshot-ptr/proto") != std::string::npos) {
                handleSnapshotPointer(payload);
            } else {
                handleIncomingOp(payload);
            }
        });

    // The outbox has always recorded a row per broadcast; these two events
    // are what finally resolve those rows, and what lets flushOutbox() tell
    // a delivered op from one that needs re-sending.
    modules().delivery_module.onChannelMessageSent(
        [this](const std::string& channelId, const std::string& requestId, int64_t timestamp) {
            (void)channelId;
            (void)timestamp;
            if (store_) store_->markOutboxStatus(requestId, "sent");
        });
    modules().delivery_module.onChannelMessageError(
        [this](const std::string& channelId, const std::string& requestId,
               const std::string& error, int64_t timestamp) {
            (void)channelId;
            (void)error;
            (void)timestamp;
            if (store_) store_->markOutboxStatus(requestId, "failed");
        });

    // Same bookkeeping for the send() fallback path. Without these, a row
    // broadcast over send() would sit "pending" forever and flushOutbox()
    // would re-send it on every put().
    modules().delivery_module.onMessageSent(
        [this](const std::string& requestId, const std::string& messageHash, int64_t timestamp) {
            (void)messageHash;
            (void)timestamp;
            if (store_) store_->markOutboxStatus(requestId, "sent");
        });
    modules().delivery_module.onMessageError(
        [this](const std::string& requestId, const std::string& messageHash,
               const std::string& error, int64_t timestamp) {
            (void)messageHash;
            (void)error;
            (void)timestamp;
            if (store_) store_->markOutboxStatus(requestId, "failed");
        });

    modules().storage_module.onStorageUploadProgress(
        [this](const std::string& payload) { onUploadProgress(payload); });
    modules().storage_module.onStorageDownloadProgress(
        [this](const std::string& payload) { onDownloadProgress(payload); });
    modules().storage_module.onStorageDownloadDone(
        [this](const std::string& payload) { onDownloadDone(payload); });
}

StdLogosResult CloudDataModuleImpl::declareSchema(const std::string& collectionId, const std::string& schemaJson) {
    if (!initialized_) return {false, {}, "cloud_data_module not initialized"};

    json obj = json::parse(schemaJson, nullptr, false);
    if (obj.is_discarded() || !obj.is_object()) {
        return {false, {}, "declareSchema(): schemaJson must be a flat JSON object"};
    }

    std::vector<std::pair<std::string, CrdtType>> fields;
    for (auto& [field, typeName] : obj.items()) {
        if (!typeName.is_string()) return {false, {}, "declareSchema(): field type must be a string"};
        const std::string t = typeName.get<std::string>();
        CrdtType type;
        if (t == "lww") type = CrdtType::LwwRegister;
        else if (t == "orset") type = CrdtType::OrSet;
        else if (t == "pncounter") type = CrdtType::PnCounter;
        else return {false, {}, "declareSchema(): unknown type '" + t + "'"};
        fields.emplace_back(field, type);
    }

    store_->declareSchema(collectionId, fields);
    return {true, {}, ""};
}

StdLogosResult CloudDataModuleImpl::put(const std::string& collectionId, const std::string& docId,
                                          const std::string& jsonStr) {
    if (!initialized_) return {false, {}, "cloud_data_module not initialized"};

    // Opportunistic retry of anything still undelivered. Cheap in the normal
    // case (idx_outbox_status, usually no rows) and keeps the outbox moving
    // without this module owning a background thread.
    flushOutbox();

    try {
        json parsed = json::parse(jsonStr, nullptr, false);
        if (parsed.is_discarded() || !parsed.is_object()) {
            return {false, {}, "put(): json must be a flat JSON object"};
        }

        std::vector<CrdtOp> ops;
        {
            std::lock_guard<std::mutex> clockLock(clockMutex_);
            ops = store_->put(collectionId, docId, jsonStr, peerId_, clock_);
        }

        auto materialized = store_->get(collectionId, docId);
        documentChanged(collectionId, docId, materialized.value_or("{}"), "local");

        const std::string topic = sync_engine::contentTopicForDoc(kAppName, kTopicVersion, collectionId, docId);
        for (const auto& op : ops) {
            // A failed broadcast is not fatal to put(): the local write
            // already succeeded, and broadcastOp() parks the op in the outbox
            // either way, so the next flushOutbox() re-issues it.
            broadcastOp(topic, sync_engine::encodeOp(collectionId, op));
        }

        maybeSnapshot(collectionId, docId);
        return {true, {}, ""};
    } catch (const std::exception& e) {
        return {false, {}, std::string("put() failed: ") + e.what()};
    }
}

StdLogosResult CloudDataModuleImpl::get(const std::string& collectionId, const std::string& docId) {
    if (!initialized_) return {false, {}, "cloud_data_module not initialized"};

    auto materialized = store_->get(collectionId, docId);
    if (!materialized) return {false, {}, "document not found"};

    json parsed = json::parse(*materialized, nullptr, false);
    if (parsed.is_discarded()) return {false, {}, "corrupt materialized state"};
    if (parsed.value(CrdtDocument::kDeletedField, false)) {
        return {false, {}, "document was removed"};
    }
    return {true, parsed, ""};
}

StdLogosResult CloudDataModuleImpl::query(const std::string& collectionId, const std::string& filterJson) {
    if (!initialized_) return {false, {}, "cloud_data_module not initialized"};

    try {
        const std::string resultsJson = store_->query(collectionId, filterJson);
        json parsed = json::parse(resultsJson, nullptr, false);
        if (parsed.is_discarded()) return {false, {}, "query(): failed to build result set"};
        return {true, parsed, ""};
    } catch (const std::exception& e) {
        return {false, {}, std::string("query() failed: ") + e.what()};
    }
}

StdLogosResult CloudDataModuleImpl::remove(const std::string& collectionId, const std::string& docId) {
    if (!initialized_) return {false, {}, "cloud_data_module not initialized"};

    // Opportunistic retry of anything still undelivered. Cheap in the normal
    // case (idx_outbox_status, usually no rows) and keeps the outbox moving
    // without this module owning a background thread.
    flushOutbox();

    try {
        CrdtOp op;
        {
            std::lock_guard<std::mutex> clockLock(clockMutex_);
            op = store_->remove(collectionId, docId, peerId_, clock_);
        }

        auto materialized = store_->get(collectionId, docId);
        documentChanged(collectionId, docId, materialized.value_or("{}"), "local");

        const std::string topic = sync_engine::contentTopicForDoc(kAppName, kTopicVersion, collectionId, docId);
        broadcastOp(topic, sync_engine::encodeOp(collectionId, op));

        return {true, {}, ""};
    } catch (const std::exception& e) {
        return {false, {}, std::string("remove() failed: ") + e.what()};
    }
}

StdLogosResult CloudDataModuleImpl::subscribe(const std::string& collectionId, const std::string& docId) {
    if (!initialized_) return {false, {}, "cloud_data_module not initialized"};

    const std::string topic = sync_engine::contentTopicForDoc(kAppName, kTopicVersion, collectionId, docId);
    const std::string ptrTopic = sync_engine::snapshotPointerTopic(kAppName, kTopicVersion, collectionId);

    store_->recordSubscription(topic, docId);

    if (!joinTopic(topic)) return {false, {}, "failed to join the document's topic"};
    if (!joinTopic(ptrTopic)) return {false, {}, "failed to join the collection's snapshot-pointer topic"};

    // Cold-start history replay, if a store peer has been configured. Runs
    // after the join so no op published between the two is missed.
    backfillFromStore(collectionId, docId, topic);

    flushOutbox();
    return {true, {}, ""};
}

void CloudDataModuleImpl::handleIncomingOp(const std::vector<uint8_t>& payload) {
    std::string collectionId;
    CrdtOp op;
    if (!sync_engine::decodeOp(payload, collectionId, op)) return;

    ApplyResult result;
    {
        std::lock_guard<std::mutex> clockLock(clockMutex_);
        result = store_->applyRemoteOp(collectionId, op, clock_);
    }
    if (!result.changed) return;

    documentChanged(collectionId, op.docId, result.materializedJson, "remote");
    maybeSnapshot(collectionId, op.docId);
}

void CloudDataModuleImpl::handleSnapshotPointer(const std::vector<uint8_t>& payload) {
    const std::string text(payload.begin(), payload.end());
    json obj = json::parse(text, nullptr, false);
    if (obj.is_discarded() || !obj.is_object()) return;
    if (!obj.contains("collectionId") || !obj.contains("docId") || !obj.contains("cid")) return;
    if (!obj["collectionId"].is_string() || !obj["docId"].is_string() || !obj["cid"].is_string()) return;

    const std::string collectionId = obj["collectionId"].get<std::string>();
    const std::string docId = obj["docId"].get<std::string>();
    const std::string cid = obj["cid"].get<std::string>();

    // Skip the fetch if we already have local state for this doc — the
    // pointer is only useful for bootstrapping a peer with no history yet.
    if (store_->get(collectionId, docId).has_value()) return;

    StdLogosResult dl = modules().storage_module.downloadChunks(cid, false, kStorageChunkSize);
    if (!dl.success) return;

    const std::string sessionId = dl.value.get<std::string>();
    std::lock_guard<std::mutex> lock(pendingSessionsMutex_);
    pendingDownloads_[sessionId] = {collectionId, docId};
    downloadBuffers_[sessionId] = "";
}

void CloudDataModuleImpl::maybeSnapshot(const std::string& collectionId, const std::string& docId) {
    const std::string key = collectionId + "\x1f" + docId;
    bool due = false;
    {
        std::lock_guard<std::mutex> lock(snapshotOpCountMutex_);
        int& count = snapshotOpCount_[key];
        count++;
        if (count >= kSnapshotOpThreshold) {
            count = 0;
            due = true;
        }
    }
    if (due) beginSnapshotUpload(collectionId, docId);
}

void CloudDataModuleImpl::beginSnapshotUpload(const std::string& collectionId, const std::string& docId) {
    // The snapshot is the doc's full op history (not just the flattened
    // materialized_json) so a bootstrapping peer replays it through
    // applyRemoteOp() exactly like a normal sync op — preserving CRDT
    // provenance (HLC/peerId/OR-Set tombstones) rather than trusting a
    // flattened view. See PLAN.md "Durability / bootstrap bridge".
    auto ops = store_->opsForDoc(collectionId, docId);
    if (ops.empty()) return;

    json arr = json::array();
    for (const auto& op : ops) {
        auto bytes = sync_engine::encodeOp(collectionId, op);
        arr.push_back(json::parse(std::string(bytes.begin(), bytes.end())));
    }
    const std::string snapshotJson = arr.dump();

    const std::string filename = collectionId + "-" + docId + ".snapshot.json";
    StdLogosResult initRes = modules().storage_module.uploadInit(filename, kStorageChunkSize);
    if (!initRes.success) return;
    const std::string sessionId = initRes.value.get<std::string>();

    {
        std::lock_guard<std::mutex> lock(pendingSessionsMutex_);
        pendingUploads_[sessionId] = {collectionId, docId};
    }

    // v1 uploads the whole snapshot as a single chunk; a document whose op
    // history grows past what one uploadChunk() call can carry would need
    // real multi-chunk streaming, not implemented yet.
    StdLogosResult chunkRes = modules().storage_module.uploadChunk(sessionId, snapshotJson);
    if (!chunkRes.success) {
        std::lock_guard<std::mutex> lock(pendingSessionsMutex_);
        pendingUploads_.erase(sessionId);
        return;
    }
    // Completion (and the uploadFinalize() call) happens in onUploadProgress().
}

void CloudDataModuleImpl::onUploadProgress(const std::string& payload) {
    json obj = json::parse(payload, nullptr, false);
    if (obj.is_discarded() || !obj.is_object()) return;
    const std::string sessionId = obj.value("sessionId", std::string());
    if (sessionId.empty()) return;

    // storage_module v2.1.x reports failures through this callback where
    // earlier versions could stay silent, so a failed upload has to release
    // its pending-session entry rather than leaking one per failure.
    if (!obj.value("success", false)) {
        std::lock_guard<std::mutex> lock(pendingSessionsMutex_);
        pendingUploads_.erase(sessionId);
        return;
    }

    std::string collectionId, docId;
    {
        std::lock_guard<std::mutex> lock(pendingSessionsMutex_);
        auto it = pendingUploads_.find(sessionId);
        if (it == pendingUploads_.end()) return; // not one of ours
        collectionId = it->second.first;
        docId = it->second.second;
        pendingUploads_.erase(it);
    }

    StdLogosResult finalizeRes = modules().storage_module.uploadFinalize(sessionId);
    if (!finalizeRes.success) return;
    const std::string cid = finalizeRes.value.get<std::string>();

    json ptr;
    ptr["collectionId"] = collectionId;
    ptr["docId"] = docId;
    ptr["cid"] = cid;
    const std::string ptrText = ptr.dump();
    const std::vector<uint8_t> ptrBytes(ptrText.begin(), ptrText.end());

    // Must go out the same way subscribe() joined this topic: a peer that
    // joined the pointer topic as a channel would never see a plain send().
    // Not outbox-tracked — a snapshot pointer is regenerable control traffic,
    // not an op whose loss would cost data.
    const std::string ptrTopic = sync_engine::snapshotPointerTopic(kAppName, kTopicVersion, collectionId);
    publish(ptrTopic, ptrBytes);
}

void CloudDataModuleImpl::onDownloadProgress(const std::string& payload) {
    json obj = json::parse(payload, nullptr, false);
    if (obj.is_discarded() || !obj.is_object()) return;
    if (!obj.value("success", false)) return;
    const std::string sessionId = obj.value("sessionId", std::string());
    if (sessionId.empty() || !obj.contains("chunk")) return;

    std::lock_guard<std::mutex> lock(pendingSessionsMutex_);
    auto it = downloadBuffers_.find(sessionId);
    if (it == downloadBuffers_.end()) return; // not one of ours (e.g. an app-driven download)
    it->second += base64Decode(obj["chunk"].get<std::string>());
}

void CloudDataModuleImpl::onDownloadDone(const std::string& payload) {
    json obj = json::parse(payload, nullptr, false);
    if (obj.is_discarded() || !obj.is_object()) return;
    const std::string sessionId = obj.value("sessionId", std::string());
    if (sessionId.empty()) return;

    std::string collectionId, snapshotBytes;
    {
        std::lock_guard<std::mutex> lock(pendingSessionsMutex_);
        auto pendingIt = pendingDownloads_.find(sessionId);
        auto bufIt = downloadBuffers_.find(sessionId);
        if (pendingIt == pendingDownloads_.end() || bufIt == downloadBuffers_.end()) return;
        collectionId = pendingIt->second.first;
        snapshotBytes = bufIt->second;
        pendingDownloads_.erase(pendingIt);
        downloadBuffers_.erase(bufIt);
    }

    if (!obj.value("success", false)) return;
    applySnapshotOps(collectionId, snapshotBytes);
}

void CloudDataModuleImpl::applySnapshotOps(const std::string& collectionId, const std::string& snapshotJson) {
    json arr = json::parse(snapshotJson, nullptr, false);
    if (arr.is_discarded() || !arr.is_array()) return;

    for (const auto& opJson : arr) {
        const std::string dumped = opJson.dump();
        const std::vector<uint8_t> bytes(dumped.begin(), dumped.end());
        std::string decodedCollectionId;
        CrdtOp op;
        if (!sync_engine::decodeOp(bytes, decodedCollectionId, op)) continue;

        ApplyResult result;
        {
            std::lock_guard<std::mutex> clockLock(clockMutex_);
            result = store_->applyRemoteOp(collectionId, op, clock_);
        }
        if (result.changed) {
            documentChanged(collectionId, op.docId, result.materializedJson, "remote");
        }
    }
}
