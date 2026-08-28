#pragma once

#include "cloud_data_core/blob_store.h"
#include "cloud_data_core/transport.h"

#include <string>
#include <vector>

namespace cloud_data_core::test {

struct SentMessage {
    std::string topic;
    std::vector<uint8_t> payload;
};

/// In-memory Transport recording every call, for engine-level tests that
/// need no real delivery_module. Every call succeeds by default; flip
/// sendSucceeds/subscribeSucceeds to exercise failure paths.
class FakeTransport : public Transport {
public:
    std::vector<SentMessage> sent;
    std::vector<std::string> subscribed;
    std::vector<std::string> unsubscribed;

    bool sendSucceeds = true;
    bool subscribeSucceeds = true;

    TransportSendResult send(const std::string& contentTopic, const std::vector<uint8_t>& payload) override {
        sent.push_back({contentTopic, payload});
        if (!sendSucceeds) return {false, "", "send failed"};
        return {true, "req-" + std::to_string(++requestCounter_), ""};
    }
    TransportResult subscribe(const std::string& contentTopic) override {
        subscribed.push_back(contentTopic);
        if (!subscribeSucceeds) return {false, "subscribe failed"};
        return {true, ""};
    }
    TransportResult unsubscribe(const std::string& contentTopic) override {
        unsubscribed.push_back(contentTopic);
        return {true, ""};
    }

private:
    int requestCounter_ = 0;
};

/// In-memory BlobStore recording every call. Session ids are deterministic
/// ("session-1", "session-2", ...; download sessions "dlsession-1", ...) so
/// tests can predict them without inspecting engine-private state.
class FakeBlobStore : public BlobStore {
public:
    struct UploadInitCall { std::string filename; int64_t chunkSize; };
    struct UploadChunkCall { std::string sessionId; std::string chunk; };
    struct DownloadChunksCall { std::string cid; bool local; int64_t chunkSize; };

    std::vector<UploadInitCall> uploadInits;
    std::vector<UploadChunkCall> uploadChunks;
    std::vector<std::string> uploadFinalizes;
    std::vector<DownloadChunksCall> downloadChunksCalls;

    bool uploadInitSucceeds = true;
    bool uploadChunkSucceeds = true;
    bool uploadFinalizeSucceeds = true;
    bool downloadChunksSucceeds = true;
    std::string nextCid = "cid-1";

    BlobOpResult uploadInit(const std::string& filename, int64_t chunkSize) override {
        uploadInits.push_back({filename, chunkSize});
        if (!uploadInitSucceeds) return {false, "", "uploadInit failed"};
        return {true, "session-" + std::to_string(++sessionCounter_), ""};
    }
    BlobOpResult uploadChunk(const std::string& sessionId, const std::string& chunk) override {
        uploadChunks.push_back({sessionId, chunk});
        if (!uploadChunkSucceeds) return {false, "", "uploadChunk failed"};
        return {true, sessionId, ""};
    }
    BlobOpResult uploadFinalize(const std::string& sessionId) override {
        uploadFinalizes.push_back(sessionId);
        if (!uploadFinalizeSucceeds) return {false, "", "uploadFinalize failed"};
        return {true, nextCid, ""};
    }
    BlobOpResult downloadChunks(const std::string& cid, bool local, int64_t chunkSize) override {
        downloadChunksCalls.push_back({cid, local, chunkSize});
        if (!downloadChunksSucceeds) return {false, "", "downloadChunks failed"};
        return {true, "dlsession-" + std::to_string(++sessionCounter_), ""};
    }

private:
    int sessionCounter_ = 0;
};

} // namespace cloud_data_core::test
