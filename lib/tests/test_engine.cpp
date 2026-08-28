#include <logos_test.h>
#include "cloud_data_core/engine.h"
#include "cloud_data_core/sync_engine.h"
#include "fakes.h"

#include <cstdlib>
#include <nlohmann/json.hpp>

using json = nlohmann::json;
using namespace cloud_data_core;
using namespace cloud_data_core::test;

namespace {

std::string makeTempDir() {
    char tmpl[] = "/tmp/cloud_data_engine_test_XXXXXX";
    char* dir = mkdtemp(tmpl);
    return std::string(dir ? dir : "/tmp/cloud_data_engine_test_fallback");
}

EngineConfig testConfig(int snapshotOpThreshold = 50) {
    EngineConfig cfg;
    cfg.appName = "app";
    cfg.topicVersion = 1;
    cfg.snapshotOpThreshold = snapshotOpThreshold;
    cfg.storageChunkSize = 65536;
    return cfg;
}

struct RecordedChange {
    std::string collectionId;
    std::string docId;
    std::string json;
    std::string origin;
};

} // namespace

LOGOS_TEST(put_broadcasts_op_via_transport_and_fires_document_changed) {
    FakeTransport transport;
    FakeBlobStore blobStore;
    CloudDataEngine engine(makeTempDir(), "peerA", testConfig(), transport, blobStore);
    LOGOS_ASSERT_TRUE(engine.open());

    std::vector<RecordedChange> changes;
    engine.setOnDocumentChanged([&](const std::string& c, const std::string& d, const std::string& j, const std::string& o) {
        changes.push_back({c, d, j, o});
    });

    EngineResult result = engine.put("notes", "doc1", "{\"title\":\"Hello\"}");
    LOGOS_ASSERT_TRUE(result.success);

    LOGOS_ASSERT_EQ(transport.sent.size(), static_cast<size_t>(1));
    LOGOS_ASSERT_EQ(changes.size(), static_cast<size_t>(1));
    LOGOS_ASSERT_EQ(changes[0].origin, std::string("local"));
}

LOGOS_TEST(remove_broadcasts_tombstone_op) {
    FakeTransport transport;
    FakeBlobStore blobStore;
    CloudDataEngine engine(makeTempDir(), "peerA", testConfig(), transport, blobStore);
    LOGOS_ASSERT_TRUE(engine.open());

    engine.put("notes", "doc1", "{\"title\":\"Hello\"}");
    transport.sent.clear();

    EngineResult result = engine.remove("notes", "doc1");
    LOGOS_ASSERT_TRUE(result.success);
    LOGOS_ASSERT_EQ(transport.sent.size(), static_cast<size_t>(1));

    EngineResult getResult = engine.get("notes", "doc1");
    LOGOS_ASSERT_FALSE(getResult.success);
}

LOGOS_TEST(put_rejects_non_object_json) {
    FakeTransport transport;
    FakeBlobStore blobStore;
    CloudDataEngine engine(makeTempDir(), "peerA", testConfig(), transport, blobStore);
    LOGOS_ASSERT_TRUE(engine.open());

    EngineResult result = engine.put("notes", "doc1", "[1,2,3]");
    LOGOS_ASSERT_FALSE(result.success);
}

LOGOS_TEST(get_reports_document_not_found_for_a_removed_document) {
    FakeTransport transport;
    FakeBlobStore blobStore;
    CloudDataEngine engine(makeTempDir(), "peerA", testConfig(), transport, blobStore);
    LOGOS_ASSERT_TRUE(engine.open());

    engine.put("notes", "doc1", "{\"title\":\"Hello\"}");
    engine.remove("notes", "doc1");

    EngineResult result = engine.get("notes", "doc1");
    LOGOS_ASSERT_FALSE(result.success);
}

LOGOS_TEST(handle_incoming_message_routes_regular_op_to_apply_and_fires_remote_event) {
    // Build a remote op the way another peer's engine would broadcast it:
    // a plain CloudDataStore + HybridLogicalClock, independent of the
    // engine under test.
    CloudDataStore remoteStore(makeTempDir());
    LOGOS_ASSERT_TRUE(remoteStore.open());
    HybridLogicalClock remoteClock;
    auto ops = remoteStore.put("notes", "doc1", "{\"title\":\"FromRemote\"}", "peerB", remoteClock);
    LOGOS_ASSERT_EQ(ops.size(), static_cast<size_t>(1));
    auto payload = sync_engine::encodeOp("notes", ops[0]);

    FakeTransport transport;
    FakeBlobStore blobStore;
    CloudDataEngine engine(makeTempDir(), "peerA", testConfig(), transport, blobStore);
    LOGOS_ASSERT_TRUE(engine.open());

    std::vector<RecordedChange> changes;
    engine.setOnDocumentChanged([&](const std::string& c, const std::string& d, const std::string& j, const std::string& o) {
        changes.push_back({c, d, j, o});
    });

    const std::string topic = sync_engine::contentTopicForDoc("app", 1, "notes", "doc1");
    engine.handleIncomingMessage(topic, payload);

    LOGOS_ASSERT_EQ(changes.size(), static_cast<size_t>(1));
    LOGOS_ASSERT_EQ(changes[0].origin, std::string("remote"));

    EngineResult result = engine.get("notes", "doc1");
    LOGOS_ASSERT_TRUE(result.success);
    LOGOS_ASSERT_EQ(result.value["title"].get<std::string>(), std::string("FromRemote"));
}

LOGOS_TEST(handle_incoming_message_routes_snapshot_pointer_topic_separately) {
    FakeTransport transport;
    FakeBlobStore blobStore;
    CloudDataEngine engine(makeTempDir(), "peerA", testConfig(), transport, blobStore);
    LOGOS_ASSERT_TRUE(engine.open());

    json ptr;
    ptr["collectionId"] = "notes";
    ptr["docId"] = "doc1";
    ptr["cid"] = "some-cid";
    const std::string ptrText = ptr.dump();
    const std::vector<uint8_t> ptrBytes(ptrText.begin(), ptrText.end());

    const std::string ptrTopic = sync_engine::snapshotPointerTopic("app", 1, "notes");
    engine.handleIncomingMessage(ptrTopic, ptrBytes);

    // Routed to handleSnapshotPointer, not handleIncomingOp: it attempted a
    // blob download (since "doc1" isn't known locally), not a (failed)
    // CrdtOp decode.
    LOGOS_ASSERT_EQ(blobStore.downloadChunksCalls.size(), static_cast<size_t>(1));
    LOGOS_ASSERT_EQ(blobStore.downloadChunksCalls[0].cid, std::string("some-cid"));
}

LOGOS_TEST(maybe_snapshot_triggers_upload_after_op_threshold) {
    FakeTransport transport;
    FakeBlobStore blobStore;
    CloudDataEngine engine(makeTempDir(), "peerA", testConfig(/*snapshotOpThreshold=*/2), transport, blobStore);
    LOGOS_ASSERT_TRUE(engine.open());

    engine.put("notes", "doc1", "{\"title\":\"one\"}");
    LOGOS_ASSERT_EQ(blobStore.uploadInits.size(), static_cast<size_t>(0));

    engine.put("notes", "doc1", "{\"title\":\"two\"}");
    LOGOS_ASSERT_EQ(blobStore.uploadInits.size(), static_cast<size_t>(1));
    LOGOS_ASSERT_EQ(blobStore.uploadChunks.size(), static_cast<size_t>(1));
}

LOGOS_TEST(on_blob_upload_progress_success_finalizes_and_broadcasts_pointer) {
    FakeTransport transport;
    FakeBlobStore blobStore;
    CloudDataEngine engine(makeTempDir(), "peerA", testConfig(/*snapshotOpThreshold=*/1), transport, blobStore);
    LOGOS_ASSERT_TRUE(engine.open());

    engine.put("notes", "doc1", "{\"title\":\"one\"}"); // threshold=1, triggers snapshot upload immediately
    LOGOS_ASSERT_EQ(blobStore.uploadInits.size(), static_cast<size_t>(1));

    transport.sent.clear();
    engine.onBlobUploadProgress(true, "session-1");

    LOGOS_ASSERT_EQ(blobStore.uploadFinalizes.size(), static_cast<size_t>(1));
    LOGOS_ASSERT_EQ(blobStore.uploadFinalizes[0], std::string("session-1"));
    LOGOS_ASSERT_EQ(transport.sent.size(), static_cast<size_t>(1));

    json ptr = json::parse(std::string(transport.sent[0].payload.begin(), transport.sent[0].payload.end()));
    LOGOS_ASSERT_EQ(ptr["collectionId"].get<std::string>(), std::string("notes"));
    LOGOS_ASSERT_EQ(ptr["docId"].get<std::string>(), std::string("doc1"));
    LOGOS_ASSERT_EQ(ptr["cid"].get<std::string>(), std::string("cid-1"));
}

LOGOS_TEST(on_blob_upload_progress_ignores_unknown_session_id) {
    FakeTransport transport;
    FakeBlobStore blobStore;
    CloudDataEngine engine(makeTempDir(), "peerA", testConfig(), transport, blobStore);
    LOGOS_ASSERT_TRUE(engine.open());

    engine.onBlobUploadProgress(true, "no-such-session");
    LOGOS_ASSERT_EQ(blobStore.uploadFinalizes.size(), static_cast<size_t>(0));
}

LOGOS_TEST(handle_snapshot_pointer_skips_fetch_when_local_state_already_exists) {
    FakeTransport transport;
    FakeBlobStore blobStore;
    CloudDataEngine engine(makeTempDir(), "peerA", testConfig(), transport, blobStore);
    LOGOS_ASSERT_TRUE(engine.open());

    engine.put("notes", "doc1", "{\"title\":\"local\"}");

    json ptr;
    ptr["collectionId"] = "notes";
    ptr["docId"] = "doc1";
    ptr["cid"] = "some-cid";
    const std::string ptrText = ptr.dump();
    const std::vector<uint8_t> ptrBytes(ptrText.begin(), ptrText.end());
    const std::string ptrTopic = sync_engine::snapshotPointerTopic("app", 1, "notes");

    engine.handleIncomingMessage(ptrTopic, ptrBytes);
    LOGOS_ASSERT_EQ(blobStore.downloadChunksCalls.size(), static_cast<size_t>(0));
}

LOGOS_TEST(handle_snapshot_pointer_starts_download_when_no_local_state) {
    FakeTransport transport;
    FakeBlobStore blobStore;
    CloudDataEngine engine(makeTempDir(), "peerA", testConfig(), transport, blobStore);
    LOGOS_ASSERT_TRUE(engine.open());

    json ptr;
    ptr["collectionId"] = "notes";
    ptr["docId"] = "doc1";
    ptr["cid"] = "some-cid";
    const std::string ptrText = ptr.dump();
    const std::vector<uint8_t> ptrBytes(ptrText.begin(), ptrText.end());
    const std::string ptrTopic = sync_engine::snapshotPointerTopic("app", 1, "notes");

    engine.handleIncomingMessage(ptrTopic, ptrBytes);
    LOGOS_ASSERT_EQ(blobStore.downloadChunksCalls.size(), static_cast<size_t>(1));
    LOGOS_ASSERT_EQ(blobStore.downloadChunksCalls[0].cid, std::string("some-cid"));
}

LOGOS_TEST(on_blob_download_progress_buffers_chunks_across_multiple_calls_and_apply_reassembles_them) {
    // One op, split into two chunks on the way in — verifies
    // onBlobDownloadProgress concatenates rather than overwrites.
    CloudDataStore sourceStore(makeTempDir());
    LOGOS_ASSERT_TRUE(sourceStore.open());
    HybridLogicalClock sourceClock;
    auto ops = sourceStore.put("notes", "doc1", "{\"title\":\"Snapshot\"}", "peerB", sourceClock);
    LOGOS_ASSERT_EQ(ops.size(), static_cast<size_t>(1));
    auto encoded = sync_engine::encodeOp("notes", ops[0]);
    json arr = json::array();
    arr.push_back(json::parse(std::string(encoded.begin(), encoded.end())));
    const std::string snapshotJson = arr.dump();
    const size_t mid = snapshotJson.size() / 2;
    const std::vector<uint8_t> chunk1(snapshotJson.begin(), snapshotJson.begin() + mid);
    const std::vector<uint8_t> chunk2(snapshotJson.begin() + mid, snapshotJson.end());

    FakeTransport transport;
    FakeBlobStore blobStore;
    CloudDataEngine engine(makeTempDir(), "peerA", testConfig(), transport, blobStore);
    LOGOS_ASSERT_TRUE(engine.open());

    json ptr;
    ptr["collectionId"] = "notes";
    ptr["docId"] = "doc1";
    ptr["cid"] = "some-cid";
    const std::string ptrText = ptr.dump();
    engine.handleIncomingMessage(sync_engine::snapshotPointerTopic("app", 1, "notes"),
                                  std::vector<uint8_t>(ptrText.begin(), ptrText.end()));
    LOGOS_ASSERT_EQ(blobStore.downloadChunksCalls.size(), static_cast<size_t>(1));

    engine.onBlobDownloadProgress(true, "dlsession-1", chunk1);
    engine.onBlobDownloadProgress(true, "dlsession-1", chunk2);
    engine.onBlobDownloadDone(true, "dlsession-1");

    EngineResult result = engine.get("notes", "doc1");
    LOGOS_ASSERT_TRUE(result.success);
    LOGOS_ASSERT_EQ(result.value["title"].get<std::string>(), std::string("Snapshot"));
}

LOGOS_TEST(on_blob_download_done_applies_snapshot_ops_and_fires_document_changed_per_op) {
    CloudDataStore sourceStore(makeTempDir());
    LOGOS_ASSERT_TRUE(sourceStore.open());
    HybridLogicalClock sourceClock;
    auto op1 = sourceStore.put("notes", "doc1", "{\"title\":\"First\"}", "peerB", sourceClock);
    auto op2 = sourceStore.put("notes", "doc1", "{\"body\":\"Second\"}", "peerB", sourceClock);
    LOGOS_ASSERT_EQ(op1.size(), static_cast<size_t>(1));
    LOGOS_ASSERT_EQ(op2.size(), static_cast<size_t>(1));

    json arr = json::array();
    auto bytes1 = sync_engine::encodeOp("notes", op1[0]);
    auto bytes2 = sync_engine::encodeOp("notes", op2[0]);
    arr.push_back(json::parse(std::string(bytes1.begin(), bytes1.end())));
    arr.push_back(json::parse(std::string(bytes2.begin(), bytes2.end())));
    const std::string snapshotJson = arr.dump();
    const std::vector<uint8_t> snapshotBytes(snapshotJson.begin(), snapshotJson.end());

    FakeTransport transport;
    FakeBlobStore blobStore;
    CloudDataEngine engine(makeTempDir(), "peerA", testConfig(), transport, blobStore);
    LOGOS_ASSERT_TRUE(engine.open());

    std::vector<RecordedChange> changes;
    engine.setOnDocumentChanged([&](const std::string& c, const std::string& d, const std::string& j, const std::string& o) {
        changes.push_back({c, d, j, o});
    });

    json ptr;
    ptr["collectionId"] = "notes";
    ptr["docId"] = "doc1";
    ptr["cid"] = "some-cid";
    const std::string ptrText = ptr.dump();
    engine.handleIncomingMessage(sync_engine::snapshotPointerTopic("app", 1, "notes"),
                                  std::vector<uint8_t>(ptrText.begin(), ptrText.end()));

    engine.onBlobDownloadProgress(true, "dlsession-1", snapshotBytes);
    engine.onBlobDownloadDone(true, "dlsession-1");

    LOGOS_ASSERT_EQ(changes.size(), static_cast<size_t>(2));
    LOGOS_ASSERT_EQ(changes[0].origin, std::string("remote"));

    EngineResult result = engine.get("notes", "doc1");
    LOGOS_ASSERT_TRUE(result.success);
    LOGOS_ASSERT_EQ(result.value["title"].get<std::string>(), std::string("First"));
    LOGOS_ASSERT_EQ(result.value["body"].get<std::string>(), std::string("Second"));
}

LOGOS_TEST(on_blob_download_done_failure_discards_buffer_without_applying) {
    FakeTransport transport;
    FakeBlobStore blobStore;
    CloudDataEngine engine(makeTempDir(), "peerA", testConfig(), transport, blobStore);
    LOGOS_ASSERT_TRUE(engine.open());

    std::vector<RecordedChange> changes;
    engine.setOnDocumentChanged([&](const std::string& c, const std::string& d, const std::string& j, const std::string& o) {
        changes.push_back({c, d, j, o});
    });

    json ptr;
    ptr["collectionId"] = "notes";
    ptr["docId"] = "doc1";
    ptr["cid"] = "some-cid";
    const std::string ptrText = ptr.dump();
    engine.handleIncomingMessage(sync_engine::snapshotPointerTopic("app", 1, "notes"),
                                  std::vector<uint8_t>(ptrText.begin(), ptrText.end()));

    const std::string garbage = "not valid json";
    engine.onBlobDownloadProgress(true, "dlsession-1", std::vector<uint8_t>(garbage.begin(), garbage.end()));
    engine.onBlobDownloadDone(false, "dlsession-1"); // failure: must NOT attempt to apply

    LOGOS_ASSERT_EQ(changes.size(), static_cast<size_t>(0));
    EngineResult result = engine.get("notes", "doc1");
    LOGOS_ASSERT_FALSE(result.success);
}
