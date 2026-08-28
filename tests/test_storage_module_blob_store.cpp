// Adapter-forwarding correctness for StorageModuleBlobStore, plus direct
// tests of its static wire-format parsers (no LogosTestContext needed for
// those — they're pure functions). Orchestration logic (snapshot policy,
// session bookkeeping) is covered at the engine level
// (lib/tests/test_engine.cpp) with FakeBlobStore.

#include <logos_test.h>
#include "../src/cloud_data_module_plugin.h"
#include "../src/storage_module_blob_store.h"

#include <nlohmann/json.hpp>

using json = nlohmann::json;

LOGOS_TEST(upload_init_forwards_and_returns_session_id) {
    auto t = LogosTestContext("cloud_data_module");
    t.mockModule("storage_module", "uploadInit").returns(std::string("session-1"));

    CloudDataModuleImpl impl;
    t.init(&impl);
    StorageModuleBlobStore blobStore(impl);

    auto result = blobStore.uploadInit("doc1.snapshot.json", 65536);
    LOGOS_ASSERT_TRUE(result.success);
    LOGOS_ASSERT_EQ(result.value, std::string("session-1"));
    LOGOS_ASSERT(t.moduleCalled("storage_module", "uploadInit"));
}

LOGOS_TEST(upload_chunk_forwards_to_storage_module) {
    auto t = LogosTestContext("cloud_data_module");
    t.mockModule("storage_module", "uploadChunk").returns(true);

    CloudDataModuleImpl impl;
    t.init(&impl);
    StorageModuleBlobStore blobStore(impl);

    auto result = blobStore.uploadChunk("session-1", "{}");
    LOGOS_ASSERT_TRUE(result.success);
    LOGOS_ASSERT(t.moduleCalled("storage_module", "uploadChunk"));
}

LOGOS_TEST(upload_finalize_forwards_and_returns_cid) {
    auto t = LogosTestContext("cloud_data_module");
    t.mockModule("storage_module", "uploadFinalize").returns(std::string("cid-1"));

    CloudDataModuleImpl impl;
    t.init(&impl);
    StorageModuleBlobStore blobStore(impl);

    auto result = blobStore.uploadFinalize("session-1");
    LOGOS_ASSERT_TRUE(result.success);
    LOGOS_ASSERT_EQ(result.value, std::string("cid-1"));
    LOGOS_ASSERT(t.moduleCalled("storage_module", "uploadFinalize"));
}

LOGOS_TEST(download_chunks_forwards_and_returns_session_id) {
    auto t = LogosTestContext("cloud_data_module");
    t.mockModule("storage_module", "downloadChunks").returns(std::string("cid-1"));

    CloudDataModuleImpl impl;
    t.init(&impl);
    StorageModuleBlobStore blobStore(impl);

    auto result = blobStore.downloadChunks("cid-1", false, 65536);
    LOGOS_ASSERT_TRUE(result.success);
    LOGOS_ASSERT(t.moduleCalled("storage_module", "downloadChunks"));
}

LOGOS_TEST(parse_upload_progress_extracts_success_and_session_id) {
    json payload;
    payload["success"] = true;
    payload["sessionId"] = "session-1";
    payload["bytes"] = 1024;

    auto ev = StorageModuleBlobStore::parseUploadProgress(payload.dump());
    LOGOS_ASSERT_TRUE(ev.success);
    LOGOS_ASSERT_EQ(ev.sessionId, std::string("session-1"));
}

LOGOS_TEST(parse_upload_progress_reports_failure) {
    json payload;
    payload["success"] = false;
    payload["sessionId"] = "session-1";
    payload["error"] = "boom";

    auto ev = StorageModuleBlobStore::parseUploadProgress(payload.dump());
    LOGOS_ASSERT_FALSE(ev.success);
}

LOGOS_TEST(parse_download_progress_decodes_base64_chunk) {
    // "hello" base64-encoded, matching storage_module's documented
    // storageDownloadProgress payload shape for downloadChunks() streams.
    json payload;
    payload["success"] = true;
    payload["sessionId"] = "dlsession-1";
    payload["chunk"] = "aGVsbG8=";

    auto ev = StorageModuleBlobStore::parseDownloadProgress(payload.dump());
    LOGOS_ASSERT_TRUE(ev.success);
    LOGOS_ASSERT_EQ(ev.sessionId, std::string("dlsession-1"));
    LOGOS_ASSERT_EQ(std::string(ev.chunk.begin(), ev.chunk.end()), std::string("hello"));
}

LOGOS_TEST(parse_download_progress_ignores_progress_without_chunk_field) {
    // A downloadToUrl()-style progress event ("bytes", no "chunk") — not a
    // stream chunk this adapter should buffer.
    json payload;
    payload["success"] = true;
    payload["sessionId"] = "dlsession-1";
    payload["bytes"] = 1024;

    auto ev = StorageModuleBlobStore::parseDownloadProgress(payload.dump());
    LOGOS_ASSERT_FALSE(ev.success);
}

LOGOS_TEST(parse_download_done_extracts_success_and_session_id) {
    json payload;
    payload["success"] = true;
    payload["sessionId"] = "dlsession-1";

    auto ev = StorageModuleBlobStore::parseDownloadDone(payload.dump());
    LOGOS_ASSERT_TRUE(ev.success);
    LOGOS_ASSERT_EQ(ev.sessionId, std::string("dlsession-1"));
}

LOGOS_TEST(parse_download_done_reports_failure) {
    json payload;
    payload["success"] = false;
    payload["sessionId"] = "dlsession-1";
    payload["error"] = "boom";

    auto ev = StorageModuleBlobStore::parseDownloadDone(payload.dump());
    LOGOS_ASSERT_FALSE(ev.success);
    LOGOS_ASSERT_EQ(ev.sessionId, std::string("dlsession-1"));
}
