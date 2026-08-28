// These tests exercise CloudDataModuleImpl's orchestration (put/get/query/
// remove/subscribe wired to mocked delivery_module/storage_module calls via
// LogosTestContext) rather than just the pure HLC/CRDT/store/sync_engine
// logic covered elsewhere. See testing-modules skill ("Mocking Other
// Modules") in logos-dev-boost.

#include <logos_test.h>
#include "../src/cloud_data_module_plugin.h"

#include <cstdlib>
#include <nlohmann/json.hpp>

using namespace cloud_data_core;

using json = nlohmann::json;

namespace {
std::string makeTempDir() {
    char tmpl[] = "/tmp/cloud_data_module_test_XXXXXX";
    char* dir = mkdtemp(tmpl);
    return std::string(dir ? dir : "/tmp/cloud_data_module_test_fallback");
}

// init() now calls ensureDeliveryNodeStarted(), which calls createNode()
// (and, on success, start()) on delivery_module — mock both so tests that
// aren't specifically exercising that logic get a deterministic "we own
// the node" path.
void mockDeliveryNodeBootstrap(LogosTestContext& t) {
    t.mockModule("delivery_module", "createNode").returns(true);
    t.mockModule("delivery_module", "start").returns(true);
}

// The sync path publishes over reliable channels, falling back to
// send()/subscribe() only when channelCreate() fails. Mock the whole channel
// happy path for tests that aren't specifically exercising the fallback.
// channelExists() returns the string "false" (its verbatim FFI shape) so
// ensureChannel() takes the channelCreate() branch.
void mockChannels(LogosTestContext& t) {
    t.mockModule("delivery_module", "channelExists").returns(std::string("false"));
    t.mockModule("delivery_module", "channelCreate").returns(true);
    t.mockModule("delivery_module", "channelSend").returns(std::string("request-1"));
}

// Encoder for the op payloads a storeQuery response carries; delivery
// base64-encodes message payloads on the wire.
std::string base64Encode(const std::string& input) {
    static const std::string chars =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    std::string out;
    int val = 0, bits = -6;
    for (unsigned char c : input) {
        val = (val << 8) + c;
        bits += 8;
        while (bits >= 0) {
            out.push_back(chars[(val >> bits) & 0x3F]);
            bits -= 6;
        }
    }
    if (bits > -6) out.push_back(chars[((val << 8) >> (bits + 8)) & 0x3F]);
    while (out.size() % 4) out.push_back('=');
    return out;
}
} // namespace

LOGOS_TEST(put_broadcasts_via_delivery_module_and_fires_local_event) {
    auto t = LogosTestContext("cloud_data_module");
    mockDeliveryNodeBootstrap(t);
    mockChannels(t);
    t.captureEvents();

    CloudDataModuleImpl impl;
    t.init(&impl);
    LOGOS_ASSERT_TRUE(impl.init(makeTempDir(), "peerA"));

    StdLogosResult result = impl.put("notes", "doc1", "{\"title\":\"Hello\"}");
    LOGOS_ASSERT_TRUE(result.success);

    LOGOS_ASSERT(t.moduleCalled("delivery_module", "channelSend"));
    LOGOS_ASSERT(t.eventEmitted("documentChanged"));
}

LOGOS_TEST(get_reads_local_state_without_touching_delivery_module) {
    auto t = LogosTestContext("cloud_data_module");
    mockDeliveryNodeBootstrap(t);
    mockChannels(t);

    CloudDataModuleImpl impl;
    t.init(&impl);
    LOGOS_ASSERT_TRUE(impl.init(makeTempDir(), "peerA"));

    impl.put("notes", "doc1", "{\"title\":\"Hello\"}");
    StdLogosResult result = impl.get("notes", "doc1");

    LOGOS_ASSERT_TRUE(result.success);
    LOGOS_ASSERT_EQ(result.value["title"].get<std::string>(), std::string("Hello"));
}

LOGOS_TEST(get_fails_for_a_removed_document) {
    auto t = LogosTestContext("cloud_data_module");
    mockDeliveryNodeBootstrap(t);
    mockChannels(t);

    CloudDataModuleImpl impl;
    t.init(&impl);
    LOGOS_ASSERT_TRUE(impl.init(makeTempDir(), "peerA"));

    impl.put("notes", "doc1", "{\"title\":\"Hello\"}");
    impl.remove("notes", "doc1");

    StdLogosResult result = impl.get("notes", "doc1");
    LOGOS_ASSERT_FALSE(result.success);
}

LOGOS_TEST(subscribe_joins_both_the_doc_topic_and_the_snapshot_pointer_topic) {
    auto t = LogosTestContext("cloud_data_module");
    mockDeliveryNodeBootstrap(t);
    mockChannels(t);

    CloudDataModuleImpl impl;
    t.init(&impl);
    LOGOS_ASSERT_TRUE(impl.init(makeTempDir(), "peerA"));

    StdLogosResult result = impl.subscribe("notes", "doc1");
    LOGOS_ASSERT_TRUE(result.success);
    // One channel per topic: the doc's bucket and the collection's
    // snapshot-pointer topic.
    LOGOS_ASSERT_EQ(t.moduleCallCount("delivery_module", "channelCreate"), 2);
    LOGOS_ASSERT_FALSE(t.moduleCalled("delivery_module", "subscribe"));
}

LOGOS_TEST(put_rejects_non_object_json) {
    auto t = LogosTestContext("cloud_data_module");
    mockDeliveryNodeBootstrap(t);

    CloudDataModuleImpl impl;
    t.init(&impl);
    LOGOS_ASSERT_TRUE(impl.init(makeTempDir(), "peerA"));

    StdLogosResult result = impl.put("notes", "doc1", "[1,2,3]");
    LOGOS_ASSERT_FALSE(result.success);
}

LOGOS_TEST(methods_fail_gracefully_before_init) {
    CloudDataModuleImpl impl;
    StdLogosResult result = impl.put("notes", "doc1", "{}");
    LOGOS_ASSERT_FALSE(result.success);
}

// -- ensureDeliveryNodeStarted() (called from init()) ------------------------

LOGOS_TEST(init_starts_delivery_node_when_it_owns_createNode) {
    auto t = LogosTestContext("cloud_data_module");
    t.mockModule("delivery_module", "createNode").returns(true);
    t.mockModule("delivery_module", "start").returns(true);

    CloudDataModuleImpl impl;
    t.init(&impl);
    LOGOS_ASSERT_TRUE(impl.init(makeTempDir(), "peerA"));

    LOGOS_ASSERT(t.moduleCalled("delivery_module", "createNode"));
    LOGOS_ASSERT(t.moduleCalled("delivery_module", "start"));
}

LOGOS_TEST(init_does_not_start_delivery_node_it_does_not_own) {
    auto t = LogosTestContext("cloud_data_module");
    // createNode() fails the way it does when some other already-loaded
    // module already owns the node ("Context already initialized") — the
    // exact error text doesn't matter to ensureDeliveryNodeStarted(), only
    // success/failure.
    t.mockModule("delivery_module", "createNode").returns(false);

    CloudDataModuleImpl impl;
    t.init(&impl);
    LOGOS_ASSERT_TRUE(impl.init(makeTempDir(), "peerA"));

    LOGOS_ASSERT(t.moduleCalled("delivery_module", "createNode"));
    LOGOS_ASSERT_FALSE(t.moduleCalled("delivery_module", "start"));
}

// -- Reliable channels, outbox retry and store backfill ---------------------

LOGOS_TEST(falls_back_to_send_and_subscribe_when_channels_are_unavailable) {
    auto t = LogosTestContext("cloud_data_module");
    mockDeliveryNodeBootstrap(t);
    // How a kernel-only node answers: "no reliable channel manager".
    t.mockModule("delivery_module", "channelExists").returns(std::string("false"));
    t.mockModule("delivery_module", "channelCreate").returns(false);
    t.mockModule("delivery_module", "send").returns(std::string("request-1"));
    t.mockModule("delivery_module", "subscribe").returns(true);

    CloudDataModuleImpl impl;
    t.init(&impl);
    LOGOS_ASSERT_TRUE(impl.init(makeTempDir(), "peerA"));

    LOGOS_ASSERT_TRUE(impl.put("notes", "doc1", "{\"title\":\"Hello\"}").success);
    LOGOS_ASSERT_TRUE(impl.subscribe("notes", "doc1").success);

    LOGOS_ASSERT(t.moduleCalled("delivery_module", "send"));
    LOGOS_ASSERT(t.moduleCalled("delivery_module", "subscribe"));
    LOGOS_ASSERT_FALSE(t.moduleCalled("delivery_module", "channelSend"));
}

LOGOS_TEST(a_failed_broadcast_is_reissued_by_the_next_write) {
    auto t = LogosTestContext("cloud_data_module");
    mockDeliveryNodeBootstrap(t);
    t.mockModule("delivery_module", "channelExists").returns(std::string("false"));
    t.mockModule("delivery_module", "channelCreate").returns(true);
    // Every publish fails, so each op stays parked in the outbox.
    t.mockModule("delivery_module", "channelSend").returns(false);

    CloudDataModuleImpl impl;
    t.init(&impl);
    LOGOS_ASSERT_TRUE(impl.init(makeTempDir(), "peerA"));

    // The local write still succeeds — a broadcast failure is never fatal.
    LOGOS_ASSERT_TRUE(impl.put("notes", "doc1", "{\"title\":\"Hello\"}").success);
    LOGOS_ASSERT_EQ(t.moduleCallCount("delivery_module", "channelSend"), 1);

    // The second write flushes the outbox first, so the op that failed above
    // is re-issued rather than lost: one retry + one broadcast of the new op.
    LOGOS_ASSERT_TRUE(impl.put("notes", "doc1", "{\"body\":\"World\"}").success);
    LOGOS_ASSERT_EQ(t.moduleCallCount("delivery_module", "channelSend"), 3);
}

LOGOS_TEST(subscribe_backfills_history_from_the_configured_store_peer) {
    auto t = LogosTestContext("cloud_data_module");
    mockDeliveryNodeBootstrap(t);
    mockChannels(t);

    // One historical LWW-register op for notes/doc1, shaped the way
    // sync_engine::encodeOp writes it and wrapped in a StoreQueryResponseHex.
    json op;
    op["opId"] = "peerB#1";
    op["collectionId"] = "notes";
    op["docId"] = "doc1";
    op["field"] = "title";
    op["type"] = static_cast<int>(CrdtType::LwwRegister);
    op["hlcPhysical"] = 1000u;
    op["hlcLogical"] = 0u;
    op["peerId"] = "peerB";
    op["value"] = "FromHistory";

    json response;
    response["messages"] = json::array();
    response["messages"].push_back({{"message", {{"payload", base64Encode(op.dump())}}}});
    t.mockModule("delivery_module", "storeQuery").returns(response.dump());

    CloudDataModuleImpl impl;
    t.init(&impl);
    LOGOS_ASSERT_TRUE(impl.init(makeTempDir(), "peerB"));
    LOGOS_ASSERT_TRUE(impl.setStorePeer("/ip4/127.0.0.1/tcp/60000/p2p/16Uiu2test").success);

    LOGOS_ASSERT_TRUE(impl.subscribe("notes", "doc1").success);

    LOGOS_ASSERT(t.moduleCalled("delivery_module", "storeQuery"));
    StdLogosResult result = impl.get("notes", "doc1");
    LOGOS_ASSERT_TRUE(result.success);
    LOGOS_ASSERT_EQ(result.value["title"].get<std::string>(), std::string("FromHistory"));
}

LOGOS_TEST(no_store_peer_means_no_backfill_query) {
    auto t = LogosTestContext("cloud_data_module");
    mockDeliveryNodeBootstrap(t);
    mockChannels(t);

    CloudDataModuleImpl impl;
    t.init(&impl);
    LOGOS_ASSERT_TRUE(impl.init(makeTempDir(), "peerA"));

    LOGOS_ASSERT_TRUE(impl.subscribe("notes", "doc1").success);
    LOGOS_ASSERT_FALSE(t.moduleCalled("delivery_module", "storeQuery"));
}
