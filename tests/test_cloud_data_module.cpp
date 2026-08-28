// These tests exercise CloudDataModuleImpl's wiring to Logos-framework
// concerns (StdLogosResult/JSON translation, node-lifecycle bootstrap, and
// that put()/subscribe() actually reach the mocked delivery_module through
// the engine + adapter chain) rather than CRDT/sync/durability orchestration
// logic — that's now covered, with much richer fakes and no Logos mocking
// needed, by lib/tests/test_engine.cpp. See testing-modules skill ("Mocking
// Other Modules") in logos-dev-boost.

#include <logos_test.h>
#include "../src/cloud_data_module_plugin.h"

#include <cstdlib>
#include <nlohmann/json.hpp>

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
} // namespace

LOGOS_TEST(put_broadcasts_via_delivery_module_and_fires_local_event) {
    auto t = LogosTestContext("cloud_data_module");
    mockDeliveryNodeBootstrap(t);
    t.mockModule("delivery_module", "send").returns(std::string("request-1"));
    t.mockModule("delivery_module", "subscribe").returns(true);
    t.captureEvents();

    CloudDataModuleImpl impl;
    t.init(&impl);
    LOGOS_ASSERT_TRUE(impl.init(makeTempDir(), "peerA"));

    StdLogosResult result = impl.put("notes", "doc1", "{\"title\":\"Hello\"}");
    LOGOS_ASSERT_TRUE(result.success);

    LOGOS_ASSERT(t.moduleCalled("delivery_module", "send"));
    LOGOS_ASSERT(t.eventEmitted("documentChanged"));
}

LOGOS_TEST(subscribe_joins_both_the_doc_topic_and_the_snapshot_pointer_topic) {
    auto t = LogosTestContext("cloud_data_module");
    mockDeliveryNodeBootstrap(t);
    t.mockModule("delivery_module", "subscribe").returns(true);

    CloudDataModuleImpl impl;
    t.init(&impl);
    LOGOS_ASSERT_TRUE(impl.init(makeTempDir(), "peerA"));

    StdLogosResult result = impl.subscribe("notes", "doc1");
    LOGOS_ASSERT_TRUE(result.success);
    LOGOS_ASSERT_EQ(t.moduleCallCount("delivery_module", "subscribe"), 2);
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
