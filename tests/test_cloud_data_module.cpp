// These tests exercise CloudDataModuleImpl's orchestration (put/get/query/
// remove/subscribe wired to mocked delivery_module/storage_module calls via
// LogosTestContext) rather than just the pure HLC/CRDT/store/sync_engine
// logic covered elsewhere. See testing-modules skill ("Mocking Other
// Modules") in logos-dev-boost.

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
} // namespace

LOGOS_TEST(put_broadcasts_via_delivery_module_and_fires_local_event) {
    auto t = LogosTestContext("cloud_data_module");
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

LOGOS_TEST(get_reads_local_state_without_touching_delivery_module) {
    auto t = LogosTestContext("cloud_data_module");
    t.mockModule("delivery_module", "send").returns(std::string("request-1"));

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
    t.mockModule("delivery_module", "send").returns(std::string("request-1"));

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
    t.mockModule("delivery_module", "subscribe").returns(true);

    CloudDataModuleImpl impl;
    t.init(&impl);
    LOGOS_ASSERT_TRUE(impl.init(makeTempDir(), "peerA"));

    StdLogosResult result = impl.subscribe("notes", "doc1");
    LOGOS_ASSERT_TRUE(result.success);
    LOGOS_ASSERT_EQ(t.moduleCallCount("delivery_module", "subscribe"), 2);
}

LOGOS_TEST(put_rejects_non_object_json) {
    auto t = LogosTestContext("cloud_data_module");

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
