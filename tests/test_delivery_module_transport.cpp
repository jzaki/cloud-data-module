// Adapter-forwarding correctness for DeliveryModuleTransport: does it call
// through to modules().delivery_module.* and translate StdLogosResult into
// the plain-C++ Transport result types correctly. Orchestration logic (when
// to send/subscribe) is covered at the engine level (lib/tests/test_engine.cpp)
// with FakeTransport — this file only covers the adapter itself.

#include <logos_test.h>
#include "../src/cloud_data_module_plugin.h"
#include "../src/delivery_module_transport.h"

LOGOS_TEST(send_forwards_to_delivery_module_and_returns_request_id) {
    auto t = LogosTestContext("cloud_data_module");
    t.mockModule("delivery_module", "send").returns(std::string("request-1"));

    CloudDataModuleImpl impl;
    t.init(&impl);
    DeliveryModuleTransport transport(impl);

    const std::vector<uint8_t> payload{1, 2, 3};
    auto result = transport.send("/app/1/notes-00/proto", payload);

    LOGOS_ASSERT_TRUE(result.success);
    LOGOS_ASSERT_EQ(result.requestId, std::string("request-1"));
    LOGOS_ASSERT(t.moduleCalled("delivery_module", "send"));
}

LOGOS_TEST(subscribe_forwards_to_delivery_module) {
    auto t = LogosTestContext("cloud_data_module");
    t.mockModule("delivery_module", "subscribe").returns(true);

    CloudDataModuleImpl impl;
    t.init(&impl);
    DeliveryModuleTransport transport(impl);

    auto result = transport.subscribe("/app/1/notes-00/proto");
    LOGOS_ASSERT_TRUE(result.success);
    LOGOS_ASSERT(t.moduleCalled("delivery_module", "subscribe"));
}

LOGOS_TEST(unsubscribe_forwards_to_delivery_module) {
    auto t = LogosTestContext("cloud_data_module");
    t.mockModule("delivery_module", "unsubscribe").returns(true);

    CloudDataModuleImpl impl;
    t.init(&impl);
    DeliveryModuleTransport transport(impl);

    auto result = transport.unsubscribe("/app/1/notes-00/proto");
    LOGOS_ASSERT_TRUE(result.success);
    LOGOS_ASSERT(t.moduleCalled("delivery_module", "unsubscribe"));
}
