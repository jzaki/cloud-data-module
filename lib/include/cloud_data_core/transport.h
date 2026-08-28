#pragma once

#include <cstdint>
#include <string>
#include <vector>

namespace cloud_data_core {

/// Result of Transport::send(): mirrors delivery_module.send()'s
/// StdLogosResult, whose `value` on success is a request id string.
struct TransportSendResult {
    bool success = false;
    std::string requestId;
    std::string error;
};

/// Result of Transport::subscribe()/unsubscribe().
struct TransportResult {
    bool success = false;
    std::string error;
};

/// Abstract pub/sub transport CloudDataEngine broadcasts ops and snapshot
/// pointers over, and subscribes to doc/collection topics through. Mirrors
/// delivery_module's send/subscribe/unsubscribe shape (see
/// src/delivery_module_transport.h for the module-side implementation
/// against modules().delivery_module) in plain C++, so a different Logos
/// module embedding this library can supply its own adapter without any
/// change to the engine.
///
/// Deliberately outbound-only: inbound delivery ("a message arrived") is
/// not modeled as a Transport-owned callback, because delivery_module's
/// messageReceived event is a single node-wide firehose dispatched once per
/// context, not a per-subscribe callback. Instead the embedding module
/// calls CloudDataEngine::handleIncomingMessage() directly from its own
/// messageReceived handler.
class Transport {
public:
    virtual ~Transport() = default;

    virtual TransportSendResult send(const std::string& contentTopic,
                                      const std::vector<uint8_t>& payload) = 0;
    virtual TransportResult subscribe(const std::string& contentTopic) = 0;
    virtual TransportResult unsubscribe(const std::string& contentTopic) = 0;
};

} // namespace cloud_data_core
