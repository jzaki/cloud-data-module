#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include <logos_module_context.h>

#include "cloud_data_core/transport.h"

/// Implements cloud_data_core::Transport by forwarding to
/// modules().delivery_module.*. One of only two files (with
/// storage_module_blob_store) that bridge the plain-C++ cloud_data_core
/// library to this specific Logos module's dependencies — a
/// differently-named module embedding cloud_data_core would supply its own
/// such adapter instead.
///
/// Every method here is a 1:1 forwarder. The channel-vs-send *policy* lives
/// in CloudDataEngine, not here, because every module embedding this
/// library depends on the same delivery_module and would otherwise repeat
/// it verbatim. What this class does own is delivery_module's wire format:
/// channelExists()'s verbatim "true"/"false" string, and the storeQuery
/// request/response envelope decoded by fetchHistory().
///
/// logos_sdk.h (the generated umbrella giving `context_.modules()` its
/// typed delivery_module wrapper) is included in the .cpp only, per the
/// existing "generated umbrella in .cpp, not header" convention (see
/// forum-sample-app's use-another-module skill).
class DeliveryModuleTransport : public cloud_data_core::Transport {
public:
    explicit DeliveryModuleTransport(LogosModuleContext& context);

    cloud_data_core::TransportSendResult send(const std::string& contentTopic,
                                               const std::vector<uint8_t>& payload) override;
    cloud_data_core::TransportResult subscribe(const std::string& contentTopic) override;
    cloud_data_core::TransportResult unsubscribe(const std::string& contentTopic) override;

    bool channelExists(const std::string& channelId) override;
    bool channelCreate(const std::string& channelId, const std::string& contentTopic,
                        const std::string& peerId) override;
    cloud_data_core::TransportSendResult channelSend(const std::string& channelId,
                                                       const std::vector<uint8_t>& payload) override;

    std::vector<std::vector<uint8_t>> fetchHistory(const std::string& contentTopic,
                                                    const std::string& peerAddr,
                                                    const std::string& requestId,
                                                    int64_t timeoutMs) override;

private:
    LogosModuleContext& context_;
};
