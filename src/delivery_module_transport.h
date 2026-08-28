#pragma once

#include <logos_module_context.h>

#include "cloud_data_core/transport.h"

/// Implements cloud_data_core::Transport by forwarding to
/// modules().delivery_module.{send,subscribe,unsubscribe}. The only file
/// (besides storage_module_blob_store) that bridges the plain-C++
/// cloud_data_core library to this specific Logos module's dependencies —
/// a differently-named module embedding cloud_data_core would supply its
/// own such adapter instead.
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

private:
    LogosModuleContext& context_;
};
