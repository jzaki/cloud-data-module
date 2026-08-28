#include "delivery_module_transport.h"

#include "logos_sdk.h"

using namespace cloud_data_core;

DeliveryModuleTransport::DeliveryModuleTransport(LogosModuleContext& context) : context_(context) {}

TransportSendResult DeliveryModuleTransport::send(const std::string& contentTopic,
                                                    const std::vector<uint8_t>& payload) {
    StdLogosResult res = context_.modules().delivery_module.send(contentTopic, payload);
    if (!res.success) return {false, "", res.error};
    return {true, res.value.get<std::string>(), ""};
}

TransportResult DeliveryModuleTransport::subscribe(const std::string& contentTopic) {
    StdLogosResult res = context_.modules().delivery_module.subscribe(contentTopic);
    return {res.success, res.error};
}

TransportResult DeliveryModuleTransport::unsubscribe(const std::string& contentTopic) {
    StdLogosResult res = context_.modules().delivery_module.unsubscribe(contentTopic);
    return {res.success, res.error};
}
