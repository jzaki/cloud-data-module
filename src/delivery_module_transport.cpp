#include "delivery_module_transport.h"

#include <nlohmann/json.hpp>

#include "base64.h"
#include "logos_sdk.h"

using json = nlohmann::json;
using namespace cloud_data_core;

DeliveryModuleTransport::DeliveryModuleTransport(LogosModuleContext& context) : context_(context) {}

TransportSendResult DeliveryModuleTransport::send(const std::string& contentTopic,
                                                    const std::vector<uint8_t>& payload) {
    StdLogosResult res = context_.modules().delivery_module.send(contentTopic, payload);
    if (!res.success || !res.value.is_string()) return {false, "", res.error};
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

bool DeliveryModuleTransport::channelExists(const std::string& channelId) {
    // channelExists() answers with the verbatim FFI string "true"/"false",
    // and an unknown channel id is not an error — so anything that isn't a
    // literal "true" means "not open on this node yet".
    StdLogosResult res = context_.modules().delivery_module.channelExists(channelId);
    if (!res.success || !res.value.is_string()) return false;
    return res.value.get<std::string>() == "true";
}

bool DeliveryModuleTransport::channelCreate(const std::string& channelId,
                                             const std::string& contentTopic,
                                             const std::string& peerId) {
    return context_.modules().delivery_module.channelCreate(channelId, contentTopic, peerId).success;
}

TransportSendResult DeliveryModuleTransport::channelSend(const std::string& channelId,
                                                           const std::vector<uint8_t>& payload) {
    StdLogosResult res = context_.modules().delivery_module.channelSend(channelId, payload);
    if (!res.success || !res.value.is_string()) return {false, "", res.error};
    return {true, res.value.get<std::string>(), ""};
}

std::vector<std::vector<uint8_t>> DeliveryModuleTransport::fetchHistory(const std::string& contentTopic,
                                                                          const std::string& peerAddr,
                                                                          const std::string& requestId,
                                                                          int64_t timeoutMs) {
    std::vector<std::vector<uint8_t>> out;

    json storeQueryReq;
    storeQueryReq["requestId"] = requestId;
    storeQueryReq["includeData"] = true;
    storeQueryReq["paginationForward"] = true;
    storeQueryReq["contentTopics"] = json::array({contentTopic});

    StdLogosResult res =
        context_.modules().delivery_module.storeQuery(storeQueryReq.dump(), peerAddr, timeoutMs);
    if (!res.success) return out; // best-effort: storeQuery is explicitly unstable upstream

    // StoreQueryResponseHex: { "messages": [ { "message": { "payload": base64 } } ] }.
    // The response reaches us either already parsed or as a JSON string,
    // depending on how the generated wrapper surfaces the FFI payload.
    json response = res.value;
    if (response.is_string()) {
        response = json::parse(response.get<std::string>(), nullptr, false);
    }
    if (response.is_discarded() || !response.is_object() || !response.contains("messages")) return out;
    const json& messages = response["messages"];
    if (!messages.is_array()) return out;

    for (const auto& entry : messages) {
        if (!entry.is_object() || !entry.contains("message")) continue;
        const json& message = entry["message"];
        if (!message.is_object() || !message.contains("payload")) continue;
        if (!message["payload"].is_string()) continue;

        const std::string decoded = base64Decode(message["payload"].get<std::string>());
        out.emplace_back(decoded.begin(), decoded.end());
    }
    return out;
}
