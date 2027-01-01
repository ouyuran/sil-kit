// SPDX-FileCopyrightText: 2026 Vector Informatik GmbH
//
// SPDX-License-Identifier: MIT

#pragma once

#include <tuple>
#include <type_traits>
#include "wire/can/WireCanMessages.hpp"
#include "wire/ethernet/WireEthernetMessages.hpp"
#include "wire/flexray/WireFlexrayMessages.hpp"
#include "wire/lin/WireLinMessages.hpp"
#include "wire/pubsub/WireDataMessages.hpp"
#include "wire/rpc/WireRpcMessages.hpp"

namespace SilKit {
namespace Core {

enum class MessageClass { Control, Data };

// The primary channel carries both classes. The optional data channel must never deliver control messages.
enum class ReceiveChannel { Primary, DataOnly };

// Keep discovery, orchestration, logging and middleware traffic on the stream.
using DataMessages = std::tuple<
        Services::PubSub::WireDataMessageEvent, Services::Rpc::FunctionCall, Services::Rpc::FunctionCallResponse,
        Services::Can::WireCanFrameEvent, Services::Can::CanFrameTransmitEvent, Services::Can::CanControllerStatus,
        Services::Can::CanConfigureBaudrate, Services::Can::CanSetControllerMode,
        Services::Ethernet::WireEthernetFrameEvent, Services::Ethernet::EthernetFrameTransmitEvent,
        Services::Ethernet::EthernetStatus, Services::Ethernet::EthernetSetMode, Services::Lin::LinSendFrameRequest,
        Services::Lin::LinSendFrameHeaderRequest, Services::Lin::LinTransmission, Services::Lin::LinWakeupPulse,
        Services::Lin::WireLinControllerConfig, Services::Lin::LinControllerStatusUpdate,
        Services::Lin::LinFrameResponseUpdate, Services::Flexray::WireFlexrayFrameEvent,
        Services::Flexray::WireFlexrayFrameTransmitEvent, Services::Flexray::FlexraySymbolEvent,
        Services::Flexray::FlexraySymbolTransmitEvent, Services::Flexray::FlexrayCycleStartEvent,
        Services::Flexray::FlexrayHostCommand, Services::Flexray::FlexrayControllerConfig,
        Services::Flexray::FlexrayTxBufferConfigUpdate, Services::Flexray::WireFlexrayTxBufferUpdate,
        Services::Flexray::FlexrayPocStatusEvent>;

template <typename T, typename Tuple = DataMessages>
struct IsDataMessage;

template <typename T, typename... Types>
struct IsDataMessage<T, std::tuple<Types...>> : std::bool_constant<(std::is_same_v<T, Types> || ...)>
{
};

template <typename T>
inline constexpr MessageClass MessageClassOf = IsDataMessage<T>::value ? MessageClass::Data : MessageClass::Control;

} // namespace Core
} // namespace SilKit
