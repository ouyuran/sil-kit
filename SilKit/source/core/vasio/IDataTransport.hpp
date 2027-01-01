// SPDX-FileCopyrightText: 2026 Vector Informatik GmbH
//
// SPDX-License-Identifier: MIT

#pragma once

#include <array>
#include <functional>
#include <memory>
#include <vector>

#include "core/vasio/VAsioDatatypes.hpp"
#include "core/vasio/io/IRawByteStream.hpp"
#include "services/logging/ILoggerInternal.hpp"
#include "util/SharedSpan.hpp"

namespace SilKit {
namespace Core {

//! \brief One serialized message: inline bytes, followed by at most one of ownedBody or sharedBody.
struct TransportMessage
{
    static constexpr size_t MaxHeaderSize{32};

    //! Messages up to this size are inlined whole. Covers bus sized messages, CAN FD included.
    static constexpr size_t MaxInlineSize{128};

    //! Either the whole message, or just the network header when a body follows.
    std::array<uint8_t, MaxInlineSize> inlineData{};
    size_t inlineSize{0};

    std::vector<uint8_t> ownedBody;
    //! Shared with the other peers this message was sent to.
    SilKit::Util::SharedSpan<uint8_t> sharedBody;

    auto Size() const -> size_t
    {
        return inlineSize + ownedBody.size() + sharedBody.size();
    }
};

// Implementations consume the message immediately or move it into their send queue.
struct IDataTransport
{
    virtual ~IDataTransport() = default;
    virtual void Send(TransportMessage&& message, MessageAggregationKind aggregationKind) = 0;
};

// Only UDP needs a port exchange over the existing control stream.
struct IUdpTransport : IDataTransport
{
    virtual auto Port() const -> uint16_t = 0;
    virtual void Connect(uint16_t port) = 0;
};

using DatagramHandler = std::function<void(std::vector<uint8_t>)>;

auto MakeUdpTransport(IRawByteStream& stream, Services::Logging::ILoggerInternal& logger, DatagramHandler receive)
    -> std::shared_ptr<IUdpTransport>;

} // namespace Core
} // namespace SilKit
