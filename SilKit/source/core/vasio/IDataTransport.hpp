// SPDX-FileCopyrightText: 2026 Vector Informatik GmbH
//
// SPDX-License-Identifier: MIT

#pragma once

#include <array>
#include <functional>
#include <string>
#include <vector>

#include "core/internal/EndpointAddress.hpp"
#include "core/vasio/VAsioDatatypes.hpp"
#include "core/vasio/io/util/Buffer.hpp"
#include "util/SharedSpan.hpp"

namespace SilKit {
namespace Core {

class SharedSerializedMessage;

//! \brief One serialized message: inline bytes, followed by at most one of _ownedBody or _sharedBody.
class TransportMessage
{
public:
    static auto FromBlob(std::vector<uint8_t> blob, MessageAggregationKind hint = MessageAggregationKind::Other)
        -> TransportMessage;
    static auto FromShared(const SharedSerializedMessage& msg, EndpointId remoteIdx) -> TransportMessage;

    // Views remain valid until this message is moved or destroyed.
    auto Buffers() const -> std::array<VSilKit::ConstBuffer, 2>;
    auto AggregationHint() const -> MessageAggregationKind { return _hint; }
    auto Size() const -> size_t { return _inlineSize + _ownedBody.size() + _sharedBody.size(); }
    void Recycle() &&;

private:
    MessageAggregationKind _hint{MessageAggregationKind::Other};
    static constexpr size_t MaxHeaderSize{32};

    //! Messages up to this size are inlined whole. Covers bus sized messages, CAN FD included.
    static constexpr size_t MaxInlineSize{128};

    //! Either the whole message, or just the network header when a body follows.
    std::array<uint8_t, MaxInlineSize> _inlineData{};
    size_t _inlineSize{0};

    std::vector<uint8_t> _ownedBody;
    //! Shared with the other peers this message was sent to.
    SilKit::Util::SharedSpan<uint8_t> _sharedBody;
};

enum class SendResult
{
    Accepted,
    NotReady,
    Closed,
    TooLarge,
    Failed
};

auto SendResultName(SendResult result) -> const char*;

struct TransportEndpoints
{
    std::string local;
    std::string remote;
};

using FrameHandler = std::function<void(Util::SharedSpan<uint8_t>)>;

struct IDataTransport
{
    virtual ~IDataTransport() = default;
    virtual void StartReceive(FrameHandler receive) = 0;
    // Accepted means locally queued or submitted, never a remote acknowledgement.
    virtual auto Send(TransportMessage&& message) -> SendResult = 0;
    virtual void Shutdown() = 0;
    virtual auto GetEndpoints() const -> TransportEndpoints = 0;
};

} // namespace Core
} // namespace SilKit
