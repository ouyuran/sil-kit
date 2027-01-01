// SPDX-FileCopyrightText: 2022 Vector Informatik GmbH
//
// SPDX-License-Identifier: MIT

#include "core/vasio/IDataTransport.hpp"
#include "core/internal/MessageBuffer.hpp"

#include "core/vasio/SharedSerializedMessage.hpp"
#include "util/Assert.hpp"

#include <cstring>

namespace SilKit {
namespace Core {

auto TransportMessage::FromBlob(std::vector<uint8_t> blob, MessageAggregationKind hint) -> TransportMessage
{
    TransportMessage item;

    item._hint = hint;
    if (blob.size() <= TransportMessage::MaxInlineSize)
    {
        item._inlineSize = blob.size();
        std::memcpy(item._inlineData.data(), blob.data(), item._inlineSize);
        RecycleSerializationBuffer(std::move(blob));
    }
    else
    {
        // NB: nothing shares these bytes, so a SharedSpan would only add an allocation.
        item._ownedBody = std::move(blob);
    }

    return item;
}

auto TransportMessage::FromShared(const SharedSerializedMessage& msg, EndpointId remoteIdx) -> TransportMessage
{
    SILKIT_ASSERT(msg.HeaderSize() <= TransportMessage::MaxHeaderSize);
    SILKIT_ASSERT(msg.RemoteIndexOffset() + sizeof(EndpointId) <= msg.HeaderSize());

    TransportMessage item;

    item._hint = msg.GetAggregationKind();
    if (msg.TotalSize() <= TransportMessage::MaxInlineSize)
    {
        // NB: one memcpy is cheaper than the reference count traffic and the split write.
        item._inlineSize = msg.TotalSize();
        std::memcpy(item._inlineData.data(), msg.Blob().data(), item._inlineSize);
    }
    else
    {
        item._inlineSize = msg.HeaderSize();
        std::memcpy(item._inlineData.data(), msg.Header().data(), item._inlineSize);
        item._sharedBody = msg.Body();
    }

    // NB: same encoding as MessageBuffer uses for an EndpointId.
    std::memcpy(item._inlineData.data() + msg.RemoteIndexOffset(), &remoteIdx, sizeof(remoteIdx));

    return item;
}

auto TransportMessage::Buffers() const -> std::array<VSilKit::ConstBuffer, 2>
{
    const auto shared = _sharedBody.AsSpan();
    return {VSilKit::ConstBuffer{_inlineData.data(), _inlineSize},
            _ownedBody.empty() ? VSilKit::ConstBuffer{shared.data(), shared.size()}
                              : VSilKit::ConstBuffer{_ownedBody.data(), _ownedBody.size()}};
}

void TransportMessage::Recycle() &&
{
    if (!_ownedBody.empty())
    {
        RecycleSerializationBuffer(std::move(_ownedBody));
    }
}

auto SendResultName(SendResult result) -> const char*
{
    switch (result)
    {
    case SendResult::Accepted: return "accepted";
    case SendResult::NotReady: return "not ready";
    case SendResult::Closed: return "closed";
    case SendResult::TooLarge: return "message too large";
    case SendResult::Failed: return "send failed";
    }
    return "unknown";
}

} // namespace Core
} // namespace SilKit
