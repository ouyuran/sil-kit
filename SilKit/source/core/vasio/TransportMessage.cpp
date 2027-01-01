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

auto TransportMessage::FromBlob(std::vector<uint8_t> blob) -> TransportMessage
{
    TransportMessage item;

    if (blob.size() <= TransportMessage::MaxInlineSize)
    {
        item.inlineSize = blob.size();
        std::memcpy(item.inlineData.data(), blob.data(), item.inlineSize);
        RecycleSerializationBuffer(std::move(blob));
    }
    else
    {
        // NB: nothing shares these bytes, so a SharedSpan would only add an allocation.
        item.ownedBody = std::move(blob);
    }

    return item;
}

auto TransportMessage::FromShared(const SharedSerializedMessage& msg, EndpointId remoteIdx) -> TransportMessage
{
    SILKIT_ASSERT(msg.HeaderSize() <= TransportMessage::MaxHeaderSize);
    SILKIT_ASSERT(msg.RemoteIndexOffset() + sizeof(EndpointId) <= msg.HeaderSize());

    TransportMessage item;

    if (msg.TotalSize() <= TransportMessage::MaxInlineSize)
    {
        // NB: one memcpy is cheaper than the reference count traffic and the split write.
        item.inlineSize = msg.TotalSize();
        std::memcpy(item.inlineData.data(), msg.Blob().data(), item.inlineSize);
    }
    else
    {
        item.inlineSize = msg.HeaderSize();
        std::memcpy(item.inlineData.data(), msg.Header().data(), item.inlineSize);
        item.sharedBody = msg.Body();
    }

    // NB: same encoding as MessageBuffer uses for an EndpointId.
    std::memcpy(item.inlineData.data() + msg.RemoteIndexOffset(), &remoteIdx, sizeof(remoteIdx));

    return item;
}

} // namespace Core
} // namespace SilKit
