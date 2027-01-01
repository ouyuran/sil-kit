// SPDX-FileCopyrightText: 2026 Vector Informatik GmbH
//
// SPDX-License-Identifier: MIT

#pragma once

#include "core/vasio/IDataTransport.hpp"
#include "core/vasio/IPeerMetrics.hpp"
#include "core/vasio/ReceiveBlobPool.hpp"
#include "core/vasio/io/IIoContext.hpp"
#include "core/vasio/io/IRawByteStream.hpp"

namespace SilKit {
namespace Core {

class StreamTransport;

struct TransportOptions
{
    bool enableUdp{false};
};

// Negotiation runs on the IO thread. The primary connection remains available for control.
class TransportNegotiator
{
public:
    using Receiver = std::function<void(Util::SharedSpan<uint8_t>, ReceiveChannel)>;

    TransportNegotiator(TransportOptions options, IIoContext& context, std::unique_ptr<IRawByteStream> stream,
                        Services::Logging::ILoggerInternal& logger, VSilKit::IPeerMetrics& metrics,
                        ReceiveBlobPool& pool, std::function<void()> onShutdown);

    void SetPeer(const VAsioPeerInfo& info);
    void StartReceive(Receiver receiver);
    void EnableAggregation();
    void Shutdown();
    auto GetEndpoints() const -> TransportEndpoints;
    auto For(MessageClass type) const -> IDataTransport&;

private:
    void OnPrimaryFrame(Util::SharedSpan<uint8_t> frame);
    void ActivateDataChannel();

    Services::Logging::ILoggerInternal& _logger;
    std::shared_ptr<StreamTransport> _primary;
    std::shared_ptr<IDataTransport> _data;
    Receiver _receiver;
    bool _closed{false};

    // Bound only for a participant opting into the UDP capability.
    std::function<std::unique_ptr<VSilKit::IDatagramSocket>()> _openSocket;
    std::unique_ptr<VSilKit::IDatagramSocket> _pending;
    uint16_t _remotePort{0};
    bool _announced{false};
    bool _reported{false};
};

} // namespace Core
} // namespace SilKit
