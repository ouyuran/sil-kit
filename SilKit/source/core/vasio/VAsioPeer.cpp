// SPDX-FileCopyrightText: 2022 Vector Informatik GmbH
//
// SPDX-License-Identifier: MIT

#include "core/vasio/VAsioPeer.hpp"

#include "core/internal/traits/SilKitLoggingTraits.hpp"
#include "services/logging/LoggerMessage.hpp"

namespace SilKit {
namespace Core {

VAsioPeer::VAsioPeer(IVAsioPeerListener* listener, IIoContext* ioContext, std::unique_ptr<IRawByteStream> stream,
                     Services::Logging::ILoggerInternal* logger, std::unique_ptr<VSilKit::IPeerMetrics> peerMetrics,
                     ReceiveBlobPool* receiveBlobPool, TransportOptions options)
    : _listener{listener}
    , _logger{logger}
    , _peerMetrics{std::move(peerMetrics)}
    , _transports{options, *ioContext, std::move(stream), *logger, *_peerMetrics, *receiveBlobPool,
                  [this] { _listener->OnPeerShutdown(this); }}
{
}

VAsioPeer::~VAsioPeer() = default;

void VAsioPeer::Shutdown()
{
    _transports.Shutdown();
}

auto VAsioPeer::GetInfo() const -> const VAsioPeerInfo&
{
    return _info;
}

void VAsioPeer::SetInfo(VAsioPeerInfo peerInfo)
{
    _info = std::move(peerInfo);
    _transports.SetPeer(_info);
}

auto VAsioPeer::GetRemoteAddress() const -> std::string
{
    return _transports.GetEndpoints().remote;
}

auto VAsioPeer::GetLocalAddress() const -> std::string
{
    return _transports.GetEndpoints().local;
}

void VAsioPeer::SetSimulationName(const std::string& simulationName)
{
    _simulationName = simulationName;
    _serviceDescriptor.SetSimulationName(simulationName);
}

auto VAsioPeer::GetSimulationName() const -> const std::string&
{
    return _simulationName;
}

void VAsioPeer::SendSilKitMsg(SerializedMessage buffer)
{
    const auto type = buffer.GetMessageClass();
    const auto hint = buffer.GetAggregationKind();
    Send(type, TransportMessage::FromBlob(buffer.ReleaseStorage(), hint));
}

void VAsioPeer::SendSilKitMsg(const SharedSerializedMessage& msg, EndpointId remoteIdx)
{
    Send(msg.GetMessageClass(), TransportMessage::FromShared(msg, remoteIdx));
}

void VAsioPeer::Send(MessageClass type, TransportMessage message)
{
    const auto size = message.Size();
    const auto result = _transports.For(type).Send(std::move(message));
    if (result == SendResult::Accepted)
    {
        _peerMetrics->TxBytes(size);
        _peerMetrics->TxPacket();
        return;
    }
    _peerMetrics->TxDropped();
    if (!_reportedDrop)
    {
        _reportedDrop = true;
        _logger->MakeMessage(Services::Logging::Level::Warn, TopicOf(*this))
            .SetMessage("Local send to {} dropped ({} bytes, status {})", _info.participantName, size,
                        SendResultName(result))
            .Dispatch();
    }
}

void VAsioPeer::Subscribe(VAsioMsgSubscriber subscriber)
{
    _logger->MakeMessage(Services::Logging::Level::Debug, TopicOf(*this))
        .SetMessage("VAsioPeer: Subscribing to messages of type '{}' on link '{}' from participant '{}'",
                    subscriber.msgTypeName, subscriber.networkName, _info.participantName)
        .Dispatch();
    SendSilKitMsg(SerializedMessage{subscriber});
}

void VAsioPeer::StartAsyncRead()
{
    _transports.StartReceive([this](Util::SharedSpan<uint8_t> frame, ReceiveChannel channel) {
        SerializedMessage message{std::move(frame)};
        message.SetProtocolVersion(GetProtocolVersion());
        _peerMetrics->RxBytes(message.GetStorageSize());
        _peerMetrics->RxPacket();
        _listener->OnSocketData(this, message, channel);
    });
}

void VAsioPeer::EnableAggregation()
{
    _transports.EnableAggregation();

    _logger->MakeMessage(Services::Logging::Level::Debug, TopicOf(*this))
        .SetMessage("VAsioPeer: Enable aggregation for peer {}", _info.participantName)
        .Dispatch();
}

void VAsioPeer::InitializeMetrics(VSilKit::IMetricsManager* manager)
{
    _peerMetrics->InitializeMetrics(manager, this);
}

} // namespace Core
} // namespace SilKit
