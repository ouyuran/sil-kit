// SPDX-FileCopyrightText: 2022 Vector Informatik GmbH
//
// SPDX-License-Identifier: MIT

#include "core/vasio/VAsioPeer.hpp"

#include "core/vasio/StreamTransport.hpp"
#include <cstring>

#include "services/logging/LoggerMessage.hpp"
#include "core/vasio/VAsioMsgKind.hpp"
#include "core/vasio/VAsioConnection.hpp"

#include "core/vasio/io/util/TracingMacros.hpp"


#if SILKIT_ENABLE_TRACING_INSTRUMENTATION_VAsioPeer
#define SILKIT_TRACE_METHOD_(logger, ...) SILKIT_TRACE_METHOD(logger, __VA_ARGS__)
#else
#define SILKIT_TRACE_METHOD_(...)
#endif



namespace SilKit {
namespace Core {

void VAsioPeer::ConnectUdp()
{
    // The port frame may arrive before the participant announcement.
    if (_udp && _remoteUdpPort)
    {
        _udp->Connect(_remoteUdpPort);
    }
}

void VAsioPeer::ReceiveDatagram(std::vector<uint8_t> blob)
{
    constexpr size_t headerSize = sizeof(uint32_t) + sizeof(VAsioMsgKind) + 2 * sizeof(EndpointId) + sizeof(ParticipantId);
    if (_isShuttingDown || blob.size() < headerSize || !IsMwOrSim(static_cast<VAsioMsgKind>(blob[sizeof(uint32_t)])))
    {
        return;
    }
    uint32_t size;
    std::memcpy(&size, blob.data(), sizeof(size));
    if (size != blob.size())
    {
        return;
    }

    auto message = SerializedMessage::FromDatagram(std::move(blob));
    try
    {
        DispatchMessage(message);
    }
    catch (const end_of_buffer&)
    {
        return; // A truncated datagram has no continuation.
    }
    if (!_reportedUdp)
    {
        _reportedUdp = true;
        _logger->MakeMessage(Services::Logging::Level::Info, TopicOf(*this))
            .SetMessage("Received UDP simulation data from {} ({} bytes)", _info.participantName, size)
            .Dispatch();
    }
}

VAsioPeer::VAsioPeer(IVAsioPeerListener* listener, IIoContext* ioContext, std::unique_ptr<IRawByteStream> stream,
                     Services::Logging::ILoggerInternal* logger, std::unique_ptr<VSilKit::IPeerMetrics> peerMetrics,
                     ReceiveBlobPool* receiveBlobPool, bool enableUdp)
    : _listener{listener}
    , _logger{logger}
    , _peerMetrics{std::move(peerMetrics)}
{
    if (enableUdp)
    {
        _makeUdp = MakeUdpTransportFactory(*stream, *logger);
    }
    _stream = std::make_unique<StreamTransport>(
        *ioContext, std::move(stream), *logger, *_peerMetrics, *receiveBlobPool,
        [this](Util::SharedSpan<uint8_t> frame) { ReceiveStreamFrame(std::move(frame)); },
        [this] { _listener->OnPeerShutdown(this); });
}

void VAsioPeer::ReceiveStreamFrame(Util::SharedSpan<uint8_t> frame)
{
    constexpr auto portOffset = sizeof(uint32_t) + sizeof(VAsioMsgKind);
    if (_makeUdp && !_remoteUdpPort && frame.size() == portOffset + sizeof(uint16_t)
        && frame.AsSpan().data()[sizeof(uint32_t)] == static_cast<uint8_t>(VAsioMsgKind::UdpPort))
    {
        std::memcpy(&_remoteUdpPort, frame.AsSpan().data() + portOffset, sizeof(_remoteUdpPort));
        ConnectUdp();
        return;
    }
    SerializedMessage message{std::move(frame)};
    DispatchMessage(message);
}

void VAsioPeer::DispatchMessage(SerializedMessage& message)
{
    message.SetProtocolVersion(GetProtocolVersion());
    _peerMetrics->RxBytes(message.GetStorageSize());
    _peerMetrics->RxPacket();
    _listener->OnSocketData(this, message);
}

VAsioPeer::~VAsioPeer()
{
    SILKIT_TRACE_METHOD_(_logger, "()");
}


void VAsioPeer::Shutdown()
{
    _isShuttingDown = true;
    _udp.reset();
    _stream->Shutdown();
}

auto VAsioPeer::GetInfo() const -> const VAsioPeerInfo&
{
    return _info;
}

void VAsioPeer::SetInfo(VAsioPeerInfo peerInfo)
{
    _info = std::move(peerInfo);
    if (_makeUdp && !_udp && VAsioCapabilities{_info.capabilities}.HasCapability(Capabilities::UdpData))
    {
        _udp = _makeUdp([this](std::vector<uint8_t> blob) {
            ReceiveDatagram(std::move(blob));
        });
        const auto port = _udp->Port();
        // A length-prefixed control frame, sent only to peers advertising udp-data-v1.
        const uint32_t size = sizeof(uint32_t) + sizeof(VAsioMsgKind) + sizeof(port);
        std::vector<uint8_t> frame(size);
        std::memcpy(frame.data(), &size, sizeof(size));
        frame[sizeof(size)] = static_cast<uint8_t>(VAsioMsgKind::UdpPort);
        std::memcpy(frame.data() + sizeof(size) + sizeof(VAsioMsgKind), &port, sizeof(port));
        _stream->Send(TransportMessage::FromBlob(std::move(frame)), MessageAggregationKind::Other);
        ConnectUdp();
    }
}


auto VAsioPeer::GetRemoteAddress() const -> std::string
{
    return _stream->GetRemoteAddress();
}

auto VAsioPeer::GetLocalAddress() const -> std::string
{
    return _stream->GetLocalAddress();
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
    const auto aggregationKind = buffer.GetAggregationKind();

    _peerMetrics->TxBytes(buffer.GetStorageSize());
    _peerMetrics->TxPacket();

    auto& transport = TransportFor(buffer.IsDatagramPayloadMessage());
    transport.Send(TransportMessage::FromBlob(buffer.ReleaseStorage()), aggregationKind);
}

void VAsioPeer::SendSilKitMsg(const SharedSerializedMessage& msg, EndpointId remoteIdx)
{
    _peerMetrics->TxBytes(msg.TotalSize());
    _peerMetrics->TxPacket();

    TransportFor(msg.IsDatagramPayloadMessage()).Send(TransportMessage::FromShared(msg, remoteIdx),
                                                      msg.GetAggregationKind());
}

auto VAsioPeer::TransportFor(bool isPayload) -> IDataTransport&
{
    if (isPayload && _udp)
    {
        return *_udp;
    }
    return *_stream;
}

void VAsioPeer::Subscribe(VAsioMsgSubscriber subscriber)
{
    _logger->MakeMessage(Services::Logging::Level::Debug, TopicOf(*this))
        .SetMessage("VAsioTcpPeer: Subscribing to messages of type '{}' on link '{}' from participant '{}'",
                    subscriber.msgTypeName, subscriber.networkName, _info.participantName)
        .Dispatch();
    SendSilKitMsg(SerializedMessage{subscriber});
}

void VAsioPeer::StartAsyncRead()
{
    _stream->StartAsyncRead();
}

void VAsioPeer::EnableAggregation()
{
    _stream->EnableAggregation();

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


#undef SILKIT_TRACE_METHOD_
