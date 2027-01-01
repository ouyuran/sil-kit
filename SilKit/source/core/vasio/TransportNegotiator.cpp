// SPDX-FileCopyrightText: 2026 Vector Informatik GmbH
//
// SPDX-License-Identifier: MIT

#include "core/vasio/TransportNegotiator.hpp"
#include "core/vasio/StreamTransport.hpp"
#include "core/vasio/UdpTransport.hpp"
#include "core/vasio/VAsioCapabilities.hpp"

#include <cstring>

namespace SilKit {
namespace Core {

namespace {
constexpr size_t PortOffset = sizeof(uint32_t) + sizeof(VAsioMsgKind);
constexpr uint32_t PortFrameSize = PortOffset + sizeof(uint16_t);
}

TransportNegotiator::TransportNegotiator(TransportOptions options, IIoContext& context,
                                         std::unique_ptr<IRawByteStream> stream,
                                         Services::Logging::ILoggerInternal& logger, VSilKit::IPeerMetrics& metrics,
                                         ReceiveBlobPool& pool, std::function<void()> onShutdown)
    : _logger{logger}
{
    if (options.enableUdp)
    {
        // The primary transport owns the stream for the lifetime of this factory.
        _openSocket = [raw = stream.get()] { return raw->OpenDatagramSocket(); };
    }
    _primary = std::make_shared<StreamTransport>(context, std::move(stream), logger, metrics, pool,
                                                std::move(onShutdown));
    _data = _primary;
}

void TransportNegotiator::SetPeer(const VAsioPeerInfo& info)
{
    if (_closed || !_openSocket || _announced || !VAsioCapabilities{info.capabilities}.HasCapability(Capabilities::UdpData))
    {
        return;
    }
    _pending = _openSocket();
    if (!_pending)
    {
        return;
    }
    const auto port = _pending->LocalPort();
    std::vector<uint8_t> frame(PortFrameSize);
    std::memcpy(frame.data(), &PortFrameSize, sizeof(PortFrameSize));
    frame[sizeof(uint32_t)] = static_cast<uint8_t>(VAsioMsgKind::UdpPort);
    std::memcpy(frame.data() + PortOffset, &port, sizeof(port));
    _announced = _primary->Send(TransportMessage::FromBlob(std::move(frame))) == SendResult::Accepted;
    ActivateDataChannel();
}

void TransportNegotiator::StartReceive(Receiver receiver)
{
    if (_closed || _receiver)
    {
        return;
    }
    _receiver = std::move(receiver);
    _primary->StartReceive([this](Util::SharedSpan<uint8_t> frame) { OnPrimaryFrame(std::move(frame)); });
}

void TransportNegotiator::OnPrimaryFrame(Util::SharedSpan<uint8_t> frame)
{
    const auto* bytes = frame.AsSpan().data();
    if (_openSocket && !_remotePort && frame.size() == PortFrameSize
        && bytes[sizeof(uint32_t)] == static_cast<uint8_t>(VAsioMsgKind::UdpPort))
    {
        // Either the port or the participant announcement may arrive first.
        std::memcpy(&_remotePort, bytes + PortOffset, sizeof(_remotePort));
        ActivateDataChannel();
        return;
    }
    _receiver(std::move(frame), ReceiveChannel::Primary);
}

void TransportNegotiator::ActivateDataChannel()
{
    if (_closed || !_announced || !_remotePort || !_pending)
    {
        return;
    }
    _pending->Connect(_remotePort);
    auto data = MakeUdpTransport(std::move(_pending), _logger);
    data->StartReceive([this](Util::SharedSpan<uint8_t> frame) {
        const auto* bytes = frame.AsSpan().data();
        constexpr size_t header = PortOffset + 2 * sizeof(EndpointId) + sizeof(ParticipantId);
        if (frame.size() < header || !IsMwOrSim(static_cast<VAsioMsgKind>(bytes[sizeof(uint32_t)])))
        {
            return;
        }
        uint32_t length;
        std::memcpy(&length, bytes, sizeof(length));
        if (length != frame.size())
        {
            return;
        }
        _receiver(std::move(frame), ReceiveChannel::DataOnly);
        if (!_reported)
        {
            _reported = true;
            _logger.MakeMessage(Services::Logging::Level::Info, Services::Logging::Topic::Asio)
                .SetMessage("Received UDP simulation data ({} bytes)", length)
                .Dispatch();
        }
    });
    // Publish only after both endpoints are ready. Never retry failed sends on the primary.
    _data = std::move(data);
}

auto TransportNegotiator::For(MessageClass type) const -> IDataTransport&
{
    if (type == MessageClass::Data)
    {
        return *_data;
    }
    return *_primary;
}

void TransportNegotiator::EnableAggregation()
{
    _primary->EnableAggregation();
}

auto TransportNegotiator::GetEndpoints() const -> TransportEndpoints
{
    return _primary->GetEndpoints();
}

void TransportNegotiator::Shutdown()
{
    if (_closed)
    {
        return;
    }
    _closed = true;
    _pending.reset();
    if (_data != _primary)
    {
        _data->Shutdown();
    }
    _primary->Shutdown();
}

} // namespace Core
} // namespace SilKit
