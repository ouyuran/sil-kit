// SPDX-FileCopyrightText: 2026 Vector Informatik GmbH
//
// SPDX-License-Identifier: MIT

#include "core/vasio/IUdpTransport.hpp"
#include "core/internal/MessageBuffer.hpp"
#include "core/vasio/io/impl/AsioGenericRawByteStream.hpp"
#include "services/logging/LoggerMessage.hpp"

namespace SilKit {
namespace Core {
namespace {

// A connected UDP socket filters datagrams by the IP and port of this peer.
// The stream and the datagram socket run on the same IO thread.
class UdpTransport final : public IUdpTransport, public std::enable_shared_from_this<UdpTransport>
{
public:
    UdpTransport(const VSilKit::AsioGenericRawByteStream::IpEndpoints& endpoints,
                 Services::Logging::ILoggerInternal& logger, DatagramHandler receive)
        : _address{endpoints.remote}
        , _socket{endpoints.context, {endpoints.local, 0}}
        , _logger{logger}
        , _receive{std::move(receive)}
    {
    }

    auto Port() const -> uint16_t override
    {
        return _socket.local_endpoint().port();
    }

    void Connect(uint16_t port) override
    {
        _socket.connect({_address, port});
        _socket.non_blocking(true);
        _connected = true;
        Read();
    }

    void Send(TransportMessage&& message, MessageAggregationKind) override
    {
        SendDatagram(message);
        if (!message.ownedBody.empty())
        {
            RecycleSerializationBuffer(std::move(message.ownedBody));
        }
    }

private:
    void SendDatagram(const TransportMessage& message)
    {
        // A single nonblocking send. Never queue, fragment or retry a lost packet.
        const auto size = message.Size();
        asio::error_code ec;
        if (_connected && size <= 65507)
        {
            const auto shared = message.sharedBody.AsSpan();
            const asio::const_buffer header{message.inlineData.data(), message.inlineSize};
            const asio::const_buffer body = message.ownedBody.empty()
                                                ? asio::const_buffer{shared.data(), shared.size()}
                                                : asio::buffer(message.ownedBody);
            _socket.send(std::array<asio::const_buffer, 2>{header, body}, 0, ec);
            if (!ec)
            {
                return;
            }
        }
        if (_connected && !_warned)
        {
            _warned = true;
            _logger.MakeMessage(Services::Logging::Level::Warn, Services::Logging::Topic::Asio)
                .SetMessage("Dropped UDP message ({} bytes): {}", size, ec ? ec.message() : "datagram too large")
                .Dispatch();
        }
    }

    void Read()
    {
        // Only the buffer needs to survive cancellation when the peer is destroyed.
        _socket.async_receive(asio::buffer(*_buffer),
            [weak = weak_from_this(), buffer = _buffer](asio::error_code ec, size_t size) {
                auto self = weak.lock();
                if (!self || ec == asio::error::operation_aborted)
                {
                    return;
                }
                if (!ec)
                {
                    self->_receive({buffer->begin(), buffer->begin() + size});
                }
                self->Read();
            });
    }

    asio::ip::address _address;
    asio::ip::udp::socket _socket;
    using Buffer = std::array<uint8_t, 65536>;
    std::shared_ptr<Buffer> _buffer = std::make_shared<Buffer>();
    Services::Logging::ILoggerInternal& _logger;
    DatagramHandler _receive;
    bool _connected{false};
    bool _warned{false};
};

} // namespace

auto MakeUdpTransportFactory(IRawByteStream& stream, Services::Logging::ILoggerInternal& logger)
    -> UdpTransportFactory
{
    auto* asioStream = dynamic_cast<VSilKit::AsioGenericRawByteStream*>(&stream);
    if (!asioStream)
    {
        return {};
    }
    const auto endpoints = asioStream->GetIpEndpoints();
    if (!endpoints)
    {
        return {};
    }
    return [addresses = *endpoints, &logger](DatagramHandler receive) {
        return std::make_shared<UdpTransport>(addresses, logger, std::move(receive));
    };
}

} // namespace Core
} // namespace SilKit
