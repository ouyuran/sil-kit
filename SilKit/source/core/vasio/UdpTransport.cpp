// SPDX-FileCopyrightText: 2026 Vector Informatik GmbH
//
// SPDX-License-Identifier: MIT

#include "core/vasio/UdpTransport.hpp"
#include "services/logging/LoggerMessage.hpp"

namespace SilKit {
namespace Core {

namespace {

class UdpTransport final : public IDataTransport, public std::enable_shared_from_this<UdpTransport>
{
public:
    UdpTransport(std::unique_ptr<VSilKit::IDatagramSocket> socket, Services::Logging::ILoggerInternal& logger)
        : _socket{std::move(socket)}
        , _logger{logger}
    {
    }

    auto GetEndpoints() const -> TransportEndpoints override
    {
        return {_socket->LocalEndpoint(), _socket->RemoteEndpoint()};
    }

    void StartReceive(FrameHandler receive) override
    {
        if (_closed || _receive)
        {
            return;
        }
        _receive = std::move(receive);
        Read();
    }

    void Shutdown() override
    {
        if (!_closed)
        {
            _closed = true;
            _socket->Close();
        }
    }

    auto Send(TransportMessage&& message) -> SendResult override
    {
        if (_closed)
        {
            return SendResult::Closed;
        }
        if (!_receive)
        {
            return SendResult::NotReady;
        }
        if (message.Size() > 65507)
        {
            return SendResult::TooLarge;
        }
        auto buffers = message.Buffers();
        const auto ec = _socket->Send({buffers.data(), buffers.size()});
        std::move(message).Recycle();
        return ec ? SendResult::Failed : SendResult::Accepted;
    }

private:
    void Read()
    {
        // Keep the buffer alive through cancellation without keeping the peer alive.
        _socket->Receive({_buffer->data(), _buffer->size()},
                         [weak = weak_from_this(), buffer = _buffer](std::error_code ec, size_t size) {
            auto self = weak.lock();
            if (!self || self->_closed)
            {
                return;
            }
            if (ec)
            {
                self->Read();
                return;
            }
            std::vector<uint8_t> frame(buffer->begin(), buffer->begin() + size);
            // Rearm before dispatch. A throwing receiver must not strand the socket.
            self->Read();
            try
            {
                self->_receive(Util::SharedSpan<uint8_t>{std::move(frame)});
            }
            catch (const std::exception& ex)
            {
                self->_logger.MakeMessage(Services::Logging::Level::Warn, Services::Logging::Topic::Asio)
                    .SetMessage("Discarding UDP message after receive error: {}", ex.what())
                    .Dispatch();
            }
        });
    }

    using Buffer = std::array<uint8_t, 65536>;
    std::shared_ptr<Buffer> _buffer = std::make_shared<Buffer>();
    std::unique_ptr<VSilKit::IDatagramSocket> _socket;
    Services::Logging::ILoggerInternal& _logger;
    FrameHandler _receive;
    bool _closed{false};
};

} // namespace

auto MakeUdpTransport(std::unique_ptr<VSilKit::IDatagramSocket> socket, Services::Logging::ILoggerInternal& logger)
    -> std::shared_ptr<IDataTransport>
{
    return std::make_shared<UdpTransport>(std::move(socket), logger);
}

} // namespace Core
} // namespace SilKit
