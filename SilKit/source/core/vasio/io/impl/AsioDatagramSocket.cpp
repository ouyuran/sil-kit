// SPDX-FileCopyrightText: 2026 Vector Informatik GmbH
//
// SPDX-License-Identifier: MIT

#include "core/vasio/io/impl/AsioDatagramSocket.hpp"

#include <array>
#include <sstream>

namespace VSilKit {
namespace {

auto Format(const asio::ip::udp::endpoint& endpoint) -> std::string
{
    std::ostringstream out;
    out << "udp://" << endpoint;
    return out.str();
}

class AsioDatagramSocket final : public IDatagramSocket
{
public:
    AsioDatagramSocket(asio::io_context& context, asio::ip::address local, asio::ip::address remote)
        : _socket{context, {local, 0}}
        , _remote{remote}
    {
    }

    auto LocalPort() const -> uint16_t override { return _socket.local_endpoint().port(); }
    auto LocalEndpoint() const -> std::string override { return Format(_socket.local_endpoint()); }
    auto RemoteEndpoint() const -> std::string override { return Format(_socket.remote_endpoint()); }

    void Connect(uint16_t port) override
    {
        _socket.connect({_remote, port});
        _socket.non_blocking(true);
    }

    auto Send(ConstBufferSequence buffers) -> std::error_code override
    {
        std::array<asio::const_buffer, 2> parts{};
        if (buffers.size() > parts.size())
        {
            return std::make_error_code(std::errc::invalid_argument);
        }
        for (size_t i = 0; i < buffers.size(); ++i)
        {
            parts[i] = asio::const_buffer{buffers[i].GetData(), buffers[i].GetSize()};
        }
        asio::error_code ec;
        _socket.send(parts, 0, ec);
        return ec;
    }

    void Receive(MutableBuffer buffer, std::function<void(std::error_code, size_t)> done) override
    {
        _socket.async_receive(asio::buffer(buffer.GetData(), buffer.GetSize()), std::move(done));
    }

    void Close() override
    {
        asio::error_code ignored;
        _socket.close(ignored);
    }

private:
    asio::ip::udp::socket _socket;
    asio::ip::address _remote;
};

} // namespace

auto MakeAsioDatagramSocket(asio::io_context& context, asio::ip::address local, asio::ip::address remote)
    -> std::unique_ptr<IDatagramSocket>
{
    return std::make_unique<AsioDatagramSocket>(context, local, remote);
}

} // namespace VSilKit
