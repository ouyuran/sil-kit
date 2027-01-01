// SPDX-FileCopyrightText: 2026 Vector Informatik GmbH
//
// SPDX-License-Identifier: MIT

#pragma once

#include "core/vasio/io/util/Buffer.hpp"

#include <functional>
#include <string>
#include <system_error>

namespace VSilKit {

// A socket bound to the same network interface as the control connection.
// The caller owns the receive buffer until the completion handler runs.
struct IDatagramSocket
{
    virtual ~IDatagramSocket() = default;
    virtual auto LocalPort() const -> uint16_t = 0;
    virtual void Connect(uint16_t port) = 0;
    virtual auto LocalEndpoint() const -> std::string = 0;
    virtual auto RemoteEndpoint() const -> std::string = 0;
    virtual auto Send(ConstBufferSequence buffers) -> std::error_code = 0;
    virtual void Receive(MutableBuffer buffer, std::function<void(std::error_code, size_t)> done) = 0;
    virtual void Close() = 0;
};

} // namespace VSilKit
