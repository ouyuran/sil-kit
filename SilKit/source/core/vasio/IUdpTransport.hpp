// SPDX-FileCopyrightText: 2026 Vector Informatik GmbH
//
// SPDX-License-Identifier: MIT

#pragma once

#include <functional>

#include "core/vasio/IDataTransport.hpp"
#include "core/vasio/io/IRawByteStream.hpp"
#include "services/logging/ILoggerInternal.hpp"

namespace SilKit {
namespace Core {

// Only UDP needs a port exchange over the existing control stream.
struct IUdpTransport : IDataTransport
{
    virtual auto Port() const -> uint16_t = 0;
    virtual void Connect(uint16_t port) = 0;
};

using DatagramHandler = std::function<void(std::vector<uint8_t>)>;

using UdpTransportFactory = std::function<std::shared_ptr<IUdpTransport>(DatagramHandler)>;

auto MakeUdpTransportFactory(IRawByteStream& stream, Services::Logging::ILoggerInternal& logger)
    -> UdpTransportFactory;

} // namespace Core
} // namespace SilKit
