// SPDX-FileCopyrightText: 2026 Vector Informatik GmbH
//
// SPDX-License-Identifier: MIT

#pragma once

#include "core/vasio/IDataTransport.hpp"
#include "core/vasio/io/IDatagramSocket.hpp"
#include "services/logging/ILoggerInternal.hpp"

namespace SilKit {
namespace Core {

auto MakeUdpTransport(std::unique_ptr<VSilKit::IDatagramSocket> socket, Services::Logging::ILoggerInternal& logger)
    -> std::shared_ptr<IDataTransport>;

} // namespace Core
} // namespace SilKit
