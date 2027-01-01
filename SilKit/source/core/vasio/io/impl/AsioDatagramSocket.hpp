// SPDX-FileCopyrightText: 2026 Vector Informatik GmbH
//
// SPDX-License-Identifier: MIT

#pragma once

#include "core/vasio/io/IDatagramSocket.hpp"
#include "asio.hpp"
#include <memory>

namespace VSilKit {

auto MakeAsioDatagramSocket(asio::io_context& context, asio::ip::address local, asio::ip::address remote)
    -> std::unique_ptr<IDatagramSocket>;

} // namespace VSilKit
