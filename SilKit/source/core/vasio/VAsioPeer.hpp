// SPDX-FileCopyrightText: 2022 Vector Informatik GmbH
//
// SPDX-License-Identifier: MIT

#pragma once


#include <atomic>
#include <memory>
#include <string>

#include "core/vasio/IVAsioPeer.hpp"
#include "core/vasio/IUdpTransport.hpp"
#include "core/internal/EndpointAddress.hpp"
#include "core/internal/MessageBuffer.hpp"
#include "core/vasio/ReceiveBlobPool.hpp"
#include "core/vasio/VAsioPeerInfo.hpp"
#include "core/internal/ProtocolVersion.hpp"

#include "core/vasio/io/IIoContext.hpp"
#include "core/vasio/io/IRawByteStream.hpp"

#include "core/vasio/PeerMetrics.hpp"

namespace SilKit {
namespace Core {

class StreamTransport;

class VAsioPeer : public IVAsioPeer
{
public:
    // ----------------------------------------
    // Constructors and Destructor
    VAsioPeer() = delete;
    VAsioPeer(const VAsioPeer& other) = delete;
    VAsioPeer(VAsioPeer&& other) = delete;

    VAsioPeer& operator=(const VAsioPeer& other) = delete;
    VAsioPeer& operator=(VAsioPeer&& other) = delete;

    //! receiveBlobPool must outlive the peer and is only used on the io thread.
    VAsioPeer(IVAsioPeerListener* listener, IIoContext* ioContext, std::unique_ptr<IRawByteStream> stream,
              Services::Logging::ILoggerInternal* logger, std::unique_ptr<VSilKit::IPeerMetrics> metrics,
              ReceiveBlobPool* receiveBlobPool, bool enableUdp = false);

    ~VAsioPeer() override;

public:
    // ----------------------------------------
    // Public Methods
    void SendSilKitMsg(SerializedMessage buffer) override;
    void SendSilKitMsg(const SharedSerializedMessage& msg, EndpointId remoteIdx) override;
    void Subscribe(VAsioMsgSubscriber subscriber) override;

    auto GetInfo() const -> const VAsioPeerInfo& override;
    void SetInfo(VAsioPeerInfo info) override;
    //!< Return the socket address as URI encoded string or throw if not connected
    auto GetRemoteAddress() const -> std::string override;
    auto GetLocalAddress() const -> std::string override;

    void SetSimulationName(const std::string& simulationName) override;
    auto GetSimulationName() const -> const std::string& override;

    void StartAsyncRead() override;

    // IServiceEndpoint
    inline void SetServiceDescriptor(const Core::ServiceDescriptor& serviceDescriptor) override;
    inline auto GetServiceDescriptor() const -> const Core::ServiceDescriptor& override;

    inline void SetProtocolVersion(ProtocolVersion v) override;
    inline auto GetProtocolVersion() const -> ProtocolVersion override;

    void Shutdown() override;

    void EnableAggregation() override;

    void InitializeMetrics(VSilKit::IMetricsManager* manager) override;

private:
    auto TransportFor(bool isPayload) -> IDataTransport&;
    void ConnectUdp();
    void ReceiveStreamFrame(Util::SharedSpan<uint8_t> frame);
    void ReceiveDatagram(std::vector<uint8_t> blob);
    void DispatchMessage(SerializedMessage& message);

    ProtocolVersion _protocolVersion{};
    IVAsioPeerListener* _listener;
    Services::Logging::ILoggerInternal* _logger;
    std::unique_ptr<VSilKit::IPeerMetrics> _peerMetrics;
    VAsioPeerInfo _info;
    std::string _simulationName;
    Core::ServiceDescriptor _serviceDescriptor;
    std::atomic_bool _isShuttingDown{false};

    std::unique_ptr<StreamTransport> _stream;
    UdpTransportFactory _makeUdp;
    std::shared_ptr<IUdpTransport> _udp;
    bool _reportedUdp{false};
    uint16_t _remoteUdpPort{0};
};

// ================================================================================
//  Inline Implementations
// ================================================================================

void VAsioPeer::SetServiceDescriptor(const Core::ServiceDescriptor& serviceDescriptor)
{
    _serviceDescriptor = serviceDescriptor;
}
auto VAsioPeer::GetServiceDescriptor() const -> const Core::ServiceDescriptor&
{
    return _serviceDescriptor;
}

void VAsioPeer::SetProtocolVersion(ProtocolVersion v)
{
    _protocolVersion = std::move(v);
}

auto VAsioPeer::GetProtocolVersion() const -> ProtocolVersion
{
    return _protocolVersion;
}


} // namespace Core
} // namespace SilKit
