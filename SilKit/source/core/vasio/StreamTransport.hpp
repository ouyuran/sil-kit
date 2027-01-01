// SPDX-FileCopyrightText: 2022 Vector Informatik GmbH
//
// SPDX-License-Identifier: MIT

#pragma once

#include <atomic>
#include <chrono>
#include <deque>
#include <functional>
#include <mutex>

#include "core/vasio/IDataTransport.hpp"
#include "core/vasio/IPeerMetrics.hpp"
#include "core/vasio/ReceiveBlobPool.hpp"
#include "core/vasio/RingBuffer.hpp"
#include "core/vasio/io/IIoContext.hpp"
#include "core/vasio/io/IRawByteStream.hpp"

namespace SilKit {
namespace Core {

// Reliable framing for both TCP and local-domain sockets.
class StreamTransport final
    : public IDataTransport
    , private IRawByteStreamListener
    , private ITimerListener
{
public:
    using FrameHandler = std::function<void(Util::SharedSpan<uint8_t>)>;

    //! Limits for gathering queued messages into one write. A single larger message is written alone.
    static constexpr size_t MaxItemsPerWrite{16};
    static constexpr size_t MaxBytesPerWrite{64 * 1024};

    StreamTransport(IIoContext& ioContext, std::unique_ptr<IRawByteStream> socket,
                    Services::Logging::ILoggerInternal& logger, VSilKit::IPeerMetrics& metrics,
                    ReceiveBlobPool& pool, FrameHandler onFrame, std::function<void()> onShutdown);

    void Send(TransportMessage&& item, MessageAggregationKind aggregationKind) override;
    void StartAsyncRead();
    void Shutdown();
    void EnableAggregation();
    auto GetLocalAddress() const -> std::string;
    auto GetRemoteAddress() const -> std::string;

private:
    using SendItem = TransportMessage;

    void StartAsyncWrite();
    void WriteSomeAsync();
    void ReadSomeAsync();
    void DispatchBuffer();
    void EnqueueSendItem(SendItem item);
    void BuildCurrentSendingBuffers();
    void Aggregate(const SendItem& item);
    void Flush();

private: // IRawByteStreamListener
    void OnAsyncReadSomeDone(IRawByteStream& stream, size_t bytesTransferred) override;
    void OnAsyncWriteSomeDone(IRawByteStream& stream, size_t bytesTransferred) override;
    void OnShutdown(IRawByteStream& stream) override;

    // ITimerListener
    void OnTimerExpired(ITimer& timer) override;

private:
    IIoContext& _ioContext;
    std::unique_ptr<IRawByteStream> _socket;
    Services::Logging::ILoggerInternal& _logger;
    VSilKit::IPeerMetrics& _peerMetrics;
    FrameHandler _onFrame;
    std::function<void()> _onShutdown;
    std::atomic_bool _isShuttingDown{false};

    // receiving
    std::atomic<uint32_t> _currentMsgSize{0u};
    RingBuffer _msgBuffer;
    std::vector<MutableBuffer> _currentReceivingBuffers;
    ReceiveBlobPool& _receiveBlobPool;

    // sending
    mutable std::mutex _sendingQueueMutex;
    std::deque<SendItem> _sendingQueue;
    // NB: _currentSendingBuffers points into _currentSendItems, including their inline arrays, so
    //     move all items into place before building the buffers.
    std::vector<SendItem> _currentSendItems;
    std::vector<ConstBuffer> _currentSendingBuffers;
    std::vector<uint8_t> _aggregatedMessages;

    std::atomic_bool _sending{false};

    bool _useAggregation{false};
    const size_t _aggregationBufferThreshold{100 * 1000};

    // we trigger a flush of aggregated messages, if too much time has passed since the last flush
    std::unique_ptr<ITimer> _flushTimer;
    const std::chrono::milliseconds _flushTimeout{50};
    bool _initialTimerStarted{false};
};

} // namespace Core
} // namespace SilKit
