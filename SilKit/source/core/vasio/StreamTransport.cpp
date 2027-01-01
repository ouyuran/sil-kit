// SPDX-FileCopyrightText: 2022 Vector Informatik GmbH
//
// SPDX-License-Identifier: MIT

#include "core/vasio/StreamTransport.hpp"

#include <cstring>
#include "core/vasio/io/util/TracingMacros.hpp"
#include "services/logging/LoggerMessage.hpp"
#include "util/Assert.hpp"

#if SILKIT_ENABLE_TRACING_INSTRUMENTATION_VAsioPeer
#define SILKIT_TRACE_METHOD_(logger, ...) SILKIT_TRACE_METHOD(logger, __VA_ARGS__)
#else
#define SILKIT_TRACE_METHOD_(...)
#endif


namespace SilKit {
namespace Core {

StreamTransport::StreamTransport(IIoContext& ioContext, std::unique_ptr<IRawByteStream> socket,
                                 Services::Logging::ILoggerInternal& logger, VSilKit::IPeerMetrics& metrics,
                                 ReceiveBlobPool& pool, FrameHandler onFrame, std::function<void()> onShutdown)
    : _ioContext{ioContext}
    , _socket{std::move(socket)}
    , _logger{logger}
    , _peerMetrics{metrics}
    , _onFrame{std::move(onFrame)}
    , _onShutdown{std::move(onShutdown)}
    , _msgBuffer{4096}
    , _receiveBlobPool{pool}
{
    _socket->SetListener(*this);

    // set up timer (guarantees working communication in case of message aggregation)
    _flushTimer = _ioContext.MakeTimer();
    _flushTimer->SetListener(*this);
}

void StreamTransport::Shutdown()
{
    _isShuttingDown = true;

    {
        std::unique_lock<decltype(_sendingQueueMutex)> lock{_sendingQueueMutex};
        _sendingQueue.clear();
    }

    _socket->Shutdown();
    _flushTimer->Shutdown();
}


auto StreamTransport::GetRemoteAddress() const -> std::string
{
    return _socket->GetRemoteEndpoint();
}

auto StreamTransport::GetLocalAddress() const -> std::string
{
    return _socket->GetLocalEndpoint();
}

void StreamTransport::Send(TransportMessage&& item, MessageAggregationKind aggregationKind)
{
    if (_useAggregation && aggregationKind == MessageAggregationKind::UserDataMessage)
    {
        Aggregate(item);
    }
    else if (_useAggregation && aggregationKind == MessageAggregationKind::FlushAggregationMessage)
    {
        Aggregate(item); // don't forget to send (current) time sync message
        Flush();
    }
    else
    {
        // NB: must not overtake the aggregated messages sent before it
        if (_useAggregation && !_aggregatedMessages.empty())
        {
            Flush();
        }
        EnqueueSendItem(std::move(item));
    }
}

void StreamTransport::EnqueueSendItem(SendItem item)
{
    // Prevent sending when shutting down
    if (!_isShuttingDown && _socket != nullptr)
    {
        std::unique_lock<std::mutex> lock{_sendingQueueMutex};

        _sendingQueue.emplace_back(std::move(item));

        _peerMetrics.TxQueueSize(_sendingQueue.size());

        lock.unlock();

        _ioContext.Dispatch([this] { StartAsyncWrite(); });
    }
}

void StreamTransport::BuildCurrentSendingBuffers()
{
    _currentSendingBuffers.clear();

    for (const auto& item : _currentSendItems)
    {
        if (item.inlineSize > 0)
        {
            _currentSendingBuffers.emplace_back(item.inlineData.data(), item.inlineSize);
        }

        if (!item.ownedBody.empty())
        {
            _currentSendingBuffers.emplace_back(item.ownedBody.data(), item.ownedBody.size());
        }
        else
        {
            const auto body = item.sharedBody.AsSpan();
            if (!body.empty())
            {
                _currentSendingBuffers.emplace_back(body.data(), body.size());
            }
        }
    }
}

void StreamTransport::Aggregate(const SendItem& item)
{
    // start initial timer
    // NB: resetting timer in every Aggregate() is costly
    if (!_initialTimerStarted)
    {
        _flushTimer->AsyncWaitFor(_flushTimeout);
        _initialTimerStarted = true;
    }

    if (item.inlineSize > 0)
    {
        _aggregatedMessages.insert(_aggregatedMessages.end(), item.inlineData.begin(),
                                   item.inlineData.begin() + static_cast<std::ptrdiff_t>(item.inlineSize));
    }

    if (!item.ownedBody.empty())
    {
        _aggregatedMessages.insert(_aggregatedMessages.end(), item.ownedBody.begin(), item.ownedBody.end());
    }
    else
    {
        const auto body = item.sharedBody.AsSpan();
        _aggregatedMessages.insert(_aggregatedMessages.end(), body.begin(), body.end());
    }

    // ensure that the aggregation buffer does not exceed a certain size
    if (_aggregatedMessages.size() > _aggregationBufferThreshold)
    {
        _logger.MakeMessage(Services::Logging::Level::Debug, Services::Logging::Topic::Asio)
            .SetMessage("StreamTransport: Automated flush of aggregation buffer has been triggered, since the "
                        "maximum buffer size of {}Byte has been exceeded.",
                        _aggregationBufferThreshold)
            .Dispatch();
        Flush();
    }
}

void StreamTransport::Flush()
{
    decltype(_aggregatedMessages) blob;
    blob.swap(_aggregatedMessages);
    EnqueueSendItem(TransportMessage::FromBlob(std::move(blob)));

    // reset timer when flush is triggered
    _flushTimer->AsyncWaitFor(_flushTimeout);
}

void StreamTransport::StartAsyncWrite()
{
    if (_sending)
        return;

    std::unique_lock<std::mutex> lock{_sendingQueueMutex};
    if (_sendingQueue.empty())
    {
        return;
    }

    _sending = true;

    size_t size{0};
    do
    {
        size += _sendingQueue.front().Size();
        _currentSendItems.push_back(std::move(_sendingQueue.front()));
        _sendingQueue.pop_front();
    } while (!_sendingQueue.empty() && _currentSendItems.size() < MaxItemsPerWrite
             && size + _sendingQueue.front().Size() <= MaxBytesPerWrite);
    lock.unlock();

    BuildCurrentSendingBuffers();
    WriteSomeAsync();
}

void StreamTransport::WriteSomeAsync()
{
    _socket->AsyncWriteSome(ConstBufferSequence{_currentSendingBuffers.data(), _currentSendingBuffers.size()});
}

void StreamTransport::StartAsyncRead()
{
    _currentMsgSize = 0u;

    ReadSomeAsync();
}

void StreamTransport::ReadSomeAsync()
{
    SILKIT_ASSERT(_msgBuffer.Capacity() - _msgBuffer.Size() > 0);

    _currentReceivingBuffers.clear();
    _msgBuffer.GetWritingBuffers(_currentReceivingBuffers);

    _socket->AsyncReadSome(MutableBufferSequence{_currentReceivingBuffers.data(), _currentReceivingBuffers.size()});
}

void StreamTransport::DispatchBuffer()
{
    while (true)
    {
        if (_currentMsgSize == 0)
        {
            if (_isShuttingDown)
            {
                break;
            }
            if (_msgBuffer.Size() >= sizeof(uint32_t))
            {
                std::array<uint8_t, sizeof(uint32_t)> msgSizeInBytes{};
                if (!_msgBuffer.Peek(SilKit::Util::MakeSpan(msgSizeInBytes)))
                {
                    throw SilKitError("Reading message size from ring buffer failed.");
                }
                uint32_t msgSize{0};
                std::memcpy(&msgSize, msgSizeInBytes.data(), sizeof(msgSize));
                _currentMsgSize = msgSize;
            }
            else
            {
                // not enough data to even determine the message size...
                // restart the async read operation
                ReadSomeAsync();
                break;
            }
        }

        // validate the received size
        if (_currentMsgSize == 0 || _currentMsgSize > 1024 * 1024 * 1024)
        {
            _logger.MakeMessage(Services::Logging::Level::Error, Services::Logging::Topic::Asio)
                .SetMessage("Received invalid Message Size: {}", _currentMsgSize.load())
                .Dispatch();
            Shutdown();
            break;
        }


        if (_msgBuffer.Size() < _currentMsgSize)
        {
            // Make the buffer large enough and wait until we have more data.
            if (_msgBuffer.Capacity() < _currentMsgSize)
            {
                _msgBuffer.Reserve(_currentMsgSize);
            }

            ReadSomeAsync();
            break;
        }
        else
        {
            // NB: linearised into a shared blob, so that deserialized payloads can alias it.
            const size_t blobSize = _currentMsgSize;
            auto currentMsg = _receiveBlobPool.Acquire(blobSize);

            // NB: a pooled blob may be larger than this message, so read and view exactly the
            //     message's bytes rather than the whole buffer.
            if (!_msgBuffer.Read(SilKit::Util::Span<uint8_t>{currentMsg->data(), blobSize}))
            {
                throw SilKitError("Reading data from ring buffer failed.");
            }
            _currentMsgSize = 0u;
            _onFrame(Util::SharedSpan<uint8_t>{std::move(currentMsg)}.Subspan(0, blobSize));
        }
    }
}

void StreamTransport::OnAsyncReadSomeDone(IRawByteStream& stream, size_t bytesTransferred)
{
    (void)stream;
    SILKIT_TRACE_METHOD_(&_logger, "({}, {})", static_cast<const void*>(&stream), bytesTransferred);

    _msgBuffer.AdvanceWPos(bytesTransferred);
    DispatchBuffer();
}


void StreamTransport::OnAsyncWriteSomeDone(IRawByteStream& stream, size_t bytesTransferred)
{
    (void)stream;
    SILKIT_TRACE_METHOD_(&_logger, "({}, {})", static_cast<const void*>(&stream), bytesTransferred);

    // Consume the transferred bytes across the buffer sequence: drop the buffers that were
    // written in full and slice the prefix off a partially written one.
    size_t remaining = bytesTransferred;
    auto it = _currentSendingBuffers.begin();
    while (it != _currentSendingBuffers.end() && remaining > 0)
    {
        if (remaining >= it->GetSize())
        {
            remaining -= it->GetSize();
            ++it;
        }
        else
        {
            it->SliceOff(remaining);
            remaining = 0;
        }
    }
    _currentSendingBuffers.erase(_currentSendingBuffers.begin(), it);

    if (!_currentSendingBuffers.empty())
    {
        WriteSomeAsync();
        return;
    }

    // release the bodies as soon as they have been written
    _currentSendItems.clear();
    _sending = false;
    StartAsyncWrite();
}


void StreamTransport::OnShutdown(IRawByteStream& stream)
{
    (void)stream;
    SILKIT_TRACE_METHOD_(&_logger, "({})", static_cast<const void*>(&stream));

    // The callback may destroy this transport.
    auto onShutdown = std::move(_onShutdown);
    onShutdown();
}

void StreamTransport::OnTimerExpired(ITimer& timer)
{
    (void)timer;
    SILKIT_TRACE_METHOD_(&_logger, "({})", static_cast<const void*>(&timer));

    if (!_aggregatedMessages.empty())
    {
        _logger.MakeMessage(Services::Logging::Level::Warn, Services::Logging::Topic::Asio)
            .SetMessage("StreamTransport: Automated flush of aggregation buffer has been triggered, since the "
                "maximum allowed time step duration of {}milliseconds has been exceeded. Consider switching off the "
                "message aggregation via the config option 'EnableMessageAggregation'.",
                _flushTimeout.count())
            .Dispatch();
        Flush();
    }
}

void StreamTransport::EnableAggregation()
{
    _useAggregation = true;
}

} // namespace Core
} // namespace SilKit

#undef SILKIT_TRACE_METHOD_
