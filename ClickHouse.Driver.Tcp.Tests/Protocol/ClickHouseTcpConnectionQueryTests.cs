using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using ClickHouse.Driver.Compression;
using ClickHouse.Driver.Tcp.Format;
using ClickHouse.Driver.Tcp.Protocol;
using ClickHouse.Driver.Tcp.Tests.Utilities;
using ClickHouse.Driver.Tcp.Types;

namespace ClickHouse.Driver.Tcp.Tests.Protocol;

// Drives QueryAsync over a scripted server stream: the response shapes and failure modes a live server
// can't be made to produce on demand. A real SELECT round-trip is covered by the integration suite.
[TestFixture]
public class ClickHouseTcpConnectionQueryTests
{
    private static readonly CancellationToken None = CancellationToken.None;

    private static readonly ClientHandshakeParameters Handshake = new()
    {
        Username = "default",
    };

    [Test]
    public async Task QueryAsync_DrainsResponse_YieldsRowBearingBlocksAndReturnsToReady()
    {
        byte[] script = Concat(
            await ServerHelloBytesAsync(54476),
            await DataPacketAsync(Array.Empty<ulong>()),   // schema header (0 rows) — not yielded
            await DataPacketAsync(new ulong[] { 1, 2, 3 }),
            await ProgressPacketAsync(),
            await ProfileEventsPacketAsync(),               // always-present block, consumed and discarded
            EndOfStreamPacket());
        using var connection = await ConnectedAsync(script);

        var rows = await MaterializeAsync(connection);

        Assert.Multiple(() =>
        {
            Assert.That(rows, Has.Count.EqualTo(1));
            CollectionAssert.AreEqual(new ulong[] { 1, 2, 3 }, rows[0]);
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
        });
    }

    [Test]
    public async Task QueryAsync_MultipleRowBearingBlocks_YieldsAllInOrder()
    {
        byte[] script = Concat(
            await ServerHelloBytesAsync(54476),
            await DataPacketAsync(new ulong[] { 1, 2 }),
            await DataPacketAsync(new ulong[] { 3, 4 }),
            EndOfStreamPacket());
        using var connection = await ConnectedAsync(script);

        var rows = await MaterializeAsync(connection);

        Assert.Multiple(() =>
        {
            Assert.That(rows, Has.Count.EqualTo(2));
            CollectionAssert.AreEqual(new ulong[] { 1, 2 }, rows[0]);
            CollectionAssert.AreEqual(new ulong[] { 3, 4 }, rows[1]);
        });
    }

    [Test]
    public async Task QueryAsync_ServerExceptionBeforeResponseAndPeerCloses_ThrowsOriginalAndTerminates()
    {
        byte[] script = Concat(
            await ServerHelloBytesAsync(54476),
            await ExceptionPacketAsync(27, "cannot parse setting"));
        using var connection = await ConnectedAsync(script);

        var thrown = Assert.ThrowsAsync<ClickHouseTcpServerException>(async () => await DrainAsync(connection));

        Assert.Multiple(() =>
        {
            Assert.That(thrown.Code, Is.EqualTo(ClickHouseErrorCode.CannotParseInputAssertionFailed));
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Terminated));
            Assert.That(connection.IsReusable, Is.False);
        });
    }

    [Test]
    public async Task QueryAsync_ServerExceptionMidStream_ThrowsAndTerminatesConnection()
    {
        byte[] script = Concat(
            await ServerHelloBytesAsync(54476),
            await DataPacketAsync(new ulong[] { 7 }),
            await ExceptionPacketAsync(241, "memory limit exceeded"));
        using var connection = await ConnectedAsync(script);

        var rows = new List<ulong[]>();
        var thrown = Assert.ThrowsAsync<ClickHouseTcpServerException>(async () =>
        {
            await foreach (Block block in connection.QueryAsync("SELECT 1", cancellationToken: None))
            {
                rows.Add(((IColumn<ulong>)block[0]).Values.ToArray());
            }
        });

        Assert.Multiple(() =>
        {
            Assert.That(thrown.Code, Is.EqualTo(ClickHouseErrorCode.MemoryLimitExceeded));
            Assert.That(thrown.Message, Is.EqualTo("memory limit exceeded"));
            Assert.That(rows, Has.Count.EqualTo(1)); // the block before the exception was still surfaced
            CollectionAssert.AreEqual(new ulong[] { 7 }, rows[0]);
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Terminated));
            Assert.That(connection.IsReusable, Is.False);
        });
    }

    [Test]
    public async Task QueryAsync_UnexpectedPacket_ThrowsProtocolAndTerminates()
    {
        byte[] script = Concat(
            await ServerHelloBytesAsync(54476),
            PacketBytes(ServerPacketType.Pong)); // never valid in a query response
        using var connection = await ConnectedAsync(script);

        Assert.ThrowsAsync<ClickHouseTcpProtocolException>(async () => await DrainAsync(connection));
        Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Terminated));
    }

    [Test]
    public async Task QueryAsync_TransportEndsMidResponse_Terminates()
    {
        // A Data packet type with no block body: the read for the block name hits end of stream.
        byte[] script = Concat(
            await ServerHelloBytesAsync(54476),
            await BytesAsync(w => w.WriteVarUInt((ulong)ServerPacketType.Data)));
        using var connection = await ConnectedAsync(script);

        Assert.ThrowsAsync<ClickHouseTcpConnectionException>(async () => await DrainAsync(connection));
        Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Terminated));
    }

    [Test]
    public async Task QueryAsync_EnumerationAbandonedBeforeEndOfStream_Terminates()
    {
        byte[] script = Concat(
            await ServerHelloBytesAsync(54476),
            await DataPacketAsync(new ulong[] { 1 }),
            await DataPacketAsync(new ulong[] { 2 }),
            EndOfStreamPacket());
        using var connection = await ConnectedAsync(script);

        await foreach (Block block in connection.QueryAsync("SELECT 1", cancellationToken: None))
        {
            _ = block;
            break; // stop after the first block, leaving the response partway read
        }

        Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Terminated));
    }

    [Test]
    public async Task QueryAsync_EnumerationAbandonedBeforeEndOfStream_SendsCancelBeforeTerminating()
    {
        byte[] script = Concat(
            await ServerHelloBytesAsync(54476),
            await DataPacketAsync(new ulong[] { 1 }),
            await DataPacketAsync(new ulong[] { 2 }),
            EndOfStreamPacket());
        var transport = new ScriptedDuplexStream(script);
        using var connection = new ClickHouseTcpConnection(transport, socket: null);
        await connection.HandshakeAsync(Handshake, None);

        var writtenBeforeAbandoning = 0;
        await foreach (Block block in connection.QueryAsync("SELECT 1", cancellationToken: None))
        {
            _ = block;
            writtenBeforeAbandoning = transport.Written.Length;
            break;
        }

        // An incomplete response triggers Cancel before the connection closes.
        // Cancel has no body, so it adds one byte after the request.
        Assert.Multiple(() =>
        {
            Assert.That(transport.Written, Has.Length.EqualTo(writtenBeforeAbandoning + 1));
            AssertCancelSent(transport);
        });
    }

    [Test]
    public async Task QueryAsync_CancelledWhileReadingResponse_SendsCancelBeforeTerminating()
    {
        // The request is flushed, then the first response read blocks.
        var transport = new ScriptedDuplexStream(await ServerHelloBytesAsync(54476), blockWhenExhausted: true);
        using var connection = new ClickHouseTcpConnection(transport, socket: null);
        await connection.HandshakeAsync(Handshake, None);

        using var cts = new CancellationTokenSource();
        Task drain = DrainAsync(connection, cts.Token);
        await cts.CancelAsync();

        Assert.CatchAsync<OperationCanceledException>(async () => await drain);
        Assert.Multiple(() =>
        {
            AssertCancelSent(transport);
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Terminated));
        });
    }

    [Test]
    public async Task QueryAsync_ServerGoesSilentPastReadTimeout_ThrowsTimeoutAndSendsCancel()
    {
        var transport = new ScriptedDuplexStream(await ServerHelloBytesAsync(54476), blockWhenExhausted: true);
        using var connection = new ClickHouseTcpConnection(transport, socket: null, readTimeout: TimeSpan.FromMilliseconds(200));
        await connection.HandshakeAsync(Handshake, None);

        var thrown = Assert.ThrowsAsync<ClickHouseTcpConnectionException>(async () => await DrainAsync(connection));

        Assert.Multiple(() =>
        {
            Assert.That(thrown.Message, Does.Contain("ReadTimeout"));
            Assert.That(thrown.InnerException, Is.TypeOf<TimeoutException>());
            AssertCancelSent(transport);
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Terminated));
        });
    }

    [Test]
    public async Task QueryAsync_CompressedAndTheServerStopsInsideABlock_ThrowsTimeoutNamingReadTimeout()
    {
        // A stalled compressed frame must time out through the underlying transport buffer.
        // The decoder must propagate the timeout failure without reporting a malformed frame.
        byte[] script = Concat(
            await ServerHelloBytesAsync(54476),
            await BytesAsync(w =>
            {
                w.WriteVarUInt((ulong)ServerPacketType.Data);
                w.WriteString(string.Empty); // The envelope is never framed; the frames begin after the table name.
            }));
        var transport = new ScriptedDuplexStream(script, blockWhenExhausted: true);
        using var connection = new ClickHouseTcpConnection(transport, socket: null, Lz4Compressor.Default, readTimeout: TimeSpan.FromMilliseconds(200));
        await connection.HandshakeAsync(Handshake, None);

        var thrown = Assert.ThrowsAsync<ClickHouseTcpConnectionException>(async () => await DrainAsync(connection));

        Assert.Multiple(() =>
        {
            Assert.That(thrown.Message, Does.Contain("ReadTimeout"));
            Assert.That(thrown.InnerException, Is.TypeOf<TimeoutException>());
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Terminated));
        });
    }

    [Test]
    public async Task QueryAsync_CallerCancelsWhileTheTimeoutIsArmed_ReportsCancellationNotTimeout()
    {
        // Use a long read timeout so the caller token triggers cancellation first.
        var transport = new ScriptedDuplexStream(await ServerHelloBytesAsync(54476), blockWhenExhausted: true);
        using var connection = new ClickHouseTcpConnection(transport, socket: null, readTimeout: TimeSpan.FromSeconds(30));
        await connection.HandshakeAsync(Handshake, None);

        using var cts = new CancellationTokenSource();
        Task drain = DrainAsync(connection, cts.Token);
        await cts.CancelAsync();

        Assert.CatchAsync<OperationCanceledException>(async () => await drain);
    }

    [Test]
    public async Task HandshakeAsync_SlowerThanReadTimeout_CompletesBecauseTheTimeoutCoversResponsesOnly()
    {
        // The handshake uses DialTimeout; ReadTimeout must remain inactive during connection establishment.
        var transport = new ScriptedDuplexStream(await ServerHelloBytesAsync(54476), maxChunk: 2, readDelay: TimeSpan.FromMilliseconds(20));
        using var connection = new ClickHouseTcpConnection(transport, socket: null, readTimeout: TimeSpan.FromMilliseconds(50));

        await connection.HandshakeAsync(Handshake, None);

        Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
    }

    [Test]
    public async Task QueryAsync_SecondQueryOnTheSameConnection_RearmsTheTimeoutForItsOwnReads()
    {
        // Verify that successive queries create separate timeout token sources on the same connection.
        byte[] script = Concat(
            await ServerHelloBytesAsync(54476),
            await DataPacketAsync(new ulong[] { 1 }),
            EndOfStreamPacket(),
            await DataPacketAsync(new ulong[] { 2 }),
            EndOfStreamPacket());
        using var connection = new ClickHouseTcpConnection(new ScriptedDuplexStream(script, maxChunk: 1), socket: null, readTimeout: TimeSpan.FromMilliseconds(200));
        await connection.HandshakeAsync(Handshake, None);

        List<ulong[]> first = await MaterializeAsync(connection);
        await Task.Delay(TimeSpan.FromMilliseconds(300));
        List<ulong[]> second = await MaterializeAsync(connection);

        Assert.Multiple(() =>
        {
            CollectionAssert.AreEqual(new ulong[] { 1 }, first[0]);
            CollectionAssert.AreEqual(new ulong[] { 2 }, second[0]);
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
        });
    }

    [Test]
    public async Task QueryAsync_ResponseSlowerOverallThanReadTimeout_CompletesBecauseTheTimeoutMeasuresSilence()
    {
        // Two-byte reads delayed by 20 ms make the query exceed 250 ms in total while each read stays below
        // the timeout. Only reads after the handshake use ReadTimeout.
        byte[] script = Concat(
            await ServerHelloBytesAsync(54476),
            await DataPacketAsync(new ulong[] { 1, 2, 3 }),
            EndOfStreamPacket());
        var transport = new ScriptedDuplexStream(script, maxChunk: 2, readDelay: TimeSpan.FromMilliseconds(20));
        using var connection = new ClickHouseTcpConnection(transport, socket: null, readTimeout: TimeSpan.FromMilliseconds(250));
        await connection.HandshakeAsync(Handshake, None);

        var rows = await MaterializeAsync(connection);

        Assert.Multiple(() =>
        {
            Assert.That(rows, Has.Count.EqualTo(1));
            CollectionAssert.AreEqual(new ulong[] { 1, 2, 3 }, rows[0]);
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
        });
    }

    [Test]
    public async Task QueryAsync_ConsumerHoldsABlockPastReadTimeout_IsNotTreatedAsASilentServer()
    {
        // The read timer must be disarmed while the consumer holds a yielded block.
        // Limit reads to one byte so the handshake cannot prefetch the entire response and bypass timed reads.
        byte[] script = Concat(
            await ServerHelloBytesAsync(54476),
            await DataPacketAsync(new ulong[] { 1 }),
            await DataPacketAsync(new ulong[] { 2 }),
            EndOfStreamPacket());
        using var connection = new ClickHouseTcpConnection(new ScriptedDuplexStream(script, maxChunk: 1), socket: null, readTimeout: TimeSpan.FromMilliseconds(150));
        await connection.HandshakeAsync(Handshake, None);

        var blocks = 0;
        await foreach (Block block in connection.QueryAsync("SELECT 1", cancellationToken: None))
        {
            _ = block;
            blocks++;
            await Task.Delay(TimeSpan.FromMilliseconds(300));
        }

        Assert.Multiple(() =>
        {
            Assert.That(blocks, Is.EqualTo(2));
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
        });
    }

    [Test]
    public async Task QueryAsync_TokenAlreadyCancelled_ThrowsWithoutClaimingConnection()
    {
        var transport = new ScriptedDuplexStream(await ServerHelloBytesAsync(54476));
        using var connection = new ClickHouseTcpConnection(transport, socket: null);
        await connection.HandshakeAsync(Handshake, None);
        byte[] writtenBeforeQuery = transport.Written;

        Assert.ThrowsAsync<OperationCanceledException>(async () =>
        {
            await foreach (Block block in connection.QueryAsync("SELECT 1", cancellationToken: new CancellationToken(canceled: true)))
            {
                _ = block;
            }
        });

        // A pre-cancelled query must not claim the connection or send anything, leaving it Ready and reusable.
        Assert.Multiple(() =>
        {
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
            Assert.That(transport.Written, Is.EqualTo(writtenBeforeQuery));
        });
    }

    [Test]
    public async Task QueryAsync_CancelledBetweenExternalColumns_ClosesWithoutWritingACancelPacket()
    {
        using var cancellation = new CancellationTokenSource();
        using var transport = new CancelAfterWriteStream(await ServerHelloBytesAsync(54476));
        using var connection = new ClickHouseTcpConnection(transport, socket: null);
        await connection.HandshakeAsync(Handshake, None);
        transport.CancelAfterWrite = cancellation;

        string name = $"tcp_external_{Guid.NewGuid():N}";
        using var id = new DisposeSpyColumn<int>("id", "Int32", [1]);
        using var label = new DisposeSpyColumn<string>("label", "String", ["one"]);
        var table = new ClickHouseTcpExternalTable(name, [id, label]);

        // Force a flush after the first column, while the server still expects the second.
        Assert.CatchAsync<OperationCanceledException>(async () =>
        {
            await foreach (Block _ in connection.QueryAsync(
                $"SELECT * FROM {name}", externalTables: [table], flushThresholdBytes: 1, cancellationToken: cancellation.Token))
            {
            }
        });

        Assert.Multiple(() =>
        {
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Terminated));
            Assert.That(transport.RequestWrites, Is.EqualTo(1));
            Assert.That(id.DisposeCount, Is.Zero);
            Assert.That(label.DisposeCount, Is.Zero);
        });
    }

    [Test]
    public async Task QueryAsync_CancelledDuringAnExternalColumn_SkipsRemainingColumnsAndBlocks()
    {
        using var connection = await ConnectedAsync(await ServerHelloBytesAsync(54476));
        using var cancellation = new CancellationTokenSource();
        var reads = new List<int>();
        int RecordRead(int value)
        {
            reads.Add(value);
            if (value == 2)
            {
                cancellation.Cancel();
            }

            return value;
        }

        string name = $"tcp_external_{Guid.NewGuid():N}";
        using var ids = ClickHouseTcpColumn.Create("id", new[] { 1, 2, 3 });
        using var scores = ClickHouseTcpColumn.Create("score", new[] { 10, 20, 30 });
        using var id = new ProjectedColumn<int, int>("Int32", ids, RecordRead);
        using var score = new ProjectedColumn<int, int>("Int32", scores, RecordRead);
        var table = new ClickHouseTcpExternalTable(name, [id, score]);

        // No flush separates the columns. The writer must observe cancellation before it reads any scores.
        Assert.CatchAsync<OperationCanceledException>(async () =>
        {
            await foreach (Block _ in connection.QueryAsync(
                $"SELECT * FROM {name}", externalTables: [table], externalTableMaxRowsPerBlock: 2, cancellationToken: cancellation.Token))
            {
            }
        });

        Assert.That(reads, Is.EqualTo(new[] { 1, 2 }));
    }

    private sealed class CancelAfterWriteStream(byte[] hello) : MemoryStream(hello)
    {
        public CancellationTokenSource CancelAfterWrite { get; set; }

        public int RequestWrites { get; private set; }

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (CancelAfterWrite is not null)
            {
                RequestWrites++;
                CancelAfterWrite.Cancel();
            }

            return ValueTask.CompletedTask;
        }
    }

    [Test]
    public async Task QueryAsync_ParametersOnProtocolWithoutSupport_ThrowsButStaysReady()
    {
        // A revision accepted by the handshake but below the one that introduced query parameters (and at or
        // above the one whose block format the scripted server uses). Passing parameters is a client-side error
        // caught while encoding, before anything is flushed, so the connection must stay Ready and reusable and
        // nothing may reach the socket.
        var transport = new ScriptedDuplexStream(await ServerHelloBytesAsync(54458));
        using var connection = new ClickHouseTcpConnection(transport, socket: null);
        await connection.HandshakeAsync(Handshake, None);
        byte[] writtenBeforeQuery = transport.Written;

        var parameters = new Dictionary<string, string> { ["id"] = "42" };
        Assert.ThrowsAsync<NotSupportedException>(async () =>
        {
            await foreach (Block block in connection.QueryAsync("SELECT {id:UInt64}", parameters: parameters, cancellationToken: None))
            {
                _ = block;
            }
        });

        Assert.Multiple(() =>
        {
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
            Assert.That(transport.Written, Is.EqualTo(writtenBeforeQuery));
        });
    }

    [Test]
    public async Task QueryAsync_AfterPreFlushFailure_ConnectionRemainsUsable()
    {
        // After a client-side encoding failure leaves the connection Ready, a subsequent well-formed query on
        // the same connection must run cleanly — proving the partial packet was discarded, not left buffered.
        byte[] script = Concat(
            await ServerHelloBytesAsync(54458),
            await DataPacketAsync(new ulong[] { 1, 2, 3 }),
            EndOfStreamPacket());
        using var connection = await ConnectedAsync(script);

        var parameters = new Dictionary<string, string> { ["id"] = "42" };
        Assert.ThrowsAsync<NotSupportedException>(async () =>
        {
            await foreach (Block block in connection.QueryAsync("SELECT {id:UInt64}", parameters: parameters, cancellationToken: None))
            {
                _ = block;
            }
        });

        var rows = await MaterializeAsync(connection);

        Assert.Multiple(() =>
        {
            Assert.That(rows, Has.Count.EqualTo(1));
            CollectionAssert.AreEqual(new ulong[] { 1, 2, 3 }, rows[0]);
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
        });
    }

    [Test]
    public async Task QueryAsync_PartUuidsPacket_ConsumedAndStreamStaysAligned()
    {
        // PartUUIDs is valid mid-query under part-level deduplication; the client has no surface for the values
        // yet, so it must consume the body and keep reading the following Data block without desyncing.
        byte[] script = Concat(
            await ServerHelloBytesAsync(54476),
            await PartUuidsPacketAsync(new UInt128[] { 1, 2 }),
            await DataPacketAsync(new ulong[] { 9, 8, 7 }),
            EndOfStreamPacket());
        using var connection = await ConnectedAsync(script);

        var rows = await MaterializeAsync(connection);

        Assert.Multiple(() =>
        {
            Assert.That(rows, Has.Count.EqualTo(1));
            CollectionAssert.AreEqual(new ulong[] { 9, 8, 7 }, rows[0]);
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
        });
    }

    [Test]
    public async Task QueryAsync_BlockColumnCountExceedsMaximum_ThrowsProtocolAndTerminates()
    {
        // A column count beyond the defensive ceiling must be rejected before an array is allocated from it.
        byte[] script = Concat(
            await ServerHelloBytesAsync(54476),
            await BytesAsync(w =>
            {
                w.WriteVarUInt((ulong)ServerPacketType.Data);
                w.WriteString(string.Empty);         // block name
                BlockWriter.WriteBlockInfo(w, BlockInfo.Default);
                w.WriteVarUInt((1UL << 20) + 1);     // num_columns beyond the supported maximum
                w.WriteVarUInt(0);                   // num_rows
            }));
        using var connection = await ConnectedAsync(script);

        Assert.ThrowsAsync<ClickHouseTcpProtocolException>(async () => await DrainAsync(connection));
        Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Terminated));
    }

    [Test]
    public async Task QueryAsync_ProgressHandler_InvokedForEachProgressInWireOrder()
    {
        byte[] script = Concat(
            await ServerHelloBytesAsync(54476),
            await ProgressPacketAsync(),
            await DataPacketAsync(new ulong[] { 5 }),
            await ProgressPacketAsync(),
            EndOfStreamPacket());
        using var connection = await ConnectedAsync(script);

        var progresses = new List<ClickHouseTcpProgress>();
        await DrainAsync(connection, new ClickHouseTcpQueryCallbacks { OnProgress = progresses.Add });

        Assert.Multiple(() =>
        {
            Assert.That(progresses, Has.Count.EqualTo(2));
            Assert.That(progresses[0].Rows, Is.EqualTo(1UL));
            Assert.That(progresses[0].Bytes, Is.EqualTo(2UL));
            Assert.That(progresses[0].TotalRows, Is.EqualTo(3UL));
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
        });
    }

    [Test]
    public async Task QueryAsync_ProfileInfoHandler_InvokedWithDecodedSummary()
    {
        byte[] script = Concat(
            await ServerHelloBytesAsync(54476),
            await ProfileInfoPacketAsync(),
            await DataPacketAsync(new ulong[] { 5 }),
            EndOfStreamPacket());
        using var connection = await ConnectedAsync(script);

        var captured = new List<ClickHouseTcpProfileInfo>();
        await DrainAsync(connection, new ClickHouseTcpQueryCallbacks { OnProfileInfo = captured.Add });

        Assert.Multiple(() =>
        {
            Assert.That(captured, Has.Count.EqualTo(1));
            Assert.That(captured[0].Rows, Is.EqualTo(10UL));
            Assert.That(captured[0].RowsBeforeLimit, Is.EqualTo(50UL));
            Assert.That(captured[0].AppliedLimit, Is.True);
        });
    }

    [Test]
    public async Task QueryAsync_TotalsHandler_ReceivesBlockValidDuringCall()
    {
        byte[] script = Concat(
            await ServerHelloBytesAsync(54476),
            await DataPacketAsync(new ulong[] { 1, 2 }),
            await TotalsPacketAsync(new ulong[] { 99 }),
            EndOfStreamPacket());
        using var connection = await ConnectedAsync(script);

        var totals = new List<ulong[]>();
        // Copy out inside the call, since the block is released as soon as the handler returns.
        await DrainAsync(connection, new ClickHouseTcpQueryCallbacks
        {
            OnTotals = block => totals.Add(((IColumn<ulong>)block[0]).Values.ToArray()),
        });

        Assert.Multiple(() =>
        {
            Assert.That(totals, Has.Count.EqualTo(1));
            CollectionAssert.AreEqual(new ulong[] { 99 }, totals[0]);
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
        });
    }

    [Test]
    public async Task QueryAsync_AllMetadataCallbacks_EachInvokedForItsPacket()
    {
        byte[] script = Concat(
            await ServerHelloBytesAsync(54476),
            await TableColumnsPacketAsync("ext", "a UInt64"),
            await ExtremesPacketAsync(new ulong[] { 0, 100 }),
            await LogPacketAsync(new ulong[] { 7 }),
            await ProfileEventsPacketAsync(),
            await DataPacketAsync(new ulong[] { 42 }),
            EndOfStreamPacket());
        using var connection = await ConnectedAsync(script);

        int extremes = 0;
        int log = 0;
        int profileEvents = 0;
        await DrainAsync(connection, new ClickHouseTcpQueryCallbacks
        {
            OnExtremes = _ => extremes++,
            OnLog = _ => log++,
            OnProfileEvents = _ => profileEvents++,
        });

        // The TableColumns packet in the script has no handler; it must be decoded and discarded without
        // desyncing the stream, so the other handlers still fire and the query completes cleanly.
        Assert.Multiple(() =>
        {
            Assert.That(extremes, Is.EqualTo(1));
            Assert.That(log, Is.EqualTo(1));
            Assert.That(profileEvents, Is.EqualTo(1));
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
        });
    }

    [Test]
    public async Task QueryAsync_MetadataHandlerThrows_PropagatesAndTerminates()
    {
        byte[] script = Concat(
            await ServerHelloBytesAsync(54476),
            await ProgressPacketAsync(),
            await DataPacketAsync(new ulong[] { 1 }),
            EndOfStreamPacket());
        using var connection = await ConnectedAsync(script);

        var boom = new InvalidOperationException("handler failed");
        var thrown = Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await DrainAsync(connection, new ClickHouseTcpQueryCallbacks { OnProgress = _ => throw boom }));

        Assert.Multiple(() =>
        {
            Assert.That(thrown, Is.SameAs(boom));
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Terminated));
        });
    }

    [Test]
    public async Task QueryAsync_BeforeHandshake_ThrowsInvalidOperation()
    {
        using var connection = new ClickHouseTcpConnection(new ScriptedDuplexStream(Array.Empty<byte>()), socket: null);

        Assert.ThrowsAsync<InvalidOperationException>(async () => await DrainAsync(connection));
    }

    [Test]
    public async Task QueryAsync_AfterTerminate_ThrowsObjectDisposed()
    {
        using var connection = await ConnectedAsync(await ServerHelloBytesAsync(54476));
        connection.Terminate();

        Assert.ThrowsAsync<ObjectDisposedException>(async () => await DrainAsync(connection));
    }

    // Cancel is a one-byte packet type with no body; it must be the last byte written.
    private static void AssertCancelSent(ScriptedDuplexStream transport)
        => Assert.That(transport.Written[^1], Is.EqualTo((byte)ClientPacketType.Cancel), "the Cancel packet should be the last thing written");

    private static async Task<ClickHouseTcpConnection> ConnectedAsync(byte[] script)
    {
        var connection = new ClickHouseTcpConnection(new ScriptedDuplexStream(script), socket: null);
        await connection.HandshakeAsync(Handshake, None);
        return connection;
    }

    // Materializes each yielded block's first UInt64 column into an owned array during iteration, since a block
    // is only valid for its iteration (its buffers are released when the enumerator advances).
    private static async Task<List<ulong[]>> MaterializeAsync(ClickHouseTcpConnection connection)
    {
        var rows = new List<ulong[]>();
        await foreach (Block block in connection.QueryAsync("SELECT 1", cancellationToken: None))
        {
            rows.Add(((IColumn<ulong>)block[0]).Values.ToArray());
        }

        return rows;
    }

    // Enumerates the response without reading block contents (for tests that assert an exception or state).
    private static async Task DrainAsync(ClickHouseTcpConnection connection, CancellationToken cancellationToken = default)
    {
        await foreach (Block block in connection.QueryAsync("SELECT 1", cancellationToken: cancellationToken))
        {
            _ = block;
        }
    }

    // Enumerates the response with metadata handlers attached, ignoring the row-bearing blocks themselves.
    private static async Task DrainAsync(ClickHouseTcpConnection connection, ClickHouseTcpQueryCallbacks handlers)
    {
        await foreach (Block block in connection.QueryAsync("SELECT 1", callbacks: handlers, cancellationToken: None))
        {
            _ = block;
        }
    }

    private static Task<byte[]> DataPacketAsync(ulong[] values)
        => BytesAsync(w =>
        {
            w.WriteVarUInt((ulong)ServerPacketType.Data);
            WriteUInt64Block(w, values);
        });

    private static Task<byte[]> PartUuidsPacketAsync(UInt128[] uuids)
        => BytesAsync(w =>
        {
            w.WriteVarUInt((ulong)ServerPacketType.PartUUIDs);
            w.WriteVarUInt((ulong)uuids.Length);
            foreach (UInt128 uuid in uuids)
            {
                w.WriteUInt128(uuid);
            }
        });

    private static Task<byte[]> ProfileEventsPacketAsync()
        => BytesAsync(w =>
        {
            w.WriteVarUInt((ulong)ServerPacketType.ProfileEvents);
            WriteUInt64Block(w, new ulong[] { 42 });
        });

    private static Task<byte[]> TotalsPacketAsync(ulong[] values)
        => BytesAsync(w =>
        {
            w.WriteVarUInt((ulong)ServerPacketType.Totals);
            WriteUInt64Block(w, values);
        });

    private static Task<byte[]> ExtremesPacketAsync(ulong[] values)
        => BytesAsync(w =>
        {
            w.WriteVarUInt((ulong)ServerPacketType.Extremes);
            WriteUInt64Block(w, values);
        });

    private static Task<byte[]> LogPacketAsync(ulong[] values)
        => BytesAsync(w =>
        {
            w.WriteVarUInt((ulong)ServerPacketType.Log);
            WriteUInt64Block(w, values);
        });

    private static Task<byte[]> TableColumnsPacketAsync(string externalTableName, string columnsDescription)
        => BytesAsync(w =>
        {
            w.WriteVarUInt((ulong)ServerPacketType.TableColumns);
            w.WriteString(externalTableName);
            w.WriteString(columnsDescription);
        });

    private static Task<byte[]> ProfileInfoPacketAsync()
        => BytesAsync(w =>
        {
            w.WriteVarUInt((ulong)ServerPacketType.ProfileInfo);
            w.WriteVarUInt(10);   // rows
            w.WriteVarUInt(2);    // blocks
            w.WriteVarUInt(320);  // bytes
            w.WriteBool(true);    // applied_limit
            w.WriteVarUInt(50);   // rows_before_limit
            w.WriteBool(true);    // calculated_rows_before_limit
        });

    private static Task<byte[]> ProgressPacketAsync()
        => BytesAsync(w =>
        {
            w.WriteVarUInt((ulong)ServerPacketType.Progress);
            w.WriteVarUInt(1); // rows
            w.WriteVarUInt(2); // bytes
            w.WriteVarUInt(3); // total_rows
            w.WriteVarUInt(0); // wrote_rows
            w.WriteVarUInt(0); // wrote_bytes
            w.WriteVarUInt(0); // elapsed_ns
        });

    private static Task<byte[]> ExceptionPacketAsync(int code, string message)
        => BytesAsync(w =>
        {
            w.WriteVarUInt((ulong)ServerPacketType.Exception);
            w.WriteInt32(code);
            w.WriteString("DB::Exception");
            w.WriteString(message);
            w.WriteString("stack trace");
            w.WriteBool(false); // has_nested
        });

    private static byte[] EndOfStreamPacket()
        => BytesAsync(w => w.WriteVarUInt((ulong)ServerPacketType.EndOfStream)).GetAwaiter().GetResult();

    private static byte[] PacketBytes(ServerPacketType type)
        => BytesAsync(w => w.WriteVarUInt((ulong)type)).GetAwaiter().GetResult();

    // A block with a single UInt64 column named "x": name, block info, counts, column header, then the values.
    private static void WriteUInt64Block(ClickHouseBinaryWriter writer, ulong[] values)
    {
        writer.WriteString(string.Empty);
        BlockWriter.WriteBlockInfo(writer, BlockInfo.Default);
        writer.WriteVarUInt(1);                    // num_columns
        writer.WriteVarUInt((ulong)values.Length); // num_rows
        writer.WriteString("x");
        writer.WriteString("UInt64");
        writer.WriteBool(false);                   // has_custom_serialization
        foreach (ulong value in values)
        {
            writer.WriteUInt64(value);
        }
    }

    private static Task<byte[]> ServerHelloBytesAsync(int revision) => BytesAsync(w =>
    {
        w.WriteVarUInt((ulong)ServerPacketType.Hello);
        w.WriteString("ClickHouse");
        w.WriteVarUInt(25);
        w.WriteVarUInt(8);
        w.WriteVarUInt((ulong)revision);
        w.WriteString("UTC");
        w.WriteString("clickhouse-server");
        w.WriteVarUInt(0);
    });

    private static async Task<byte[]> BytesAsync(Action<ClickHouseBinaryWriter> write)
    {
        using var ms = new MemoryStream();
        using (var writer = new ClickHouseBinaryWriter(ms))
        {
            write(writer);
            await writer.FlushAsync(None);
        }

        return ms.ToArray();
    }

    private static byte[] Concat(params byte[][] arrays)
    {
        int length = 0;
        foreach (byte[] array in arrays)
        {
            length += array.Length;
        }

        byte[] result = new byte[length];
        int offset = 0;
        foreach (byte[] array in arrays)
        {
            Buffer.BlockCopy(array, 0, result, offset, array.Length);
            offset += array.Length;
        }

        return result;
    }
}
