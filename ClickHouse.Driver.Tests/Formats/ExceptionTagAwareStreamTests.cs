using System;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using ClickHouse.Driver.Formats;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Formats;

public class ExceptionTagAwareStreamTests
{
    private const string TestToken = "PU1FNUFH98";

    [Test]
    public void Constructor_ValidatesNullStream()
    {
        Assert.Throws<System.ArgumentNullException>(() => new ExceptionTagAwareStream(null, TestToken));
    }

    [Test]
    public void Constructor_ValidatesNullTag()
    {
        using var ms = new MemoryStream();
        Assert.Throws<System.ArgumentException>(() => new ExceptionTagAwareStream(ms, null));
    }

    [Test]
    public void Constructor_ValidatesEmptyTag()
    {
        using var ms = new MemoryStream();
        Assert.Throws<System.ArgumentException>(() => new ExceptionTagAwareStream(ms, ""));
    }

    [Test]
    public void Read_PassesThroughToInnerStream()
    {
        var data = new byte[] { 1, 2, 3, 4, 5 };
        using var ms = new MemoryStream(data);
        using var stream = new ExceptionTagAwareStream(ms, TestToken);

        var buffer = new byte[5];
        int bytesRead = stream.Read(buffer, 0, 5);

        Assert.That(bytesRead, Is.EqualTo(5));
        Assert.That(buffer, Is.EqualTo(data));
    }

    [Test]
    public void ReadByte_PassesThroughToInnerStream()
    {
        var data = new byte[] { 42, 43, 44 };
        using var ms = new MemoryStream(data);
        using var stream = new ExceptionTagAwareStream(ms, TestToken);

        Assert.That(stream.ReadByte(), Is.EqualTo(42));
        Assert.That(stream.ReadByte(), Is.EqualTo(43));
        Assert.That(stream.ReadByte(), Is.EqualTo(44));
        Assert.That(stream.ReadByte(), Is.EqualTo(-1)); // EOF
    }

    [Test]
    public void TryExtractMidStreamException_ReturnsNull_WhenNoMarkerPresent()
    {
        var data = Encoding.UTF8.GetBytes("Some random data without any exception markers");
        using var ms = new MemoryStream(data);
        using var stream = new ExceptionTagAwareStream(ms, TestToken);

        // Read all data
        var buffer = new byte[data.Length];
        _ = stream.Read(buffer, 0, buffer.Length);

        var result = stream.TryExtractMidStreamException();
        Assert.That(result, Is.Null);
    }

    [Test]
    public void TryExtractMidStreamException_ReturnsNull_WhenBufferTooSmall()
    {
        var data = new byte[] { 1, 2, 3 }; // Too small to contain 23-byte marker
        using var ms = new MemoryStream(data);
        using var stream = new ExceptionTagAwareStream(ms, TestToken);

        var buffer = new byte[data.Length];
        _ = stream.Read(buffer, 0, buffer.Length);

        var result = stream.TryExtractMidStreamException();
        Assert.That(result, Is.Null);
    }

    [Test]
    public void TryExtractMidStreamException_DetectsMarker_WithCompleteFormat()
    {
        // Format: __exception__TOKEN\n<message>\n<size> TOKEN__exception__
        var message = "Test error message";
        var exceptionData = $"__exception__{TestToken}\n{message}\n{message.Length} {TestToken}__exception__";
        var data = Encoding.UTF8.GetBytes("Some data before" + exceptionData);

        using var ms = new MemoryStream(data);
        using var stream = new ExceptionTagAwareStream(ms, TestToken);

        var buffer = new byte[data.Length];
        _ = stream.Read(buffer, 0, buffer.Length);

        var result = stream.TryExtractMidStreamException();

        Assert.That(result, Is.Not.Null);
        Assert.That(result.Message, Is.EqualTo("Test error message"));
    }

    [Test]
    public void TryExtractMidStreamException_DetectsMarker_WithServerCrlfFraming()
    {
        // Real ClickHouse (>= 25.11) frames the in-band block with a CRLF between the
        // "__exception__" literal and the tag, which the contiguous fixtures do not cover:
        // "\r\n__exception__\r\n<tag>\r\n<message>\n<len> <tag>\r\n__exception__\r\n".
        var message = "Code: 395. DB::Exception: boom mid stream";
        var messageLength = Encoding.UTF8.GetByteCount(message);
        var exceptionData =
            $"\r\n__exception__\r\n{TestToken}\r\n{message}\n{messageLength} {TestToken}\r\n__exception__\r\n";
        var data = Encoding.UTF8.GetBytes("some rows before" + exceptionData);

        using var ms = new MemoryStream(data);
        using var stream = new ExceptionTagAwareStream(ms, TestToken);

        var buffer = new byte[data.Length];
        _ = stream.Read(buffer, 0, buffer.Length);

        var result = stream.TryExtractMidStreamException();

        Assert.That(result, Is.Not.Null);
        Assert.That(result.Message, Is.EqualTo(message));
        Assert.That(result.ErrorCode, Is.EqualTo(395));
    }

    [Test]
    public void TryExtractMidStreamException_DetectsMarker_WithMultilineMessage()
    {
        var message = "Error on line 1\nMore details on line 2\nAnd line 3";
        var messageLength = Encoding.UTF8.GetByteCount(message);
        var exceptionData = $"__exception__{TestToken}\n{message}\n{messageLength} {TestToken}__exception__";
        var data = Encoding.UTF8.GetBytes(exceptionData);

        using var ms = new MemoryStream(data);
        using var stream = new ExceptionTagAwareStream(ms, TestToken);

        var buffer = new byte[data.Length];
        _ = stream.Read(buffer, 0, buffer.Length);

        var result = stream.TryExtractMidStreamException();

        Assert.That(result, Is.Not.Null);
        Assert.That(result.Message, Is.EqualTo(message));
    }

    [Test]
    public void TryExtractMidStreamException_ExtractsMessage_WithoutClosingMarker()
    {
        // Incomplete format - no closing marker
        var exceptionData = $"__exception__{TestToken}\nPartial error message";
        var data = Encoding.UTF8.GetBytes(exceptionData);

        using var ms = new MemoryStream(data);
        using var stream = new ExceptionTagAwareStream(ms, TestToken);

        var buffer = new byte[data.Length];
        _ = stream.Read(buffer, 0, buffer.Length);

        var result = stream.TryExtractMidStreamException();

        Assert.That(result, Is.Not.Null);
        Assert.That(result.Message, Is.EqualTo("Partial error message"));
    }

    [Test]
    public void TryExtractMidStreamException_ParsesErrorCode()
    {
        var message = "Code: 123. Error message here";
        var exceptionData = $"__exception__{TestToken}\n{message}\n{message.Length} {TestToken}__exception__";
        var data = Encoding.UTF8.GetBytes(exceptionData);

        using var ms = new MemoryStream(data);
        using var stream = new ExceptionTagAwareStream(ms, TestToken);

        var buffer = new byte[data.Length];
        _ = _ = stream.Read(buffer, 0, buffer.Length);

        var result = stream.TryExtractMidStreamException();

        Assert.That(result, Is.Not.Null);
        Assert.That(result.ErrorCode, Is.EqualTo(123));
    }

    [Test]
    public void RingBuffer_RecordsBytes_FromBulkRead()
    {
        var prefix = new byte[100];
        var message = "Bulk read error";
        var exceptionData = $"__exception__{TestToken}\n{message}\n{message.Length} {TestToken}__exception__";
        var data = new byte[prefix.Length + Encoding.UTF8.GetByteCount(exceptionData)];
        Array.Copy(prefix, 0, data, 0, prefix.Length);
        Encoding.UTF8.GetBytes(exceptionData, 0, exceptionData.Length, data, prefix.Length);

        using var ms = new MemoryStream(data);
        using var stream = new ExceptionTagAwareStream(ms, TestToken);

        // Read all at once
        var buffer = new byte[data.Length];
        _ = stream.Read(buffer, 0, buffer.Length);

        var result = stream.TryExtractMidStreamException();

        Assert.That(result, Is.Not.Null);
        Assert.That(result.Message, Is.EqualTo("Bulk read error"));
    }

    [Test]
    public void RingBuffer_RecordsBytes_FromByteByByteRead()
    {
        var message = "Byte by byte error";
        var exceptionData = $"__exception__{TestToken}\n{message}\n{message.Length} {TestToken}__exception__";
        var data = Encoding.UTF8.GetBytes(exceptionData);

        using var ms = new MemoryStream(data);
        using var stream = new ExceptionTagAwareStream(ms, TestToken);

        // Read byte by byte
        while (stream.ReadByte() != -1) { }

        var result = stream.TryExtractMidStreamException();

        Assert.That(result, Is.Not.Null);
        Assert.That(result.Message, Is.EqualTo("Byte by byte error"));
    }

    [Test]
    public void RingBuffer_WrapsCorrectly_WhenOverflowing()
    {
        // Create data larger than 4KB buffer
        var prefix = new byte[5000]; // More than 4KB
        var message = "Overflow test error";
        var exceptionData = $"__exception__{TestToken}\n{message}\n{message.Length} {TestToken}__exception__";
        var suffix = Encoding.UTF8.GetBytes(exceptionData);

        var data = new byte[prefix.Length + suffix.Length];
        Array.Copy(prefix, 0, data, 0, prefix.Length);
        Array.Copy(suffix, 0, data, prefix.Length, suffix.Length);

        using var ms = new MemoryStream(data);
        using var stream = new ExceptionTagAwareStream(ms, TestToken);

        // Read all data - buffer should wrap
        var buffer = new byte[data.Length];
        _ = stream.Read(buffer, 0, buffer.Length);

        var result = stream.TryExtractMidStreamException();

        Assert.That(result, Is.Not.Null);
        Assert.That(result.Message, Is.EqualTo("Overflow test error"));
    }

    // ----- Read(Span<byte>) — must record into the ring buffer exactly as the byte[] overload does,
    // otherwise mid-stream exception detection silently stops working on span reads. -----

    [Test]
    public void ReadSpan_PassesThroughToInnerStream()
    {
        var data = new byte[] { 1, 2, 3, 4, 5 };
        using var ms = new MemoryStream(data);
        using var stream = new ExceptionTagAwareStream(ms, TestToken);

        Span<byte> buffer = new byte[5];
        int bytesRead = stream.Read(buffer);

        Assert.That(bytesRead, Is.EqualTo(5));
        Assert.That(buffer.ToArray(), Is.EqualTo(data));
    }

    [Test]
    public void RingBuffer_RecordsBytes_FromSpanRead()
    {
        var prefix = new byte[100];
        var message = "Span read error";
        var exceptionData = $"__exception__{TestToken}\n{message}\n{message.Length} {TestToken}__exception__";
        var data = new byte[prefix.Length + Encoding.UTF8.GetByteCount(exceptionData)];
        Array.Copy(prefix, 0, data, 0, prefix.Length);
        Encoding.UTF8.GetBytes(exceptionData, 0, exceptionData.Length, data, prefix.Length);

        using var ms = new MemoryStream(data);
        using var stream = new ExceptionTagAwareStream(ms, TestToken);

        _ = stream.Read(new byte[data.Length].AsSpan());

        var result = stream.TryExtractMidStreamException();

        Assert.That(result, Is.Not.Null);
        Assert.That(result.Message, Is.EqualTo("Span read error"));
    }

    [Test]
    public void RingBuffer_WrapsCorrectly_FromSpanRead()
    {
        // Exceeds the 4 KiB ring buffer, so the span path must handle the wrap branch too.
        var prefix = new byte[5000];
        var message = "Span overflow error";
        var suffix = Encoding.UTF8.GetBytes(
            $"__exception__{TestToken}\n{message}\n{message.Length} {TestToken}__exception__");

        var data = new byte[prefix.Length + suffix.Length];
        Array.Copy(prefix, 0, data, 0, prefix.Length);
        Array.Copy(suffix, 0, data, prefix.Length, suffix.Length);

        using var ms = new MemoryStream(data);
        using var stream = new ExceptionTagAwareStream(ms, TestToken);

        // Small spans so the ring buffer wraps repeatedly instead of taking the single-copy shortcut.
        Span<byte> chunk = new byte[64];
        while (stream.Read(chunk) > 0)
        {
        }

        var result = stream.TryExtractMidStreamException();

        Assert.That(result, Is.Not.Null);
        Assert.That(result.Message, Is.EqualTo("Span overflow error"));
    }

    [Test]
    public void RingBuffer_SpanAndArrayReads_ExtractIdenticalException()
    {
        var message = "Interleaved error";
        var data = Encoding.UTF8.GetBytes(
            new string('x', 200) +
            $"__exception__{TestToken}\n{message}\n{message.Length} {TestToken}__exception__");

        // Same payload, one stream driven through spans and one through arrays: both must detect it.
        using var spanInner = new MemoryStream(data);
        using var spanStream = new ExceptionTagAwareStream(spanInner, TestToken);
        Span<byte> spanChunk = new byte[7];
        while (spanStream.Read(spanChunk) > 0)
        {
        }

        using var arrayInner = new MemoryStream(data);
        using var arrayStream = new ExceptionTagAwareStream(arrayInner, TestToken);
        var arrayChunk = new byte[7];
        while (arrayStream.Read(arrayChunk, 0, arrayChunk.Length) > 0)
        {
        }

        var viaSpan = spanStream.TryExtractMidStreamException();
        var viaArray = arrayStream.TryExtractMidStreamException();

        Assert.That(viaSpan, Is.Not.Null);
        Assert.That(viaArray, Is.Not.Null);
        Assert.That(viaSpan.Message, Is.EqualTo(viaArray.Message));
        Assert.That(viaSpan.Message, Is.EqualTo("Interleaved error"));
    }

    [Test]
    public void StreamProperties_DelegateToInnerStream()
    {
        using var ms = new MemoryStream(new byte[100]);
        using var stream = new ExceptionTagAwareStream(ms, TestToken);

        Assert.That(stream.CanRead, Is.EqualTo(ms.CanRead));
        Assert.That(stream.CanSeek, Is.EqualTo(ms.CanSeek));
        Assert.That(stream.CanWrite, Is.EqualTo(ms.CanWrite));
        Assert.That(stream.Length, Is.EqualTo(ms.Length));
    }

    [Test]
    public void Dispose_DisposesInnerStream()
    {
        var ms = new MemoryStream(new byte[10]);
        var stream = new ExceptionTagAwareStream(ms, TestToken);

        stream.Dispose();

        Assert.Throws<System.ObjectDisposedException>(() => ms.ReadByte());
    }

    [Test]
    public void TryExtractMidStreamException_IgnoresWrongToken()
    {
        // Use a different token in the data than what the stream is configured with
        var wrongToken = "WRONGTOKEN";
        var message = "Wrong token error";
        var exceptionData = $"__exception__{wrongToken}\n{message}\n{message.Length} {wrongToken}__exception__";
        var data = Encoding.UTF8.GetBytes(exceptionData);

        using var ms = new MemoryStream(data);
        using var stream = new ExceptionTagAwareStream(ms, TestToken); // Looking for TestToken

        var buffer = new byte[data.Length];
        _ = stream.Read(buffer, 0, buffer.Length);

        var result = stream.TryExtractMidStreamException();

        Assert.That(result, Is.Null); // Should not match wrong token
    }

    [Test]
    public void TryExtractMidStreamException_IgnoresWrongToken_WithServerCrlfFraming()
    {
        // The CRLF-tolerant matcher must not loosen tag matching: a real-framed block whose tag
        // differs from the configured one must still be ignored.
        var wrongToken = "WRONGTOKEN";
        var message = "Wrong token error";
        var exceptionData =
            $"\r\n__exception__\r\n{wrongToken}\r\n{message}\n{message.Length} {wrongToken}\r\n__exception__\r\n";
        var data = Encoding.UTF8.GetBytes(exceptionData);

        using var ms = new MemoryStream(data);
        using var stream = new ExceptionTagAwareStream(ms, TestToken); // Looking for TestToken

        var buffer = new byte[data.Length];
        _ = stream.Read(buffer, 0, buffer.Length);

        var result = stream.TryExtractMidStreamException();

        Assert.That(result, Is.Null); // Should not match wrong token
    }

    private const string ServerMessage = "Code: 395. DB::Exception: boom";

    // The block exactly as the server writes it (WriteBufferFromHTTPServerResponse::cancelWithException).
    private static byte[] ServerBlock(string message, string tag = TestToken) =>
        Encoding.UTF8.GetBytes(
            $"\r\n__exception__\r\n{tag}\r\n{message}\n{Encoding.UTF8.GetByteCount(message) + 1} {tag}\r\n__exception__\r\n");

    private static byte[] Concat(byte[] first, byte[] second)
    {
        var result = new byte[first.Length + second.Length];
        first.CopyTo(result, 0);
        second.CopyTo(result, first.Length);
        return result;
    }

    /// <summary>
    /// Returns at most <c>chunkSize</c> bytes per read, as a chunked HTTP body does at a chunk boundary. When
    /// <c>endError</c> is given, a read at the end throws it, as a read of a broken body, a disposed stream or a canceled
    /// read does; ReadAsync gives it later, as a network stream does. When <c>asyncOnly</c> is set, a sync read fails the
    /// test (see FailOnSyncRead).
    /// </summary>
    private sealed class ChunkedStream : MemoryStream
    {
        private readonly int chunkSize;
        private readonly Exception endError;
        private readonly bool asyncOnly;

        public ChunkedStream(byte[] data, int chunkSize, Exception endError = null, bool asyncOnly = false)
            : base(data, writable: false)
        {
            this.chunkSize = chunkSize;
            this.endError = endError;
            this.asyncOnly = asyncOnly;
        }

        // MemoryStream.Read(Span) of a derived class calls Read(byte[], int, int), so only that overload limits the size.
        public override int Read(byte[] buffer, int offset, int count)
        {
            if (asyncOnly)
                FailOnSyncRead();
            return ReadChunk(buffer, offset, count);
        }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            var chunk = new byte[buffer.Length];
            int read;
            try
            {
                read = ReadChunk(chunk, 0, chunk.Length);
            }
            catch (Exception ex)
            {
                return FailLaterAsync(ex);
            }

            chunk.AsSpan(0, read).CopyTo(buffer.Span);
            return new ValueTask<int>(read);
        }

        private int ReadChunk(byte[] buffer, int offset, int count)
        {
            int read = base.Read(buffer, offset, Math.Min(count, chunkSize));
            if (read == 0 && count > 0 && endError != null)
                throw endError;
            return read;
        }
    }

    // For an inner stream of a ReadAsync test. NUnit records the failure before it throws, so the test fails also when the
    // stream under test catches the exception (as it does for a failed read). Not inside Assert.Throws or Assert.Catch:
    // they run the code in an isolated context, which drops the failure.
    private static void FailOnSyncRead() => Assert.Fail("The stream under test read the inner stream with a sync read.");

    // A read that fails after it has started, as a read of a network stream does: the task completes later, with the error.
    private static async ValueTask<int> FailLaterAsync(Exception error)
    {
        await Task.Yield();
        throw error;
    }

    // Reads the stream to its end in reads of readSize bytes, with Read or ReadAsync. Returns the bytes read and the exception
    // that ended them.
    private static (byte[] Data, Exception Error) ReadToEnd(Stream stream, int readSize, bool async = false)
    {
        using var data = new MemoryStream();
        var buffer = new byte[readSize];
        try
        {
            int read;
            while ((read = async ? stream.ReadAsync(buffer.AsMemory()).AsTask().GetAwaiter().GetResult() : stream.Read(buffer, 0, buffer.Length)) > 0)
                data.Write(buffer, 0, read);
            return (data.ToArray(), null);
        }
        catch (Exception ex)
        {
            return (data.ToArray(), ex);
        }
    }

    // The server's tag has 16 characters. Its opening marker "\r\n__exception__\r\n<tag>" then has 33 bytes, 27 with
    // TestToken.
    private const string ServerLengthTag = "abcdefghijklmnop";

    private static IEnumerable<TestCaseData> ServerBlockAfterDataCases()
    {
        foreach (var tag in new[] { TestToken, ServerLengthTag })
        {
            int marker = 17 + tag.Length;

            // The inner read sizes split the marker at each kind of position. Caller reads of 1 and marker - 1 bytes are
            // not longer than the bytes that the stream can hold back.
            foreach (var chunkSize in new[] { 1, 2, 3, 15, marker - 1, marker, marker + 1, 1024 })
            {
                foreach (var readSize in new[] { 1, marker - 1, marker, 4096 })
                {
                    yield return new TestCaseData(tag, chunkSize, readSize, false);
                    yield return new TestCaseData(tag, chunkSize, readSize, true);
                }
            }
        }
    }

    [TestCaseSource(nameof(ServerBlockAfterDataCases))]
    public void Read_ServerBlockAfterData_ReturnsOnlyTheDataThenThrowsServerException(string tag, int chunkSize, int readSize, bool async)
    {
        var data = Encoding.UTF8.GetBytes("some rows before\r");
        using var stream = new ExceptionTagAwareStream(new ChunkedStream(Concat(data, ServerBlock(ServerMessage, tag)), chunkSize, asyncOnly: async), tag);

        var (read, error) = ReadToEnd(stream, readSize, async);

        Assert.That(read, Is.EqualTo(data));
        Assert.That(error, Is.TypeOf<ClickHouseServerException>());
        Assert.That(((ClickHouseServerException)error).ErrorCode, Is.EqualTo(395));
        Assert.That(error.Message, Is.EqualTo(ServerMessage));
    }

    [Test]
    public void Read_ZeroBytes_ReturnsZeroAndReadsNothingFromTheInnerStream()
    {
        var data = Encoding.UTF8.GetBytes("rows");
        var inner = new MemoryStream(data);
        using var stream = new ExceptionTagAwareStream(inner, TestToken);

        Assert.That(stream.Read(Array.Empty<byte>(), 0, 0), Is.Zero);
        Assert.That(inner.Position, Is.Zero);

        var (read, error) = ReadToEnd(stream, 4096);

        Assert.That(error, Is.Null);
        Assert.That(read, Is.EqualTo(data));
    }

    [Test]
    public void Read_BodyGoesOnPastTheMaximumBlockSize_StopsReadingAndThrowsServerException()
    {
        // The server writes at most 16 KiB for the block and then breaks the body. When the body goes on after that, the
        // stream must stop reading it, but only after more bytes than the server can write for the block.
        var data = Encoding.UTF8.GetBytes("rows");
        var block = Encoding.UTF8.GetBytes($"\r\n__exception__\r\n{TestToken}\r\n{ServerMessage}{new string('x', 32 * 1024)}");
        var inner = new MemoryStream(Concat(data, block));
        using var stream = new ExceptionTagAwareStream(inner, TestToken);

        var (read, error) = ReadToEnd(stream, 4096);

        Assert.That(read, Is.EqualTo(data));
        Assert.That(error, Is.TypeOf<ClickHouseServerException>());
        Assert.That(((ClickHouseServerException)error).ErrorCode, Is.EqualTo(395));
        Assert.That(error.Message, Does.StartWith(ServerMessage + "x"));
        Assert.That(error.Message.Length, Is.GreaterThanOrEqualTo(16 * 1024));
        Assert.That(inner.Position, Is.LessThan(inner.Length));
    }

    [Test]
    public void Read_SmallReadsAfterTheServerError_ThrowItAgain()
    {
        // Reads shorter than the marker go through the staging buffer. The read that finds the block at its first
        // byte throws, and so must every read after it.
        var data = new byte[10];
        using var stream = new ExceptionTagAwareStream(new ChunkedStream(Concat(data, ServerBlock(ServerMessage)), 10), TestToken);

        var (read, error) = ReadToEnd(stream, 16);

        Assert.That(read, Is.EqualTo(data));
        Assert.That(error, Is.TypeOf<ClickHouseServerException>());
        Assert.Throws<ClickHouseServerException>(() => _ = stream.Read(new byte[16], 0, 16));
        Assert.Throws<ClickHouseServerException>(() => _ = stream.Read(new byte[4096], 0, 4096));
    }

    [TestCase(false)]
    [TestCase(true)]
    public void Read_AfterTheServerError_KeepsTheStackTraceOfTheFirstThrow(bool async)
    {
        using var stream = new ExceptionTagAwareStream(new ChunkedStream(ServerBlock(ServerMessage), 4096, asyncOnly: async), TestToken);
        var (_, first) = ReadToEnd(stream, 4096, async);
        var firstStackTrace = first?.StackTrace;

        var (_, second) = ReadToEnd(stream, 4096, async);

        Assert.That(first, Is.TypeOf<ClickHouseServerException>());
        Assert.That(second, Is.SameAs(first));
        Assert.That(firstStackTrace, Is.Not.Empty);
        Assert.That(second.StackTrace, Does.StartWith(firstStackTrace));
    }

    private static IEnumerable<TestCaseData> BodyBrokenWhileBytesAreHeldBackCases()
    {
        // Each body ends with a start of the opening marker (27 bytes with TestToken): its first byte, all its bytes but
        // the last, and a body of only such bytes.
        foreach (var body in new[] { "rows\r", "rows\r\n__exception__\r\nPU1FNUFH9", "\r\n__exc" })
        {
            foreach (var readSize in new[] { 1, 26, 27, 4096 })
            {
                yield return new TestCaseData(body, readSize, false);
                yield return new TestCaseData(body, readSize, true);
            }
        }
    }

    [TestCaseSource(nameof(BodyBrokenWhileBytesAreHeldBackCases))]
    public void Read_BodyBrokenWhileBytesAreHeldBack_ReturnsThemThenThrowsTheReadError(string body, int readSize, bool async)
    {
        // The held-back bytes were received, and the failed read cannot show that the marker continues: they are data.
        var data = Encoding.UTF8.GetBytes(body);
        var readError = new IOException("The response ended prematurely.");
        using var stream = new ExceptionTagAwareStream(new ChunkedStream(data, 4096, readError, async), TestToken);

        var (read, error) = ReadToEnd(stream, readSize, async);

        Assert.That(read, Is.EqualTo(data));
        Assert.That(error, Is.SameAs(readError));
        Assert.That(ReadToEnd(stream, 4096, async).Error, Is.SameAs(readError));
    }

    [TestCase(1, false)]
    [TestCase(1, true)]
    [TestCase(4096, false)]
    [TestCase(4096, true)]
    public void Read_BodyBrokenWithNothingHeldBack_ThrowsTheReadError(int readSize, bool async)
    {
        // No end of "rows" can start the marker. The failed read must not look like the end of the body.
        var data = Encoding.UTF8.GetBytes("rows");
        var readError = new IOException("The response ended prematurely.");
        using var stream = new ExceptionTagAwareStream(new ChunkedStream(data, 4096, readError, async), TestToken);

        var (read, error) = ReadToEnd(stream, readSize, async);

        Assert.That(read, Is.EqualTo(data));
        Assert.That(error, Is.SameAs(readError));
    }

    /// <summary>
    /// Gives its steps in order: a byte array as the bytes of the next reads, an exception as one read that throws it
    /// (ReadAsync gives it later, as a network stream does). After the last step, the body ends. When <c>asyncOnly</c> is
    /// set, a sync read fails the test (see FailOnSyncRead).
    /// </summary>
    private sealed class ScriptedStream : MemoryStream
    {
        private readonly bool asyncOnly;
        private readonly Queue<object> steps;
        private byte[] current = Array.Empty<byte>();
        private int position;

        public ScriptedStream(bool asyncOnly, params object[] steps)
        {
            this.asyncOnly = asyncOnly;
            this.steps = new Queue<object>(steps);
        }

        public override int Read(byte[] buffer, int offset, int count)
        {
            if (asyncOnly)
                FailOnSyncRead();
            return ReadStep(buffer.AsSpan(offset, count));
        }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            try
            {
                return new ValueTask<int>(ReadStep(buffer.Span));
            }
            catch (Exception ex)
            {
                return FailLaterAsync(ex);
            }
        }

        private int ReadStep(Span<byte> buffer)
        {
            while (position == current.Length)
            {
                if (steps.Count == 0)
                    return 0;

                var step = steps.Dequeue();
                if (step is Exception error)
                    throw error;
                current = (byte[])step;
                position = 0;
            }

            int read = Math.Min(buffer.Length, current.Length - position);
            current.AsSpan(position, read).CopyTo(buffer);
            position += read;
            return read;
        }
    }

    // A disposed stream or a canceled read, for each read size of BodyBrokenWhileBytesAreHeldBackCases.
    private static IEnumerable<TestCaseData> InnerReadStoppedCases()
    {
        foreach (var stopType in new[] { typeof(ObjectDisposedException), typeof(OperationCanceledException) })
        {
            foreach (var readSize in new[] { 1, 26, 27, 4096 })
            {
                yield return new TestCaseData(stopType, readSize, false);
                yield return new TestCaseData(stopType, readSize, true);
            }
        }
    }

    [TestCaseSource(nameof(InnerReadStoppedCases))]
    public void Read_InnerReadStoppedWhileBytesAreHeldBack_ThrowsAtOnceAndKeepsThemForALaterRead(Type stopType, int readSize, bool async)
    {
        var stop = (Exception)Activator.CreateInstance(stopType, "stopped");
        using var stream = new ExceptionTagAwareStream(
            new ScriptedStream(async, Encoding.UTF8.GetBytes("rows\r"), stop, Encoding.UTF8.GetBytes("more")), TestToken);

        var (read, error) = ReadToEnd(stream, readSize, async);
        var (readLater, errorLater) = ReadToEnd(stream, readSize, async);

        Assert.That(read, Is.EqualTo(Encoding.UTF8.GetBytes("rows")));
        Assert.That(error, Is.SameAs(stop));
        Assert.That(readLater, Is.EqualTo(Encoding.UTF8.GetBytes("\rmore")));
        Assert.That(errorLater, Is.Null);
    }

    // The cases of InnerReadStoppedCases, with data before the block that is shorter and longer than the staging buffer.
    private static IEnumerable<TestCaseData> InnerReadStoppedInBlockCases()
    {
        foreach (var data in new[] { "rows", new string('r', 1000) })
        {
            foreach (var stopCase in InnerReadStoppedCases())
                yield return new TestCaseData(stopCase.Arguments[0], stopCase.Arguments[1], stopCase.Arguments[2], data);
        }
    }

    [TestCaseSource(nameof(InnerReadStoppedInBlockCases))]
    public void Read_InnerReadStoppedWhileReadingTheExceptionBlock_ThrowsThatThenTheServerError(Type stopType, int readSize, bool async, string data)
    {
        // The data before the block must be returned, also when the stopped read received it. The rest of the block after
        // the stop must not be returned as data.
        var stop = (Exception)Activator.CreateInstance(stopType, "stopped");
        var blockStart = Encoding.UTF8.GetBytes($"{data}\r\n__exception__\r\n{TestToken}\r\nCode: 395.");
        var blockRest = Encoding.UTF8.GetBytes($" boom\n16 {TestToken}\r\n__exception__\r\n");
        using var stream = new ExceptionTagAwareStream(new ScriptedStream(async, blockStart, stop, blockRest), TestToken);

        var (read, error) = ReadToEnd(stream, readSize, async);
        var (readLater, errorLater) = ReadToEnd(stream, readSize, async);

        Assert.That(error, Is.SameAs(stop));
        Assert.That(Encoding.UTF8.GetString(read) + Encoding.UTF8.GetString(readLater), Is.EqualTo(data));
        Assert.That(errorLater, Is.TypeOf<ClickHouseServerException>());
        Assert.That(((ClickHouseServerException)errorLater).ErrorCode, Is.EqualTo(395));
    }

    private static IEnumerable<TestCaseData> BytesThatAreNotTheServerBlockCases()
    {
        var bodies = new[]
        {
            "rows\r",
            "rows\r\n",
            "rows\r\n__exc",
            "rows\r\n__exception__\r\nPU1FNUFH9",
            "\r\n__exception__\r\nPU1FNUFH9",
            "rows\r\n__exception__\r\nWRONGTOKEN\r\nCode: 395.",
            "rows__exception__\r\nPU1FNUFH98\r\nCode: 395.",
            "rows\r\n__exception__PU1FNUFH98\r\nCode: 395.",
        };
        foreach (var body in bodies)
        {
            foreach (var chunkSize in new[] { 1, 3, 4096 })
                yield return new TestCaseData(body, chunkSize);
        }
    }

    [TestCaseSource(nameof(BytesThatAreNotTheServerBlockCases))]
    public void Read_BytesThatAreNotTheServerBlock_ReturnsAllOfThem(string body, int chunkSize)
    {
        // The start of the opening marker at the end of the body, another tag, and the other forms of the marker
        // that TryExtractMidStreamException accepts are all data for Read.
        var data = Encoding.UTF8.GetBytes(body);
        using var stream = new ExceptionTagAwareStream(new ChunkedStream(data, chunkSize), TestToken);

        var (read, error) = ReadToEnd(stream, 4096);

        Assert.That(error, Is.Null);
        Assert.That(read, Is.EqualTo(data));
    }

    [TestCase("rows\r\n__exception__\r\nPU1FNUFH98\r\nboom\n5 PU1FNUFH98\r\n__exception__\r\n", ExpectedResult = true)]
    [TestCase("5 PU1FNUFH98__exception__", ExpectedResult = true)]
    [TestCase("5 PU1FNUFH98\n__exception__\n", ExpectedResult = true)]
    [TestCase("rows__exception__\r\n", ExpectedResult = false)]
    [TestCase("5 WRONGTOKEN\r\n__exception__\r\n", ExpectedResult = false)]
    [TestCase("5 PU1FNUFH98\r\n__exception__\r\n\0", ExpectedResult = false)]
    [TestCase("5 PU1FNUFH98\r\n\r\n__exception__\r\n", ExpectedResult = false)]
    [TestCase("", ExpectedResult = false)]
    public bool EndsWithClosingMarker_AfterReadingTheBytes_TellsIfTheyEndWithTheClosingMarker(string bytes)
    {
        var data = Encoding.UTF8.GetBytes(bytes);
        using var stream = new ExceptionTagAwareStream(new MemoryStream(data), TestToken);
        _ = stream.Read(new byte[data.Length + 1], 0, data.Length + 1);

        return stream.EndsWithClosingMarker();
    }

    [Test]
    public void EndsWithClosingMarker_MarkerAcrossTheEndOfTheRingBuffer_ReturnsTrue()
    {
        // 4100 bytes in reads of 1025: the last read wraps, so the closing marker is split across the end of the
        // 4096-byte ring buffer.
        var closing = Encoding.UTF8.GetBytes($"{TestToken}\r\n__exception__\r\n");
        var data = new byte[4100];
        closing.CopyTo(data, data.Length - closing.Length);
        using var stream = new ExceptionTagAwareStream(new MemoryStream(data), TestToken);
        var buffer = new byte[1025];
        while (stream.Read(buffer, 0, buffer.Length) > 0)
        {
        }

        Assert.That(stream.EndsWithClosingMarker(), Is.True);
    }
}
