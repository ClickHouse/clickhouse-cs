using System;
using System.IO;
using System.Linq;
using System.Net.Http;
using System.Runtime.ExceptionServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace ClickHouse.Driver.Formats;

/// <summary>
/// Stream wrapper for a response that the server tagged with X-ClickHouse-Exception-Tag. It looks for the opening
/// marker of the server's in-band exception block in the bytes it receives: it returns only the bytes before the
/// marker, and then throws the server's error. It also records the last bytes received in a ring buffer, so that a
/// block written in another way can be found in them when the body ends.
/// </summary>
internal sealed class ExceptionTagAwareStream : Stream
{
    internal const string HeaderName = "X-ClickHouse-Exception-Tag";

    private const string ExceptionPrefix = "__exception__";
    private const int BufferCapacity = 4096; // 4KB ring buffer
    private const int MaxSeparatorLength = 2; // "\r\n"

    // The server writes at most MAX_EXCEPTION_SIZE (16 KiB) bytes for the block, plus a '\n' after a message that it cut
    // (WriteBufferFromHTTPServerResponse::cancelWithException), then breaks the body. The rest is a margin.
    private const int MaxExceptionBlockSize = (16 * 1024) + 1024;

    // For reads into a buffer too small for ReadData: bytes are read into a buffer of this size first.
    private const int StagingBufferSize = 256;

    // Results of Scan that are not a number of data bytes.
    private const int ReadMore = -1;
    private const int BlockFound = -2;

    private readonly Stream innerStream;
    private readonly bool leaveOpen;
    private readonly byte[] exceptionPrefixBytes; // "__exception__"
    private readonly byte[] tagBytes;             // exception tag/token
    private readonly byte[] openingMarkerBytes;   // "\r\n__exception__\r\n<tag>", as the server writes it

    // The last bytes received when they are the start of the opening marker. They are returned only when the next
    // bytes show that the marker does not continue, or when the body ends.
    private readonly byte[] heldBack;

    // Ring buffer for recent bytes
    private readonly byte[] recentBytes = new byte[BufferCapacity];
    private int writePosition;
    private int bytesRecorded;

    // How many bytes of heldBack are held back now.
    private int heldBackLength;

    // Data bytes that a read into a small buffer, or a read stopped in the exception block, has not returned yet.
    private byte[] staged;
    private int stagedStart;
    private int stagedEnd;

    // The error of an inner read that failed while bytes were held back. The held-back bytes are returned first, and
    // every read after them throws it.
    private ExceptionDispatchInfo pendingReadError;

    // The server's error, after the opening marker was found. Every read after the data before the block throws it.
    private ClickHouseServerException blockException;

    // After the first throw of blockException: its stack trace, which every later throw keeps.
    private bool blockExceptionThrown;
    private ExceptionDispatchInfo blockExceptionInfo;

    // Where the opening marker starts in the bytes of the last read, when Scan returns BlockFound.
    private int blockStart;

    /// <param name="innerStream">The stream reads are pulled from and recorded off.</param>
    /// <param name="exceptionTag">The per-query token the server brackets a mid-stream exception with.</param>
    /// <param name="leaveOpen">When <c>true</c> the inner stream is not disposed with this wrapper.</param>
    public ExceptionTagAwareStream(Stream innerStream, string exceptionTag, bool leaveOpen = false)
    {
        this.innerStream = innerStream ?? throw new ArgumentNullException(nameof(innerStream));
        this.leaveOpen = leaveOpen;

        if (string.IsNullOrEmpty(exceptionTag))
            throw new ArgumentException("Exception tag cannot be null or empty", nameof(exceptionTag));

        exceptionPrefixBytes = Encoding.UTF8.GetBytes(ExceptionPrefix);
        tagBytes = Encoding.UTF8.GetBytes(exceptionTag);
        openingMarkerBytes = Encoding.UTF8.GetBytes("\r\n" + ExceptionPrefix + "\r\n" + exceptionTag);
        heldBack = new byte[openingMarkerBytes.Length - 1];
    }

    public override bool CanRead => innerStream.CanRead;

    public override bool CanSeek => innerStream.CanSeek;

    public override bool CanWrite => innerStream.CanWrite;

    public override long Length => innerStream.Length;

    public override long Position
    {
        get => innerStream.Position;
        set => innerStream.Position = value;
    }

    /// <summary>
    /// Returns the value of the X-ClickHouse-Exception-Tag header, or <see langword="null"/> when the response has none.
    /// </summary>
    internal static string GetExceptionTag(HttpResponseMessage response)
        => response.Headers.TryGetValues(HeaderName, out var values) ? values.FirstOrDefault() : null;

    public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));

    /// <summary>
    /// Reads the data bytes of the body: the bytes before the opening marker of the exception block. When the block
    /// starts at the first byte that this read would return, throws the server's error instead.
    /// </summary>
    /// <remarks>
    /// A read can return fewer bytes than the inner stream gave: the last bytes received are held back while they are
    /// the start of the opening marker, until the next bytes or the end of the body show what they are. When a read of
    /// the inner stream fails while bytes are held back (not by disposal or cancellation), this read returns them, and
    /// every later read throws the error. When a disposal or cancellation stops a read of the exception block, the stop
    /// passes through: later reads return the data bytes that this read received before the block, then throw the
    /// server's error.
    /// </remarks>
    /// <exception cref="ClickHouseServerException">The block starts here, or a read before found it.</exception>
    public override int Read(Span<byte> buffer)
    {
        if (TryReadWithoutInnerStream(buffer, out int count))
            return count;

        if (buffer.Length > heldBack.Length)
            return ReadData(buffer);

        stagedEnd = ReadData(StartStaging());
        return CopyStaged(buffer);
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
        => ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    /// <inheritdoc cref="Read(Span{byte})"/>
    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        if (TryReadWithoutInnerStream(buffer.Span, out int count))
            return count;

        if (buffer.Length > heldBack.Length)
            return await ReadDataAsync(buffer, cancellationToken).ConfigureAwait(false);

        stagedEnd = await ReadDataAsync(StartStaging(), cancellationToken).ConfigureAwait(false);
        return CopyStaged(buffer.Span);
    }

    public override int ReadByte()
    {
        Span<byte> one = stackalloc byte[1];
        return Read(one) == 1 ? one[0] : -1;
    }

    // A read that needs no bytes from the inner stream: an empty buffer, data bytes that are staged, the error of a
    // failed inner read after the held-back bytes, or the server's error after the data before the block.
    private bool TryReadWithoutInnerStream(Span<byte> buffer, out int count)
    {
        count = CopyStaged(buffer);
        if (count > 0 || buffer.IsEmpty)
            return true;

        pendingReadError?.Throw();

        if (blockException != null)
            ThrowBlockException();

        return false;
    }

    // For a read into a buffer that has no room for the held-back bytes and at least one more. Reset first: when
    // ReadData throws, staged can hold bytes of the block, not data (StopInBlock stages the data bytes itself).
    private byte[] StartStaging()
    {
        staged ??= new byte[Math.Max(StagingBufferSize, heldBack.Length + 1)];
        stagedStart = stagedEnd = 0;
        return staged;
    }

    private int CopyStaged(Span<byte> buffer)
    {
        int count = Math.Min(buffer.Length, stagedEnd - stagedStart);
        staged.AsSpan(stagedStart, count).CopyTo(buffer);
        stagedStart += count;
        return count;
    }

    // A plain throw of the same object again would replace the stack trace of the first throw. A later throw restores
    // that trace first, so the object then has the trace of the first throw, followed by the frames of the later one.
    private void ThrowBlockException()
    {
        if (blockExceptionThrown)
            (blockExceptionInfo ??= ExceptionDispatchInfo.Capture(blockException)).Throw();

        blockExceptionThrown = true;
        throw blockException;
    }

    // Disposal and cancellation stop the reads. They are not a failure of the body, so they pass through at once.
    private static bool IsDisposalOrCancellation(Exception ex) => ex is ObjectDisposedException or OperationCanceledException;

    // Fills buffer, which is longer than heldBack, with the held-back bytes and the bytes that the inner stream gives,
    // and returns how many of them are data. Returns 0 only at the end of the body.
    private int ReadData(Span<byte> buffer)
    {
        while (true)
        {
            int held = CopyHeldBack(buffer);
            int read;
            try
            {
                read = innerStream.Read(buffer.Slice(held));
            }
            catch (Exception ex) when (held > 0 && !IsDisposalOrCancellation(ex))
            {
                return ReturnHeldBackBeforeError(ex, held);
            }

            var received = buffer.Slice(0, held + read);
            int dataLength = Scan(received, read);
            if (dataLength == BlockFound)
                return EndData(ReadExceptionBlock(received));
            if (dataLength != ReadMore)
                return dataLength;
        }
    }

    private async ValueTask<int> ReadDataAsync(Memory<byte> buffer, CancellationToken cancellationToken)
    {
        while (true)
        {
            int held = CopyHeldBack(buffer.Span);
            int read;
            try
            {
                read = await innerStream.ReadAsync(buffer.Slice(held), cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (held > 0 && !IsDisposalOrCancellation(ex))
            {
                return ReturnHeldBackBeforeError(ex, held);
            }

            var received = buffer.Slice(0, held + read);
            int dataLength = Scan(received.Span, read);
            if (dataLength == BlockFound)
                return EndData(await ReadExceptionBlockAsync(received, cancellationToken).ConfigureAwait(false));
            if (dataLength != ReadMore)
                return dataLength;
        }
    }

    private int CopyHeldBack(Span<byte> buffer)
    {
        heldBack.AsSpan(0, heldBackLength).CopyTo(buffer);
        return heldBackLength;
    }

    // The inner read failed while `held` bytes were held back. They were received, and the failed read cannot show that
    // the marker continues: they are data. Returns them, and keeps the error for the next read.
    private int ReturnHeldBackBeforeError(Exception ex, int held)
    {
        pendingReadError = ExceptionDispatchInfo.Capture(ex);
        heldBackLength = 0;
        return held;
    }

    // received is the held-back bytes and the last `read` bytes from the inner stream. Returns how many bytes at its start
    // are data, ReadMore when every byte can be the start of the marker, or BlockFound (then blockStart is set).
    private int Scan(Span<byte> received, int read)
    {
        int held = received.Length - read;
        heldBackLength = 0; // After the read: on disposal or cancellation, the held-back bytes stay for a later read.
        if (read == 0)
            return held; // The body ended: the held-back bytes were data.

        RecordBytes(received.Slice(held));

        // The 16-character random tag makes a match in the data practically impossible.
        blockStart = received.IndexOf(openingMarkerBytes);
        if (blockStart >= 0)
            return BlockFound;

        int partial = PartialMarkerLength(received);
        received.Slice(received.Length - partial).CopyTo(heldBack);
        heldBackLength = partial;
        return partial < received.Length ? received.Length - partial : ReadMore;
    }

    // Returns the data bytes before the block, or throws when there are none.
    private int EndData(ClickHouseServerException exception)
    {
        blockException = exception;
        if (blockStart == 0)
            ThrowBlockException();
        return blockStart;
    }

    // The length of the longest start of the opening marker that the bytes end with (shorter than the marker).
    private int PartialMarkerLength(ReadOnlySpan<byte> received)
    {
        int from = Math.Max(0, received.Length - heldBack.Length);

        // The loop always returns. If the last byte received is the first byte of the marker, the bytes end with a start
        // of the marker.
        while (true)
        {
            int index = received.Slice(from).IndexOf(openingMarkerBytes[0]);
            if (index < 0)
                return 0;

            from += index;
            var end = received.Slice(from);
            if (end.SequenceEqual(openingMarkerBytes.AsSpan(0, end.Length)))
                return end.Length;
            from++;
        }
    }

    // Reads the rest of the body after the bytes of the block received so far, and parses the block. received is the
    // bytes of the last read; the block starts at blockStart.
    private ClickHouseServerException ReadExceptionBlock(ReadOnlySpan<byte> received)
    {
        var block = StartBlock(received.Slice(blockStart), out int length);
        try
        {
            int read;
            while (length < block.Length && (read = innerStream.Read(block, length, block.Length - length)) > 0)
                length += RecordBlockBytes(block, length, read);
        }
        catch (Exception ex) when (IsDisposalOrCancellation(ex))
        {
            StopInBlock(received, block, length);
            throw;
        }
        catch (Exception)
        {
            // The server breaks the body after the block, and a decompressor can report that in its own way (not
            // always as an IOException). The server's error is the one to report: what was read is all there is.
        }

        return ParseBlock(block, length);
    }

    private async ValueTask<ClickHouseServerException> ReadExceptionBlockAsync(ReadOnlyMemory<byte> received, CancellationToken cancellationToken)
    {
        var block = StartBlock(received.Span.Slice(blockStart), out int length);
        try
        {
            int read;
            while (length < block.Length && (read = await innerStream.ReadAsync(block.AsMemory(length), cancellationToken).ConfigureAwait(false)) > 0)
                length += RecordBlockBytes(block, length, read);
        }
        catch (Exception ex) when (IsDisposalOrCancellation(ex))
        {
            StopInBlock(received.Span, block, length);
            throw;
        }
        catch (Exception)
        {
            // See ReadExceptionBlock.
        }

        return ParseBlock(block, length);
    }

    // A disposal or cancellation stopped the read of the block. The stop passes through, and the block has started: later
    // reads must not return its other bytes as data. They return the data bytes before the block, which are in received
    // and which the stopped read cannot return, and then throw the server's error.
    private void StopInBlock(ReadOnlySpan<byte> received, byte[] block, int length)
    {
        blockException = ParseBlock(block, length);

        // In a read into a small buffer, received is in staged, at its start.
        var data = received.Slice(0, blockStart);
        if (staged == null || staged.Length < data.Length)
            staged = new byte[Math.Max(Math.Max(StagingBufferSize, heldBack.Length + 1), data.Length)];
        data.CopyTo(staged);
        stagedStart = 0;
        stagedEnd = data.Length;
    }

    private static byte[] StartBlock(ReadOnlySpan<byte> received, out int length)
    {
        var block = new byte[MaxExceptionBlockSize];
        length = Math.Min(received.Length, block.Length);
        received.Slice(0, length).CopyTo(block);
        return block;
    }

    private int RecordBlockBytes(byte[] block, int offset, int count)
    {
        RecordBytes(block.AsSpan(offset, count));
        return count;
    }

    // The block starts with the opening marker, so the message starts after it.
    private ClickHouseServerException ParseBlock(byte[] block, int length)
        => ParseExceptionFormat(block.AsSpan(0, length).ToArray(), openingMarkerBytes.Length);

    private void RecordBytes(ReadOnlySpan<byte> source)
    {
        // If count >= buffer capacity, only keep last BufferCapacity bytes
        if (source.Length >= BufferCapacity)
        {
            source.Slice(source.Length - BufferCapacity).CopyTo(recentBytes);
            writePosition = 0;
            bytesRecorded = BufferCapacity;
            return;
        }

        // Copy into circular buffer, wrapping as needed
        int firstPart = Math.Min(source.Length, BufferCapacity - writePosition);
        source.Slice(0, firstPart).CopyTo(recentBytes.AsSpan(writePosition));

        if (firstPart < source.Length)
            source.Slice(firstPart).CopyTo(recentBytes);

        writePosition = (writePosition + source.Length) % BufferCapacity;
        bytesRecorded = Math.Min(bytesRecorded + source.Length, BufferCapacity);
    }

    /// <summary>
    /// Scans the ring buffer for a mid-stream exception marker and returns a
    /// ClickHouseServerException if found.
    /// </summary>
    /// <returns>ClickHouseServerException if marker found, null otherwise</returns>
    public ClickHouseServerException TryExtractMidStreamException()
    {
        if (bytesRecorded < exceptionPrefixBytes.Length + tagBytes.Length)
            return null;

        return TryParseMidStreamException(GetLinearBuffer());
    }

    /// <summary>
    /// Parses the first exception block in <paramref name="buffer"/>.
    /// </summary>
    /// <returns>ClickHouseServerException if the buffer has an opening marker, null otherwise</returns>
    internal ClickHouseServerException TryParseMidStreamException(byte[] buffer)
    {
        // Opening marker: "__exception__" <optional CR/LF> "<tag>".
        int markerIndex = FindDelimitedMarker(buffer, exceptionPrefixBytes, tagBytes, 0, out int messageStart);
        if (markerIndex < 0)
            return null;

        return ParseExceptionFormat(buffer, messageStart);
    }

    /// <summary>
    /// Tells if the last bytes read are the closing marker of the exception block: "&lt;tag&gt;\r\n__exception__\r\n",
    /// where the check also accepts each "\r\n" shorter or absent. Unlike <see cref="TryExtractMidStreamException"/>,
    /// this does not need the opening marker, which a long message pushes out of the ring buffer. Does not allocate.
    /// </summary>
    internal bool EndsWithClosingMarker()
    {
        int offset = SkipSeparatorFromEnd(0);
        if (!RecordedBytesEndWith(exceptionPrefixBytes, ref offset))
            return false;

        offset = SkipSeparatorFromEnd(offset);
        return RecordedBytesEndWith(tagBytes, ref offset);
    }

    // offset counts bytes back from the last byte recorded. Skips at most MaxSeparatorLength CR/LF bytes.
    private int SkipSeparatorFromEnd(int offset)
    {
        int end = Math.Min(offset + MaxSeparatorLength, bytesRecorded);
        while (offset < end && RecordedByteFromEnd(offset) is (byte)'\r' or (byte)'\n')
            offset++;
        return offset;
    }

    // Tells if pattern ends offset bytes back from the last byte recorded; if so, moves offset back past it.
    private bool RecordedBytesEndWith(byte[] pattern, ref int offset)
    {
        if (bytesRecorded - offset < pattern.Length)
            return false;

        for (int i = 0; i < pattern.Length; i++)
        {
            if (RecordedByteFromEnd(offset + i) != pattern[pattern.Length - 1 - i])
                return false;
        }

        offset += pattern.Length;
        return true;
    }

    // offset 0 is the last byte recorded; offset must be less than bytesRecorded.
    private byte RecordedByteFromEnd(int offset)
        => recentBytes[(writePosition - 1 - offset + BufferCapacity) % BufferCapacity];

    private byte[] GetLinearBuffer()
    {
        var result = new byte[bytesRecorded];

        if (bytesRecorded < BufferCapacity)
        {
            // Buffer hasn't wrapped - data starts at 0
            Array.Copy(recentBytes, 0, result, 0, bytesRecorded);
        }
        else
        {
            // Buffer has wrapped - writePosition is where oldest data starts
            int firstPart = BufferCapacity - writePosition;
            Array.Copy(recentBytes, writePosition, result, 0, firstPart);
            Array.Copy(recentBytes, 0, result, firstPart, writePosition);
        }

        return result;
    }

    private ClickHouseServerException ParseExceptionFormat(byte[] buffer, int messageStart)
    {
        // Full block: __exception__<sep><tag><sep><message>\n<size> <tag><sep>__exception__
        // where <sep> is the "\r\n" the server always writes. messageStart points just past the
        // opening "<tag>"; skip the separator before the message text. We ignore <size>.
        while (messageStart < buffer.Length && (buffer[messageStart] == '\n' || buffer[messageStart] == '\r'))
            messageStart++;

        // Closing marker: "<tag>" <optional CR/LF> "__exception__".
        int closingIndex = FindDelimitedMarker(buffer, tagBytes, exceptionPrefixBytes, messageStart, out _);

        // Determine where message ends
        int messageEnd = closingIndex >= 0 ? closingIndex : buffer.Length;

        // Trim trailing whitespace/newlines (includes the size number line if present)
        while (messageEnd > messageStart && char.IsWhiteSpace((char)buffer[messageEnd - 1]))
            messageEnd--;

        // The "<size> " token sits between the message and the closing marker, so only strip a
        // trailing number when a closing marker was actually found. Otherwise a message captured
        // without its closing marker that legitimately ends in a digit would be mangled.
        if (closingIndex >= 0)
        {
            while (messageEnd > messageStart && char.IsDigit((char)buffer[messageEnd - 1]))
                messageEnd--;
            while (messageEnd > messageStart && char.IsWhiteSpace((char)buffer[messageEnd - 1]))
                messageEnd--;
        }

        if (messageEnd <= messageStart)
            return ClickHouseServerException.FromMidStreamException("Unknown error (could not parse exception message)");

        var errorMessage = Encoding.UTF8.GetString(buffer, messageStart, messageEnd - messageStart);
        return ClickHouseServerException.FromMidStreamException(errorMessage);
    }

    /// <summary>
    /// Finds <paramref name="first"/> followed by <paramref name="second"/>, tolerating an optional
    /// run of CR/LF bytes between them. On the wire the separator is <b>not</b> optional: the
    /// ClickHouse server always writes a literal "\r\n" here, framing the in-band block as
    /// "__exception__\r\n&lt;tag&gt;" (open) and "&lt;tag&gt;\r\n__exception__" (close) — hardcoded in its
    /// WriteBufferFromHTTPServerResponse. The match is nonetheless lenient about the separator
    /// (mirroring the server's own conformance test, which greps "__exception__\r?\n&lt;tag&gt;\r?\n"):
    /// silently missing the block was the original bug, so degrading toward detection is safer than a
    /// strict match, and the 16-char random tag — not the separator — is what discriminates the marker.
    /// </summary>
    /// <param name="afterSecond">Index immediately past <paramref name="second"/> when found; -1 otherwise.</param>
    /// <returns>Index of <paramref name="first"/> when the delimited pair is found; -1 otherwise.</returns>
    private static int FindDelimitedMarker(byte[] buffer, byte[] first, byte[] second, int startIndex, out int afterSecond)
    {
        afterSecond = -1;
        int searchFrom = startIndex;

        while (true)
        {
            int firstIndex = FindPattern(buffer, first, searchFrom);
            if (firstIndex < 0)
                return -1;

            int pos = firstIndex + first.Length;

            // Skip the "\r\n" separator the server writes between the two parts (tolerating its
            // absence/variation defensively — see the method summary).
            while (pos < buffer.Length && (buffer[pos] == (byte)'\r' || buffer[pos] == (byte)'\n'))
                pos++;

            if (pos + second.Length <= buffer.Length &&
                buffer.AsSpan(pos, second.Length).SequenceEqual(second))
            {
                afterSecond = pos + second.Length;
                return firstIndex;
            }

            // This occurrence of `first` is not followed by `second`; keep searching.
            searchFrom = firstIndex + 1;
        }
    }

    private static int FindPattern(byte[] buffer, byte[] pattern, int startIndex = 0)
    {
        if (pattern.Length == 0 || buffer.Length < pattern.Length + startIndex)
            return -1;

        var span = buffer.AsSpan(startIndex);
        byte firstByte = pattern[0];
        int patternLength = pattern.Length;

        int offset = 0;
        while (offset <= span.Length - patternLength)
        {
            // Use SIMD-optimized IndexOf to find first byte
            int pos = span.Slice(offset).IndexOf(firstByte);
            if (pos < 0)
                return -1;

            offset += pos;

            // Check if we have enough room for full pattern
            if (offset > span.Length - patternLength)
                return -1;

            // Verify the rest of the pattern
            if (span.Slice(offset, patternLength).SequenceEqual(pattern))
                return startIndex + offset;

            offset++;
        }

        return -1;
    }

    public override void Flush() => innerStream.Flush();

    public override long Seek(long offset, SeekOrigin origin) => innerStream.Seek(offset, origin);

    public override void SetLength(long value) => innerStream.SetLength(value);

    public override void Write(byte[] buffer, int offset, int count) => innerStream.Write(buffer, offset, count);

    protected override void Dispose(bool disposing)
    {
        if (disposing && !leaveOpen)
            innerStream.Dispose();

        base.Dispose(disposing);
    }
}
