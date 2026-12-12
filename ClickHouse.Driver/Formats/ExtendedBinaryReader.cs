using System;
using System.Buffers;
using System.Collections.Generic;
using System.IO;
using System.Text;

namespace ClickHouse.Driver.Formats;

internal class ExtendedBinaryReader : BinaryReader
{
    /// <summary>The largest byte count allocated before the bytes are known to exist (1 MiB).</summary>
    private const int MaxTrustedAllocation = 1 << 20;

    private readonly PeekableStreamWrapper streamWrapper;

    public ExtendedBinaryReader(Stream stream)
        : base(new PeekableStreamWrapper(stream), Encoding.UTF8, false)
    {
        streamWrapper = (PeekableStreamWrapper)BaseStream;
    }

    public new int Read7BitEncodedInt() => base.Read7BitEncodedInt();

    /// <summary>Reads exactly <paramref name="count"/> bytes, allocating beyond 1 MiB only for bytes that arrived.</summary>
    /// <param name="count">The number of bytes to read. It can come from the wire, so it is not trusted above 1 MiB.</param>
    /// <returns>An array of exactly <paramref name="count"/> bytes.</returns>
    /// <exception cref="ArgumentOutOfRangeException">Thrown if <paramref name="count"/> is negative.</exception>
    /// <exception cref="EndOfStreamException">Thrown if the stream ends before <paramref name="count"/> bytes are read.</exception>
    public override byte[] ReadBytes(int count)
    {
        if (count < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(count), "Byte count must not be negative");
        }

        if (count <= MaxTrustedAllocation)
        {
            var buffer = new byte[count];
            Read(buffer, 0, count);
            return buffer;
        }

        return ReadBytesInSegments(count);
    }

    /// <summary>Reads an untrusted large count into pooled segments, then copies them into one array allocated after the bytes arrived.</summary>
    /// <param name="count">The number of bytes to read, above <see cref="MaxTrustedAllocation"/>.</param>
    /// <returns>An array of exactly <paramref name="count"/> bytes.</returns>
    /// <exception cref="EndOfStreamException">Thrown if the stream ends before <paramref name="count"/> bytes are read.</exception>
    private byte[] ReadBytesInSegments(int count)
    {
        var segments = new List<byte[]>();
        try
        {
            for (var remaining = count; remaining > 0;)
            {
                var size = Math.Min(remaining, MaxTrustedAllocation);
                var segment = ArrayPool<byte>.Shared.Rent(size);
                segments.Add(segment);

                ReadBytes(segment.AsSpan(0, size));
                remaining -= size;
            }

            var result = new byte[count];
            var offset = 0;
            foreach (var segment in segments)
            {
                var size = Math.Min(count - offset, MaxTrustedAllocation);
                segment.AsSpan(0, size).CopyTo(result.AsSpan(offset));
                offset += size;
            }

            return result;
        }
        finally
        {
            foreach (var segment in segments)
            {
                ArrayPool<byte>.Shared.Return(segment);
            }
        }
    }

    /// <summary>
    /// Performs guaranteed read of requested number of bytes, or throws an exception
    /// </summary>
    /// <param name="buffer">buffer array</param>
    /// <param name="index">index to write to in the buffer</param>
    /// <param name="count">number of bytes to read</param>
    /// <returns>number of bytes read, always equals to count</returns>
    /// <exception cref="EndOfStreamException">thrown if requested number of bytes is not available</exception>
    public override int Read(byte[] buffer, int index, int count)
    {
        int bytesRead = 0;
        do
        {
            int read = base.Read(buffer, index + bytesRead, count - bytesRead);
            bytesRead += read;
            if (read == 0 && bytesRead < count)
            {
                throw new EndOfStreamException($"Expected to read {count} bytes, got {bytesRead}");
            }
        }
        while (bytesRead < count);

        return bytesRead;
    }

    /// <summary>
    /// Performs guaranteed read of enough bytes to fill <paramref name="buffer"/>, or throws.
    /// Lets callers read fixed-size values into a stack-allocated span without heap allocation.
    /// </summary>
    /// <param name="buffer">destination span to fill completely</param>
    /// <exception cref="EndOfStreamException">thrown if the stream ends before the span is filled</exception>
    public void ReadBytes(Span<byte> buffer)
    {
        int bytesRead = 0;
        while (bytesRead < buffer.Length)
        {
            int read = base.Read(buffer.Slice(bytesRead));
            if (read == 0)
            {
                throw new EndOfStreamException($"Expected to read {buffer.Length} bytes, got {bytesRead}");
            }

            bytesRead += read;
        }
    }

    public override int PeekChar() => streamWrapper.Peek();
}
