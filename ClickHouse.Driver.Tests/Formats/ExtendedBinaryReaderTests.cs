using System;
using System.IO;
using System.Linq;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Types;

namespace ClickHouse.Driver.Tests.Formats;

[TestFixture]
public class ExtendedBinaryReaderTests
{
    // The size ReadBytes allocates up front before it stops trusting the declared count.
    private const int MaxTrustedAllocation = 1 << 20;

    // A declared length far beyond what the stream holds; the old code allocated all of it before reading.
    private const int HugeDeclaredCount = int.MaxValue;

    // Well above one trusted chunk and far below HugeDeclaredCount, so a failing read that allocated the
    // declared size is caught while GC.GetAllocatedBytesForCurrentThread noise is not.
    private const int AllocationBound = 8 * MaxTrustedAllocation;

    [Test]
    [TestCase(0)]
    [TestCase(10)]
    [TestCase(MaxTrustedAllocation)]
    [TestCase(MaxTrustedAllocation + 1)]
    [TestCase(2 * MaxTrustedAllocation)]
    [TestCase(3 * MaxTrustedAllocation)]
    [TestCase((3 * MaxTrustedAllocation) + 17)]
    public void ReadBytes_StreamHasEnoughBytes_ReturnsAllBytes(int count)
    {
        var payload = MakePayload(count);
        using var reader = new ExtendedBinaryReader(new MemoryStream(payload));

        var result = reader.ReadBytes(count);

        Assert.That(result, Is.EqualTo(payload));
    }

    [Test]
    [TestCase(100, 10)]
    [TestCase(HugeDeclaredCount, 17)]
    [TestCase(MaxTrustedAllocation + 5, MaxTrustedAllocation)]
    public void ReadBytes_StreamEndsBeforeDeclaredCount_ThrowsEndOfStreamException(int declared, int available)
    {
        using var reader = new ExtendedBinaryReader(new MemoryStream(new byte[available]));

        Assert.Throws<EndOfStreamException>(() => reader.ReadBytes(declared));
    }

    [Test]
    public void ReadBytes_HugeDeclaredCountAndShortStream_DoesNotAllocateDeclaredSize()
    {
        using var reader = new ExtendedBinaryReader(new MemoryStream(new byte[17]));

        var allocated = MeasureAllocation(() => Assert.Throws<EndOfStreamException>(() => reader.ReadBytes(HugeDeclaredCount)));

        Assert.That(allocated, Is.LessThan(AllocationBound), $"ReadBytes should not trust the declared count; allocated {allocated} bytes");
    }

    [Test]
    public void ReadBytes_CountIsNegative_ThrowsArgumentOutOfRangeException()
    {
        using var reader = new ExtendedBinaryReader(new MemoryStream(new byte[10]));

        Assert.Throws<ArgumentOutOfRangeException>(() => reader.ReadBytes(-1));
    }

    [Test]
    public void ReadBytes_SecondLargeReadAfterFirst_DoesNotReturnStaleBytesFromPool()
    {
        var size = 3 * MaxTrustedAllocation;
        using var first = new ExtendedBinaryReader(new MemoryStream(Enumerable.Repeat((byte)0xFF, size).ToArray()));
        first.ReadBytes(size);
        using var second = new ExtendedBinaryReader(new MemoryStream(new byte[size]));

        var result = second.ReadBytes(size);

        Assert.That(result, Is.All.EqualTo((byte)0));
    }

    [Test]
    public void Read_StringAsBytesWithHugeDeclaredLengthAndShortData_ThrowsWithoutAllocatingDeclaredSize()
    {
        using var stream = new MemoryStream(WriteStringPayload(HugeDeclaredCount, new byte[17]));
        using var reader = new ExtendedBinaryReader(stream);
        var type = new StringType { ReadAsByteArray = true };

        var allocated = MeasureAllocation(() => Assert.Throws<EndOfStreamException>(() => type.Read(reader)));

        Assert.That(allocated, Is.LessThan(AllocationBound), $"String read should not trust the declared length; allocated {allocated} bytes");
    }

    [Test]
    public void Read_StringAsBytesWithLargeValue_ReturnsAllBytes()
    {
        var payload = MakePayload((3 * MaxTrustedAllocation) + 5);
        using var stream = new MemoryStream(WriteStringPayload(payload.Length, payload));
        using var reader = new ExtendedBinaryReader(stream);
        var type = new StringType { ReadAsByteArray = true };

        var result = (byte[])type.Read(reader);

        Assert.That(result, Is.EqualTo(payload));
    }

    // Seeded random payload: reproducible, and every 1 MiB segment differs, so a copy that repeats or
    // reorders segments is detected.
    private static byte[] MakePayload(int length)
    {
        var data = new byte[length];
        new Random(42).NextBytes(data);
        return data;
    }

    // A String column value as the server sends it: a varint length prefix followed by the bytes.
    // The declared length may differ from data.Length to simulate a corrupt or hostile response.
    private static byte[] WriteStringPayload(int declaredLength, byte[] data)
    {
        using var stream = new MemoryStream();
        using var writer = new ExtendedBinaryWriter(stream);
        writer.Write7BitEncodedInt(declaredLength);
        writer.Write(data);
        writer.Flush();
        return stream.ToArray();
    }

    // Runs the action and returns the bytes the current thread allocated while doing so.
    private static long MeasureAllocation(Action action)
    {
        var before = GC.GetAllocatedBytesForCurrentThread();
        action();
        return GC.GetAllocatedBytesForCurrentThread() - before;
    }
}
