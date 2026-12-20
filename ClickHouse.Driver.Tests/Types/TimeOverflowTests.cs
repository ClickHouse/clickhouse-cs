using System;
using System.IO;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Types;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Types;

/// <summary>
/// Regression tests for issue #809: TimeSpan values whose TotalSeconds exceed int.MaxValue
/// must not overflow into a negative seconds value on .NET 6/8.
/// </summary>
[TestFixture]
public class TimeOverflowTests
{
    private static int ReadWrittenSeconds(MemoryStream stream)
    {
        stream.Position = 0;
        using var reader = new BinaryReader(stream);
        return reader.ReadInt32();
    }

    [Test]
    public void Write_PositiveOverflow_ClampedToMax_NotNegative()
    {
        var type = new TimeType();
        // TotalSeconds beyond int.MaxValue - overflows to int.MinValue on .NET 6/8 without clamp
        var hugeTimeSpan = TimeSpan.FromSeconds((double)int.MaxValue + 100);

        using var stream = new MemoryStream();
        using var writer = new ExtendedBinaryWriter(stream);

        type.Write(writer, hugeTimeSpan);

        var written = ReadWrittenSeconds(stream);
        Assert.That(written, Is.EqualTo(TimeType.MaxSeconds));
        Assert.That(written, Is.GreaterThanOrEqualTo(0));
    }

    [Test]
    public void Write_NegativeOverflow_ClampedToMin_NotPositive()
    {
        var type = new TimeType();
        var hugeNegativeTimeSpan = TimeSpan.FromSeconds(-(double)int.MaxValue - 100);

        using var stream = new MemoryStream();
        using var writer = new ExtendedBinaryWriter(stream);

        type.Write(writer, hugeNegativeTimeSpan);

        var written = ReadWrittenSeconds(stream);
        Assert.That(written, Is.EqualTo(TimeType.MinSeconds));
        Assert.That(written, Is.LessThanOrEqualTo(0));
    }

    [Test]
    public void WriteValue_PositiveOverflow_ClampedToMax_NotNegative()
    {
        var type = new TimeType();
        var value = TimeSpan.FromSeconds((double)int.MaxValue + 100);

        using var stream = new MemoryStream();
        using var writer = new ExtendedBinaryWriter(stream);

        type.WriteValue(writer, value);

        var written = ReadWrittenSeconds(stream);
        Assert.That(written, Is.EqualTo(TimeType.MaxSeconds));
        Assert.That(written, Is.GreaterThanOrEqualTo(0));
    }

    [Test]
    public void WriteValue_NegativeOverflow_ClampedToMin_NotPositive()
    {
        var type = new TimeType();
        var value = TimeSpan.FromSeconds(-(double)int.MaxValue - 100);

        using var stream = new MemoryStream();
        using var writer = new ExtendedBinaryWriter(stream);

        type.WriteValue(writer, value);

        var written = ReadWrittenSeconds(stream);
        Assert.That(written, Is.EqualTo(TimeType.MinSeconds));
        Assert.That(written, Is.LessThanOrEqualTo(0));
    }

    [Test]
    public void Write_LegalMaxBoundary_NotClamped()
    {
        var type = new TimeType();

        using var stream = new MemoryStream();
        using var writer = new ExtendedBinaryWriter(stream);

        type.Write(writer, TimeSpan.FromSeconds(TimeType.MaxSeconds));

        var written = ReadWrittenSeconds(stream);
        Assert.That(written, Is.EqualTo(TimeType.MaxSeconds));
    }

    [Test]
    public void Write_LegalMinBoundary_NotClamped()
    {
        var type = new TimeType();

        using var stream = new MemoryStream();
        using var writer = new ExtendedBinaryWriter(stream);

        type.Write(writer, TimeSpan.FromSeconds(TimeType.MinSeconds));

        var written = ReadWrittenSeconds(stream);
        Assert.That(written, Is.EqualTo(TimeType.MinSeconds));
    }

    [Test]
    public void WriteValue_WithinRange_NotClamped()
    {
        var type = new TimeType();
        var value = TimeSpan.FromSeconds(3600);

        using var stream = new MemoryStream();
        using var writer = new ExtendedBinaryWriter(stream);

        type.WriteValue(writer, value);

        var written = ReadWrittenSeconds(stream);
        Assert.That(written, Is.EqualTo(3600));
    }

    [Test]
    public void Write_TimeOnly_LegalBoundary()
    {
        var type = new TimeType();
        var to = new TimeOnly(23, 59, 59);

        using var stream = new MemoryStream();
        using var writer = new ExtendedBinaryWriter(stream);

        type.Write(writer, to);

        var written = ReadWrittenSeconds(stream);
        Assert.That(written, Is.EqualTo(86399));
    }
}