using System;
using System.IO;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Types;
using NodaTime;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Types;

/// <summary>
/// Regression tests for GitHub issue #836: a UTC offset with a seconds part (local mean time, e.g.
/// Africa/Monrovia -00:44:30 until 1972) used to move the instant by those seconds, because
/// <see cref="ZonedDateTime.ToDateTimeOffset()"/> keeps the local time and truncates the offset to
/// whole minutes. The conversions now keep the exact instant; only the displayed offset is truncated.
/// </summary>
/// <remarks>
/// The zones are built from construction with <see cref="DateTimeZone.ForOffset"/>, so the tests do
/// not depend on the tz database or a ClickHouse server.
/// </remarks>
[TestFixture]
public class DateTimeSubMinuteOffsetTests
{
    // Africa/Monrovia had a UTC offset of -00:44:30 until 1972.
    private static readonly DateTimeZone Monrovia = DateTimeZone.ForOffset(Offset.FromSeconds(-2670));

    // America/St_Johns used -03:30:52 until 1935.
    private static readonly DateTimeZone StJohns = DateTimeZone.ForOffset(Offset.FromSeconds(-12652));

    // 1971-01-01 12:00:00 in Monrovia is 1971-01-01 12:44:30Z.
    private const long MonroviaNoonUnixTime = 31581870L;

    [Test]
    public void Write_UnspecifiedDateTime_KeepsTheInstant()
    {
        var type = new DateTimeType { TimeZone = Monrovia };

        var result = type.CoerceToDateTimeOffset(new DateTime(1971, 1, 1, 12, 0, 0));

        Assert.Multiple(() =>
        {
            Assert.That(result.ToUnixTimeSeconds(), Is.EqualTo(MonroviaNoonUnixTime), "instant");
            Assert.That(result.Offset, Is.EqualTo(new TimeSpan(0, -44, 0)), "offset is truncated to whole minutes");
        });
    }

    [Test]
    public void Write_DateTime64UnspecifiedDateTime_KeepsTheInstant()
    {
        var type = new DateTime64Type { Scale = 3, TimeZone = StJohns };
        var wallClock = new DateTime(1920, 1, 15, 12, 0, 0);

        var result = type.CoerceToDateTimeOffset(wallClock);
        var expected = StJohns.AtLeniently(LocalDateTime.FromDateTime(wallClock)).ToInstant();

        Assert.Multiple(() =>
        {
            Assert.That(result.ToUnixTimeMilliseconds(), Is.EqualTo(expected.ToUnixTimeMilliseconds()), "instant");
            Assert.That(result.Offset, Is.EqualTo(new TimeSpan(0, -3, -30, 0)), "offset is truncated to whole minutes");
        });
    }

    [Test]
    public void Write_ZonedDateTime_KeepsTheInstant()
    {
        var type = new DateTimeType { TimeZone = Monrovia };
        var zoned = Monrovia.AtLeniently(new LocalDateTime(1971, 1, 1, 12, 0, 0));

        var result = type.CoerceToDateTimeOffset(zoned);

        Assert.That(result.ToUnixTimeSeconds(), Is.EqualTo(MonroviaNoonUnixTime));
    }

    [Test]
    public void Write_OffsetDateTimeWithSubMinuteOffset_KeepsTheInstant()
    {
        var type = new DateTimeType { TimeZone = Monrovia };
        var offsetDateTime = new OffsetDateTime(new LocalDateTime(1971, 1, 1, 12, 0, 0), Offset.FromSeconds(-2670));

        var result = type.CoerceToDateTimeOffset(offsetDateTime);

        Assert.That(result.ToUnixTimeSeconds(), Is.EqualTo(MonroviaNoonUnixTime));
    }

    [Test]
    public void Read_DateTimeWithSubMinuteOffset_KeepsTheInstant()
    {
        var type = new DateTimeType { TimeZone = Monrovia };

        var result = ReadDateTimeOffset(type, BitConverter.GetBytes((uint)MonroviaNoonUnixTime));

        Assert.Multiple(() =>
        {
            Assert.That(result.ToUnixTimeSeconds(), Is.EqualTo(MonroviaNoonUnixTime), "instant");
            Assert.That(result.Offset, Is.EqualTo(new TimeSpan(0, -44, 0)), "offset is truncated to whole minutes");
        });
    }

    [Test]
    public void Read_DateTime64WithSubMinuteOffset_KeepsTheInstant()
    {
        var type = new DateTime64Type { Scale = 3, TimeZone = StJohns };
        var instant = StJohns.AtLeniently(new LocalDateTime(1920, 1, 15, 12, 0, 0)).ToInstant();

        var result = ReadDateTimeOffset(type, BitConverter.GetBytes(type.ToClickHouseTicks(instant)));

        Assert.Multiple(() =>
        {
            Assert.That(result.ToUnixTimeMilliseconds(), Is.EqualTo(instant.ToUnixTimeMilliseconds()), "instant");
            Assert.That(result.Offset, Is.EqualTo(new TimeSpan(0, -3, -30, 0)), "offset is truncated to whole minutes");
        });
    }

    [Test]
    public void WholeMinuteOffset_IsUnaffected()
    {
        var type = new DateTimeType { TimeZone = DateTimeZone.ForOffset(Offset.FromHoursAndMinutes(5, 30)) };
        var wallClock = new DateTime(2024, 1, 15, 10, 30, 0);

        var result = type.CoerceToDateTimeOffset(wallClock);

        Assert.Multiple(() =>
        {
            Assert.That(result.DateTime, Is.EqualTo(wallClock), "wall-clock is preserved");
            Assert.That(result.Offset, Is.EqualTo(new TimeSpan(5, 30, 0)));
        });
    }

    [Test]
    public void UtcColumn_IsUnaffected()
    {
        var type = new DateTimeType();
        var wallClock = new DateTime(2024, 1, 15, 10, 30, 0);

        var result = type.CoerceToDateTimeOffset(wallClock);

        Assert.Multiple(() =>
        {
            Assert.That(result, Is.EqualTo(new DateTimeOffset(wallClock, TimeSpan.Zero)));
            Assert.That(result.Offset, Is.EqualTo(TimeSpan.Zero));
        });
    }

    [TestCase("Date", 1971, 1, 1)]
    [TestCase("Date32", 1971, 1, 1)]
    public void DateColumn_PreservesLocalDate_WhenOffsetHasSeconds(string typeName, int year, int month, int day)
    {
        var type = typeName == "Date" ? (AbstractDateTimeType)new DateType() : new Date32Type();
        var zoned = Monrovia.AtLeniently(new LocalDateTime(year, month, day, 0, 0, 0));

        var result = type.CoerceToDateTimeOffset(zoned);

        Assert.Multiple(() =>
        {
            Assert.That(result.Date, Is.EqualTo(new DateTime(year, month, day)));
            Assert.That(result.Offset, Is.EqualTo(new TimeSpan(0, -44, 0)));
        });
    }

    [Test]
    public void DateColumn_PreservesLocalDate_ForOffsetDateTimeWithSubMinuteOffset()
    {
        var type = new DateType();
        var value = new OffsetDateTime(new LocalDateTime(1971, 1, 1, 0, 0, 0), Offset.FromSeconds(-2670));

        var result = type.CoerceToDateTimeOffset(value);

        Assert.That(result.Date, Is.EqualTo(new DateTime(1971, 1, 1)));
    }

    private static DateTimeOffset ReadDateTimeOffset(AbstractDateTimeType type, byte[] wireValue)
    {
        using var stream = new MemoryStream(wireValue);
        using var reader = new ExtendedBinaryReader(stream);
        return ((ITypedReader<DateTimeOffset>)type).ReadValue(reader);
    }
}
