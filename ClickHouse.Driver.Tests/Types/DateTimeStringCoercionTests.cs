using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using ClickHouse.Driver.Copy;
using ClickHouse.Driver.Types;
using ClickHouse.Driver.Utility;

namespace ClickHouse.Driver.Tests.Types;

/// <summary>
/// Coverage for string values written to Date / Date32 / DateTime / DateTime64 on the binary insert path.
/// </summary>
[TestFixture]
public class DateTimeStringCoercionTests : AbstractConnectionTestFixture
{
    public static IEnumerable<TestCaseData> StringValues()
    {
        yield return new TestCaseData("Date", "2020-01-01", "2020-01-01");
        yield return new TestCaseData("Date32", "1950-03-04", "1950-03-04");
        yield return new TestCaseData("DateTime('UTC')", "2020-01-01 12:34:56", "2020-01-01 12:34:56");
        yield return new TestCaseData("DateTime64(3, 'UTC')", "2020-01-01 12:34:56.789", "2020-01-01 12:34:56.789");
        yield return new TestCaseData("DateTime('UTC')", "2020-01-01T12:34:56Z", "2020-01-01 12:34:56");
        yield return new TestCaseData("Nullable(DateTime('UTC'))", "2020-01-01 12:34:56", "2020-01-01 12:34:56");
        yield return new TestCaseData("Array(Date)", new[] { "2020-01-01", "2020-01-02" }, "['2020-01-01','2020-01-02']");
        yield return new TestCaseData("DateTime('UTC')", "2020-01-01T12:34:56", "2020-01-01 12:34:56");
        yield return new TestCaseData("DateTime('UTC')", "2020-01-01", "2020-01-01 00:00:00");
        // Digits beyond 100 ns are cut, not rounded: rounding would move these values into the next day.
        yield return new TestCaseData("DateTime64(9, 'UTC')", "2024-02-29 23:59:59.999999999", "2024-02-29 23:59:59.999999900");
        yield return new TestCaseData("Date", "2024-02-29T23:59:59.99999999+02:00", "2024-02-29");
        // A Date column takes the date of the string's own offset (2024-01-16 in UTC), as for a DateTimeOffset.
        yield return new TestCaseData("Date", "2024-01-15T23:00:00-05:00", "2024-01-15");
    }

    [Test]
    [TestCaseSource(nameof(StringValues))]
    public async Task InsertBinaryAsync_StringValue_RoundTripsAsColumnType(string clickHouseType, object value, string expected)
    {
        var table = CreateTableName($"str_{clickHouseType}");
        await client.ExecuteNonQueryAsync($"CREATE TABLE {table} (t {clickHouseType}) ENGINE = Memory");

        await client.InsertBinaryAsync(table, new[] { "t" }, new[] { new object[] { value } });

        var actual = (string)await client.ExecuteScalarAsync($"SELECT toString(t) FROM {table}");
        Assert.That(actual, Is.EqualTo(expected));
    }

    [Test]
    public async Task InsertBinaryAsync_StringWithoutOffset_IsWallClockTimeInColumnTimezone()
    {
        var table = CreateTableName();
        await client.ExecuteNonQueryAsync($"CREATE TABLE {table} (t DateTime('Europe/Berlin')) ENGINE = Memory");

        await client.InsertBinaryAsync(table, new[] { "t" }, new[] { new object[] { "2020-01-01 12:34:56" } });

        // Europe/Berlin is UTC+1 on that date, so the wall-clock time denotes 11:34:56 UTC.
        var actual = (string)await client.ExecuteScalarAsync($"SELECT toString(t, 'UTC') FROM {table}");
        Assert.That(actual, Is.EqualTo("2020-01-01 11:34:56"));
    }

    [Test]
    public async Task InsertBinaryAsync_StringWithOffset_PreservesInstant()
    {
        var table = CreateTableName();
        await client.ExecuteNonQueryAsync($"CREATE TABLE {table} (t DateTime('UTC')) ENGINE = Memory");

        await client.InsertBinaryAsync(table, new[] { "t" }, new[] { new object[] { "2020-01-01T12:34:56+03:00" } });

        var actual = (string)await client.ExecuteScalarAsync($"SELECT toString(t) FROM {table}");
        Assert.That(actual, Is.EqualTo("2020-01-01 09:34:56"));
    }

    [Test]
    public async Task InsertBinaryAsync_StringMapKey_RoundTripsAsDate()
    {
        var table = CreateTableName();
        await client.ExecuteNonQueryAsync($"CREATE TABLE {table} (m Map(Date, String)) ENGINE = Memory");

        var value = new Dictionary<string, string> { ["2020-01-01"] = "x" };
        await client.InsertBinaryAsync(table, new[] { "m" }, new[] { new object[] { value } });

        var actual = (string)await client.ExecuteScalarAsync($"SELECT toString(mapKeys(m)[1]) FROM {table}");
        Assert.That(actual, Is.EqualTo("2020-01-01"));
    }

    [Test]
    [TestCase("not a timestamp")]
    // No calendar date, or no year: a free-form parse would take the missing part from the machine clock.
    [TestCase("12:34:56")]
    [TestCase("January 15")]
    // Culture-shaped: the order of day and month is not defined.
    [TestCase("01/02/2020 12:34:56")]
    // Before year 1 in UTC.
    [TestCase("0001-01-01T00:30:00+01:00")]
    public void InsertBinaryAsync_UnparseableString_ThrowsWithValueAndColumnType(string value)
    {
        var table = CreateTableName();
        client.ExecuteNonQueryAsync($"CREATE TABLE {table} (t DateTime('UTC')) ENGINE = Memory").GetAwaiter().GetResult();

        var ex = Assert.ThrowsAsync<ClickHouseBulkCopySerializationException>(async () =>
            await client.InsertBinaryAsync(table, new[] { "t" }, new[] { new object[] { value } }));

        Assert.That(ex.InnerException, Is.TypeOf<System.FormatException>());
        Assert.That(ex.InnerException.Message, Does.Contain(value).And.Contain("DateTime('UTC')"));
    }

    public static IEnumerable<TestCaseData> OffsetStringsAtDateTimeLimits()
    {
        yield return new TestCaseData("9999-12-31T23:59:59.9999999+00:00", DateTimeOffset.MaxValue);
        yield return new TestCaseData("0001-01-02T00:00:00+14:00", new DateTimeOffset(1, 1, 2, 0, 0, 0, TimeSpan.FromHours(14)));
    }

    // The instant must not depend on the machine timezone: in machine-local time, these values are outside
    // the DateTime range east of UTC (the first) or far west of UTC (the second). On a UTC machine, a parse
    // through machine-local time also passes; run with TZ=Asia/Tokyo and TZ=Pacific/Honolulu to check it.
    [Test]
    [TestCaseSource(nameof(OffsetStringsAtDateTimeLimits))]
    public void CoerceToDateTimeOffset_OffsetStringAtDateTimeLimit_KeepsInstant(string value, DateTimeOffset expected)
    {
        var type = (AbstractDateTimeType)TypeConverter.ParseClickHouseType("DateTime64(7, 'UTC')", TypeSettings.Default);

        Assert.That(type.CoerceToDateTimeOffset(value), Is.EqualTo(expected));
    }

    [Test]
    public async Task InsertBinaryAsync_UnsupportedValueType_ThrowsWithValueTypeAndColumnType()
    {
        var table = CreateTableName();
        await client.ExecuteNonQueryAsync($"CREATE TABLE {table} (t DateTime('UTC')) ENGINE = Memory");

        var ex = Assert.ThrowsAsync<ClickHouseBulkCopySerializationException>(async () =>
            await client.InsertBinaryAsync(table, new[] { "t" }, new[] { new object[] { 42 } }));

        Assert.That(ex.InnerException, Is.TypeOf<System.NotSupportedException>());
        Assert.That(ex.InnerException.Message, Does.Contain("Int32").And.Contain("DateTime('UTC')"));
    }
}
