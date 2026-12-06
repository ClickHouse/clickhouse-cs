using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.ADO.Readers;
using ClickHouse.Driver.Copy;
using ClickHouse.Driver.Types;
using ClickHouse.Driver.Utility;
using NodaTime;
using NUnit.Framework;
#pragma warning disable CS0618 // Type or member is obsolete

namespace ClickHouse.Driver.Tests.Types;

[TestFixture]
public class ServerTimezoneDateTimeTests : IDisposable
{
    protected readonly ClickHouseConnection connection;

    public ServerTimezoneDateTimeTests()
    {
        var builder = TestUtilities.GetConnectionStringBuilder();
        connection = new ClickHouseConnection(builder.ToString());
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "CREATE DATABASE IF NOT EXISTS test;";
        command.ExecuteScalar();
    }

    public void Dispose() => connection?.Dispose();

    [Test]
    public async Task ShouldRoundtripUnspecifiedDateTime()
    {
        var dt = new DateTime(2022, 06, 13, 02, 00, 00, DateTimeKind.Unspecified);
        var query = $"SELECT parseDateTimeBestEffort('{dt.ToString("s", CultureInfo.InvariantCulture)}')";
        Assert.That(await connection.ExecuteScalarAsync(query), Is.EqualTo(dt));
    }

    [Test]
    public async Task ShouldReturnUTCDateTime()
    {
        var query = $"select toDateTime('2020/11/10 00:00:00', 'Etc/UTC')";
        Assert.That(await connection.ExecuteScalarAsync(query), Is.EqualTo(new DateTime(2020, 11, 10, 00, 00, 00, DateTimeKind.Utc)));
    }
}

/// <summary>
/// Tests for reading DateTime values from ClickHouse.
/// Verifies that DateTime.Kind is correctly set based on column timezone.
/// </summary>
[TestFixture]
public class ReadDateTimeTests : AbstractConnectionTestFixture
{
    [Test]
    public async Task ReadDateTime_FromUtcColumn_ReturnsDateTimeKindUtc()
    {
        var result = (DateTime)await connection.ExecuteScalarAsync("SELECT toDateTime('2024-01-15 12:30:45', 'UTC')");

        Assert.That(result.Kind, Is.EqualTo(DateTimeKind.Utc), "DateTime from UTC column should have Kind=Utc");
        Assert.That(result, Is.EqualTo(new DateTime(2024, 1, 15, 12, 30, 45, DateTimeKind.Utc)));
    }

    [Test]
    public async Task ReadDateTime_FromEtcUtcColumn_ReturnsDateTimeKindUtc()
    {
        var result = (DateTime)await connection.ExecuteScalarAsync("SELECT toDateTime('2024-01-15 12:30:45', 'Etc/UTC')");

        Assert.That(result.Kind, Is.EqualTo(DateTimeKind.Utc), "DateTime from Etc/UTC column should have Kind=Utc");
        Assert.That(result, Is.EqualTo(new DateTime(2024, 1, 15, 12, 30, 45, DateTimeKind.Utc)));
    }

    [Test]
    public async Task ReadDateTime_FromNonUtcColumn_ReturnsDateTimeKindUnspecified()
    {
        // Europe/Amsterdam is UTC+1 in January (CET)
        var result = (DateTime)await connection.ExecuteScalarAsync("SELECT toDateTime('2024-01-15 12:30:45', 'Europe/Amsterdam')");

        Assert.That(result.Kind, Is.EqualTo(DateTimeKind.Unspecified), "DateTime from non-UTC column should have Kind=Unspecified");
        // The value should be the local time in that timezone (12:30:45 Amsterdam time)
        Assert.That(result, Is.EqualTo(new DateTime(2024, 1, 15, 12, 30, 45, DateTimeKind.Unspecified)));
    }
    
    [Test]
    public async Task ReadDateTimeOffset_FromNonUtcColumn_ReturnsDateTimeWithCorrectOffset()
    {
        // Europe/Amsterdam is UTC+1 in January (CET)
        var reader = (ClickHouseDataReader)await connection.ExecuteReaderAsync("SELECT toDateTime('2024-01-15 12:30:45', 'Europe/Amsterdam')");
        reader.AssertHasFieldCount(1);
        ClassicAssert.IsTrue(reader.Read());
        var dto = reader.GetDateTimeOffset(0);
        Assert.That(dto.Offset.TotalHours, Is.EqualTo(1)); // Expected GMT+1
    }

    [Test]
    public async Task ReadDateTime64_FromUtcColumn_ReturnsDateTimeKindUtc()
    {
        var result = (DateTime)await connection.ExecuteScalarAsync("SELECT toDateTime64('2024-01-15 12:30:45.123456', 6, 'UTC')");

        Assert.That(result.Kind, Is.EqualTo(DateTimeKind.Utc), "DateTime64 from UTC column should have Kind=Utc");
        Assert.That(result.Year, Is.EqualTo(2024));
        Assert.That(result.Month, Is.EqualTo(1));
        Assert.That(result.Day, Is.EqualTo(15));
        Assert.That(result.Hour, Is.EqualTo(12));
        Assert.That(result.Minute, Is.EqualTo(30));
        Assert.That(result.Second, Is.EqualTo(45));
    }

    [Test]
    public async Task ReadDateTime64_FromNonUtcColumn_ReturnsDateTimeKindUnspecified()
    {
        // Use Europe/Amsterdam which has non-zero offset (UTC+1 in January)
        var result = (DateTime)await connection.ExecuteScalarAsync("SELECT toDateTime64('2024-01-15 12:30:45.123456', 6, 'Europe/Amsterdam')");

        Assert.That(result.Kind, Is.EqualTo(DateTimeKind.Unspecified), "DateTime64 from non-UTC column should have Kind=Unspecified");
    }
    
    [Test]
    public async Task ReadDateTimeOffset_FromNonUtcDateTime64Column_ReturnsDateTimeWithCorrectOffset()
    {
        // Europe/Amsterdam is UTC+1 in January (CET)
        var reader = (ClickHouseDataReader)await connection.ExecuteReaderAsync("SELECT toDateTime64('2024-01-15 12:30:45', 3, 'Europe/Amsterdam')");
        reader.AssertHasFieldCount(1);
        ClassicAssert.IsTrue(reader.Read());
        var dto = reader.GetDateTimeOffset(0);
        Assert.That(dto.Offset.TotalHours, Is.EqualTo(1)); // Expected GMT+1
    }

    [Test]
    public async Task ReadDateTime_FromColumnWithoutTimezone_ReturnsUnspecified()
    {
        var reader = (ClickHouseDataReader)await connection.ExecuteReaderAsync("SELECT toDateTime('2024-01-15 12:30:45')");
        reader.AssertHasFieldCount(1);
        Assert.That(reader.Read(), Is.True);
        var dt = reader.GetDateTime(0);

        // When no timezone is specified in the column, the DateTime is returned as Unspecified
        // This preserves the wall-clock time without making assumptions about timezone
        Assert.That(dt.Kind, Is.EqualTo(DateTimeKind.Unspecified));
        Assert.That(dt.Year, Is.EqualTo(2024));
        Assert.That(dt.Month, Is.EqualTo(1));
        Assert.That(dt.Day, Is.EqualTo(15));
        Assert.That(dt.Hour, Is.EqualTo(12));
        Assert.That(dt.Minute, Is.EqualTo(30));
        Assert.That(dt.Second, Is.EqualTo(45));
    }

    [Test]
    public async Task ReadDateTimeOffset_FromColumnWithoutTimezone_HasZeroOffset()
    {
        var reader = (ClickHouseDataReader)await connection.ExecuteReaderAsync("SELECT toDateTime('2024-01-15 12:30:45')");
        reader.AssertHasFieldCount(1);
        Assert.That(reader.Read(), Is.True);
        var dto = reader.GetDateTimeOffset(0);
        
        Assert.That(dto.Offset, Is.EqualTo(TimeSpan.Zero));
        Assert.That(dto.Year, Is.EqualTo(2024));
        Assert.That(dto.Month, Is.EqualTo(1));
        Assert.That(dto.Day, Is.EqualTo(15));
        Assert.That(dto.Hour, Is.EqualTo(12));
        Assert.That(dto.Minute, Is.EqualTo(30));
        Assert.That(dto.Second, Is.EqualTo(45));
    }
}

/// <summary>
/// Tests for writing DateTime values via HTTP parameters (command.AddParameter).
/// This path uses HttpParameterFormatter to format DateTime as strings.
/// Parameterized by the session_timezone setting: running against both UTC and a
/// non-UTC server timezone surfaces the parameter-path behavior reported in #350,
/// where bare {name:DateTime} hints let ClickHouse interpret the wire string in
/// session_timezone rather than UTC.
/// </summary>
[TestFixture("UTC")]
[TestFixture("Europe/Amsterdam")]
public class WriteDateTimeHttpParamTests : IDisposable
{
    protected readonly ClickHouseConnection connection;
    protected readonly ClickHouseClient client;
    private readonly string tableName;
    private readonly string sessionTimezone;
    private bool disposed;

    public WriteDateTimeHttpParamTests(string sessionTimezone)
    {
        this.sessionTimezone = sessionTimezone;
        var settings = TestUtilities.GetTestClickHouseClientSettings();
        settings.CustomSettings["session_timezone"] = sessionTimezone;
        client = new ClickHouseClient(settings);
        connection = client.CreateConnection();
        client.ExecuteNonQueryAsync("CREATE DATABASE IF NOT EXISTS test;").GetAwaiter().GetResult();
        // One table per fixture instance, recreated per test below, so the session_timezone
        // cases stay apart from each other and from the other concurrent test suites.
        tableName = TestUtilities.CreateTableName($"datetime_http_{sessionTimezone}");
    }

    [OneTimeTearDown]
    public void Dispose()
    {
        // NUnit both invokes [OneTimeTearDown] and disposes the fixture instance, so this can run twice.
        if (disposed)
            return;
        disposed = true;

        try
        {
            connection?.ExecuteStatementAsync($"DROP TABLE IF EXISTS {tableName}").GetAwaiter().GetResult();
        }
        catch (Exception e)
        {
            // Best effort: a leftover table must not fail an otherwise passing fixture.
            TestContext.Progress.WriteLine($"Failed to drop test table {tableName}: {e.Message}");
        }

        connection?.Dispose();
        client?.Dispose();
    }

    [SetUp]
    public async Task SetUp()
    {
        // Each test inserts a single row and reads it back, so the shared table is reset here.
        await connection.ExecuteStatementAsync($"DROP TABLE IF EXISTS {tableName}");
        await connection.ExecuteStatementAsync($@"
            CREATE TABLE {tableName} (
                dt_utc DateTime('UTC'),
                dt_amsterdam DateTime('Europe/Amsterdam'),
                dt_no_tz DateTime
            ) ENGINE = Memory");
    }

    [TearDown]
    public async Task TearDown()
    {
        await connection.ExecuteStatementAsync($"DROP TABLE IF EXISTS {tableName}");
    }

    [Test]
    [TestCase("dt_utc", "UTC")]
    [TestCase("dt_amsterdam", "Europe/Amsterdam")]
    public async Task HttpParam_UnspecifiedKind_WithMatchingHint_RoundtripsWallClock(string col, string columnTz)
    {
        // With a hint matching the column tz, the wall-clock roundtrips. The Kind of the
        // returned DateTime depends on the column tz (covered in ReadDateTimeTests).
        var original = new DateTime(2024, 6, 15, 14, 30, 0, DateTimeKind.Unspecified);

        var command = connection.CreateCommand();
        command.AddParameter("dt", original);
        command.CommandText = $"INSERT INTO {tableName} ({col}) VALUES ({{dt:DateTime('{columnTz}')}})";
        await command.ExecuteNonQueryAsync();

        var result = (DateTime)await connection.ExecuteScalarAsync($"SELECT {col} FROM {tableName}");
        Assert.That(result.Ticks, Is.EqualTo(original.Ticks));
    }

    [Test]
    public async Task HttpParam_UnspecifiedKind_ToAmsterdamColumn_ReturnsCorrectOffset()
    {
        // June 15 - Amsterdam is UTC+2 (CEST - summer time)
        var original = new DateTime(2024, 6, 15, 14, 30, 0, DateTimeKind.Unspecified);

        var command = connection.CreateCommand();
        command.AddParameter("dt", original);
        // NB! The timezone must be specified in the parameter type, otherwise it's assumed to be UTC
        command.CommandText = $"INSERT INTO {tableName} (dt_amsterdam) VALUES ({{dt:DateTime('Europe/Amsterdam')}})";
        await command.ExecuteNonQueryAsync();

        var reader = (ClickHouseDataReader)await connection.ExecuteReaderAsync($"SELECT dt_amsterdam FROM {tableName}");
        Assert.That(reader.Read(), Is.True);
        var dto = reader.GetDateTimeOffset(0);

        // Should have Amsterdam's summer offset (UTC+2)
        Assert.That(dto.Offset.TotalHours, Is.EqualTo(2), "Should have Amsterdam summer time offset (CEST)");
        Assert.That(dto.DateTime, Is.EqualTo(original));
    }

    [Test]
    public async Task HttpParam_UnspecifiedKind_WithBareHint_FootGun_InterpretsInSessionTimezone()
    {
        // Foot-gun documentation: when the explicit param hint omits a timezone (bare {dt:DateTime}),
        // ClickHouse parses the wall-clock string in session_timezone, not the column's timezone.
        // The result therefore depends on the session/server timezone the test is running under,
        // making bare-hint Unspecified inserts non-portable across deployments.
        var original = new DateTime(2024, 6, 15, 14, 30, 0, DateTimeKind.Unspecified);

        var command = connection.CreateCommand();
        command.AddParameter("dt", original);
        command.CommandText = $"INSERT INTO {tableName} (dt_amsterdam) VALUES ({{dt:DateTime}})";
        await command.ExecuteNonQueryAsync();

        var reader = (ClickHouseDataReader)await connection.ExecuteReaderAsync($"SELECT dt_amsterdam FROM {tableName}");
        Assert.That(reader.Read(), Is.True);
        var dto = reader.GetDateTimeOffset(0);

        // Compute the expected instant by interpreting the wire wall-clock in the fixture's session_timezone.
        var sessionTz = DateTimeZoneProviders.Tzdb.GetZoneOrNull(sessionTimezone);
        var serverInstant = sessionTz.AtLeniently(LocalDateTime.FromDateTime(original)).ToInstant();
        var amsterdamTz = DateTimeZoneProviders.Tzdb.GetZoneOrNull("Europe/Amsterdam");
        var expectedInAmsterdam = serverInstant.InZone(amsterdamTz).ToDateTimeOffset();

        Assert.That(dto, Is.EqualTo(expectedInAmsterdam),
            "Bare {dt:DateTime} hint causes server to interpret the wall-clock in session_timezone");
    }

    [Test]
    [TestCase("dt_utc", "UTC")]
    [TestCase("dt_amsterdam", "Europe/Amsterdam")]
    public async Task HttpParam_UtcKind_WithMatchingHint_PreservesInstant(string col, string columnTz)
    {
        var utcDt = new DateTime(2024, 1, 15, 12, 0, 0, DateTimeKind.Utc);
        var expected = ((DateTimeOffset)utcDt).ToUnixTimeSeconds();

        var command = connection.CreateCommand();
        command.AddParameter("dt", utcDt);
        command.CommandText = $"INSERT INTO {tableName} ({col}) VALUES ({{dt:DateTime('{columnTz}')}})";
        await command.ExecuteNonQueryAsync();

        var unix = Convert.ToInt64(await connection.ExecuteScalarAsync($"SELECT toUnixTimestamp({col}) FROM {tableName}"));
        Assert.That(unix, Is.EqualTo(expected));
    }

    [Test]
    [TestCase("dt_utc", "UTC")]
    [TestCase("dt_amsterdam", "Europe/Amsterdam")]
    public async Task HttpParam_LocalKind_WithMatchingHint_PreservesInstant(string col, string columnTz)
    {
        var localDt = new DateTime(2024, 1, 15, 12, 0, 0, DateTimeKind.Local);
        var expected = new DateTimeOffset(localDt).ToUnixTimeSeconds();

        var command = connection.CreateCommand();
        command.AddParameter("dt", localDt);
        command.CommandText = $"INSERT INTO {tableName} ({col}) VALUES ({{dt:DateTime('{columnTz}')}})";
        await command.ExecuteNonQueryAsync();

        var unix = Convert.ToInt64(await connection.ExecuteScalarAsync($"SELECT toUnixTimestamp({col}) FROM {tableName}"));
        Assert.That(unix, Is.EqualTo(expected));
    }

    [Test]
    [TestCase(DateTimeKind.Unspecified)]
    [TestCase(DateTimeKind.Utc)]
    [TestCase(DateTimeKind.Local)]
    public async Task HttpParam_AnyKind_ToNoTimezoneColumn_WithUtcHint_PreservesUtcWallClock(DateTimeKind kind)
    {
        // With a UTC hint, the wall-clock the server stores is the UTC projection of the input.
        // For Unspecified/Utc that's the input itself; for Local it's the Local→UTC instant.
        var input = new DateTime(2024, 1, 15, 12, 30, 45, kind);
        var expectedUtcWallClock = kind == DateTimeKind.Local
            ? new DateTimeOffset(input).UtcDateTime
            : input;

        var command = connection.CreateCommand();
        command.AddParameter("dt", input);
        command.CommandText = $"INSERT INTO {tableName} (dt_no_tz) VALUES ({{dt:DateTime('UTC')}})";
        await command.ExecuteNonQueryAsync();

        var result = (DateTime)await connection.ExecuteScalarAsync($"SELECT dt_no_tz FROM {tableName}");
        Assert.That(result.Ticks, Is.EqualTo(expectedUtcWallClock.Ticks));
        Assert.That(result.Kind, Is.EqualTo(DateTimeKind.Unspecified));
    }

    [Test]
    [TestCase("dt_utc", "UTC")]
    [TestCase("dt_amsterdam", "Europe/Amsterdam")]
    public async Task HttpParam_DateTimeOffset_WithMatchingHint_PreservesInstant(string col, string columnTz)
    {
        var dto = new DateTimeOffset(2024, 1, 15, 15, 0, 0, TimeSpan.FromHours(3)); // 12:00 UTC
        var expected = dto.ToUnixTimeSeconds();

        var command = connection.CreateCommand();
        command.AddParameter("dt", dto);
        command.CommandText = $"INSERT INTO {tableName} ({col}) VALUES ({{dt:DateTime('{columnTz}')}})";
        await command.ExecuteNonQueryAsync();

        var unix = Convert.ToInt64(await connection.ExecuteScalarAsync($"SELECT toUnixTimestamp({col}) FROM {tableName}"));
        Assert.That(unix, Is.EqualTo(expected));
    }

    /// <summary>
    /// Regression test: DateTimeConversions.DateTimeEpochStart (1970-01-01 00:00:00 UTC) was
    /// formatted as Unix timestamp "0" which ClickHouse rejected.
    /// </summary>
    [Test]
    public async Task HttpParam_DateTimeUnixEpoch_ShouldWork()
    {
        var dt = DateTimeConversions.DateTimeEpochStart; // 1970-01-01 00:00:00 UTC

        var command = connection.CreateCommand();
        command.AddParameter("dt", dt);
        command.CommandText = $"INSERT INTO {tableName} (dt_utc) VALUES ({{dt:DateTime('UTC')}})";
        await command.ExecuteNonQueryAsync();

        var result = (DateTime)await connection.ExecuteScalarAsync($"SELECT dt_utc FROM {tableName}");
        Assert.That(result, Is.EqualTo(DateTimeConversions.DateTimeEpochStart));
    }

    /// <summary>
    /// Test that DateTimeOffset at Unix epoch also works.
    /// </summary>
    [Test]
    public async Task HttpParam_DateTimeOffsetUnixEpoch_ShouldWork()
    {
        var dto = new DateTimeOffset(DateTimeConversions.DateTimeEpochStart, TimeSpan.Zero); // 1970-01-01 00:00:00 +00:00

        var command = connection.CreateCommand();
        command.AddParameter("dt", dto);
        command.CommandText = $"INSERT INTO {tableName} (dt_utc) VALUES ({{dt:DateTime('UTC')}})";
        await command.ExecuteNonQueryAsync();

        var result = (DateTime)await connection.ExecuteScalarAsync($"SELECT dt_utc FROM {tableName}");
        Assert.That(result, Is.EqualTo(DateTimeConversions.DateTimeEpochStart));
    }
    
    /// <summary>
    /// Test 1 sec after epoch.
    /// </summary>
    [Test]
    public async Task HttpParam_DateTimeMinRange_ShouldWork()
    {
        // DateTime minimum for ClickHouse DateTime type is 1970-01-01 00:00:00
        var dt = new DateTime(1970, 1, 1, 0, 0, 1, DateTimeKind.Utc); // 1 second after epoch

        var command = connection.CreateCommand();
        command.AddParameter("dt", dt);
        command.CommandText = $"INSERT INTO {tableName} (dt_utc) VALUES ({{dt:DateTime('UTC')}})";
        await command.ExecuteNonQueryAsync();

        var result = (DateTime)await connection.ExecuteScalarAsync($"SELECT dt_utc FROM {tableName}");
        Assert.That(result, Is.EqualTo(dt));
    }
}

/// <summary>
/// Tests for writing DateTime values via HTTP parameters using ADO @-style placeholders.
/// This is the path reported in issue #350: when the parameter type is inferred (not
/// explicitly written in SQL), the driver must anchor the inferred type to UTC for
/// instant-bearing values so the server cannot mis-parse the wall-clock string in
/// session_timezone. Parameterized over three session timezones — UTC plus two non-UTC
/// zones spanning positive and negative offsets — to guard the fix across server tz.
/// </summary>
[TestFixture("UTC")]
[TestFixture("Europe/Amsterdam")]
[TestFixture("America/New_York")]
public class InferredDateTimeHttpParamTests : IDisposable
{
    protected readonly ClickHouseConnection connection;
    protected readonly ClickHouseClient client;
    private readonly string tableName;
    private readonly string sessionTimezone;
    private bool disposed;

    public InferredDateTimeHttpParamTests(string sessionTimezone)
    {
        this.sessionTimezone = sessionTimezone;
        var settings = TestUtilities.GetTestClickHouseClientSettings();
        settings.CustomSettings["session_timezone"] = sessionTimezone;
        client = new ClickHouseClient(settings);
        connection = client.CreateConnection();
        client.ExecuteNonQueryAsync("CREATE DATABASE IF NOT EXISTS test;").GetAwaiter().GetResult();
        // One table per fixture instance, recreated per test below, so the session_timezone
        // cases stay apart from each other and from the other concurrent test suites.
        tableName = TestUtilities.CreateTableName($"datetime_inferred_{sessionTimezone}");
    }

    [OneTimeTearDown]
    public void Dispose()
    {
        // NUnit both invokes [OneTimeTearDown] and disposes the fixture instance, so this can run twice.
        if (disposed)
            return;
        disposed = true;

        try
        {
            connection?.ExecuteStatementAsync($"DROP TABLE IF EXISTS {tableName}").GetAwaiter().GetResult();
        }
        catch (Exception e)
        {
            // Best effort: a leftover table must not fail an otherwise passing fixture.
            TestContext.Progress.WriteLine($"Failed to drop test table {tableName}: {e.Message}");
        }

        connection?.Dispose();
        client?.Dispose();
    }

    [SetUp]
    public async Task SetUp()
    {
        // Each test inserts a single row and reads it back, so the shared table is reset here.
        await connection.ExecuteStatementAsync($"DROP TABLE IF EXISTS {tableName}");
        await connection.ExecuteStatementAsync($@"
            CREATE TABLE {tableName} (
                dt_utc DateTime('UTC'),
                dt_amsterdam DateTime('Europe/Amsterdam'),
                dt_ny DateTime('America/New_York'),
                dt_no_tz DateTime,
                arr_utc Array(DateTime('UTC')),
                arr_amsterdam Array(DateTime('Europe/Amsterdam')),
                arr_ny Array(DateTime('America/New_York'))
            ) ENGINE = Memory");
    }

    [TearDown]
    public async Task TearDown()
    {
        await connection.ExecuteStatementAsync($"DROP TABLE IF EXISTS {tableName}");
    }

    private static long ToUnixSeconds(DateTime dt) => new DateTimeOffset(dt.Kind == DateTimeKind.Unspecified
        ? DateTime.SpecifyKind(dt, DateTimeKind.Utc)
        : dt).ToUnixTimeSeconds();

    private static long ToUnixSeconds(DateTimeOffset dto) => dto.ToUnixTimeSeconds();

    [Test]
    [TestCase("dt_utc")]
    [TestCase("dt_amsterdam")]
    [TestCase("dt_ny")]
    public async Task InferredHttpParam_UtcKind_ToUtcColumn_PreservesInstant(string col)
    {
        var utcDt = new DateTime(2024, 1, 15, 12, 0, 0, DateTimeKind.Utc);
        var expected = ToUnixSeconds(utcDt);

        var command = connection.CreateCommand();
        command.AddParameter("dt", utcDt);
        command.CommandText = $"INSERT INTO {tableName} ({col}) VALUES (@dt)";
        await command.ExecuteNonQueryAsync();

        var unix = (long)Convert.ToInt64(await connection.ExecuteScalarAsync($"SELECT toUnixTimestamp({col}) FROM {tableName}"));
        Assert.That(unix, Is.EqualTo(expected));
    }

    /// <summary>
    /// Issue #350 reproduction: bare ADO @-style parameter with a UTC DateTime
    /// must store the same UTC instant regardless of the server's session timezone.
    /// </summary>
    [Test]
    public async Task InferredHttpParam_UtcNow_ToBareDateTimeColumn_PreservesInstant()
    {
        // Specific reference instant to make the assertion deterministic across reruns.
        var dt = new DateTime(2026, 5, 22, 11, 48, 50, DateTimeKind.Utc);
        var expected = ToUnixSeconds(dt);

        var command = connection.CreateCommand();
        command.AddParameter("created_at", dt);
        command.CommandText = $"INSERT INTO {tableName} (dt_no_tz, dt_utc) VALUES (@created_at, @created_at)";
        await command.ExecuteNonQueryAsync();

        var unixNoTz = Convert.ToInt64(await connection.ExecuteScalarAsync($"SELECT toUnixTimestamp(dt_no_tz) FROM {tableName}"));
        var unixUtc = Convert.ToInt64(await connection.ExecuteScalarAsync($"SELECT toUnixTimestamp(dt_utc) FROM {tableName}"));
        Assert.Multiple(() =>
        {
            Assert.That(unixNoTz, Is.EqualTo(expected), "no-tz column under inferred @dt should match UTC instant");
            Assert.That(unixUtc, Is.EqualTo(expected), "UTC column under inferred @dt should match UTC instant");
        });
    }

    [Test]
    [TestCase("dt_utc")]
    [TestCase("dt_amsterdam")]
    [TestCase("dt_ny")]
    public async Task InferredHttpParam_LocalKind_PreservesInstant(string col)
    {
        var localDt = new DateTime(2024, 1, 15, 12, 0, 0, DateTimeKind.Local);
        var expected = ToUnixSeconds(localDt);

        var command = connection.CreateCommand();
        command.AddParameter("dt", localDt);
        command.CommandText = $"INSERT INTO {tableName} ({col}) VALUES (@dt)";
        await command.ExecuteNonQueryAsync();

        var unix = Convert.ToInt64(await connection.ExecuteScalarAsync($"SELECT toUnixTimestamp({col}) FROM {tableName}"));
        Assert.That(unix, Is.EqualTo(expected));
    }

    [Test]
    [TestCase("dt_utc")]
    [TestCase("dt_amsterdam")]
    [TestCase("dt_ny")]
    public async Task InferredHttpParam_DateTimeOffset_PreservesInstant(string col)
    {
        var dto = new DateTimeOffset(2024, 1, 15, 15, 0, 0, TimeSpan.FromHours(3)); // 12:00 UTC
        var expected = ToUnixSeconds(dto);

        var command = connection.CreateCommand();
        command.AddParameter("dt", dto);
        command.CommandText = $"INSERT INTO {tableName} ({col}) VALUES (@dt)";
        await command.ExecuteNonQueryAsync();

        var unix = Convert.ToInt64(await connection.ExecuteScalarAsync($"SELECT toUnixTimestamp({col}) FROM {tableName}"));
        Assert.That(unix, Is.EqualTo(expected));
    }

    [Test]
    public async Task InferredHttpParam_UtcKind_Epoch_RoundtripsCorrectly()
    {
        var dt = DateTimeConversions.DateTimeEpochStart;
        var command = connection.CreateCommand();
        command.AddParameter("dt", dt);
        command.CommandText = $"INSERT INTO {tableName} (dt_utc) VALUES (@dt)";
        await command.ExecuteNonQueryAsync();

        var result = (DateTime)await connection.ExecuteScalarAsync($"SELECT dt_utc FROM {tableName}");
        Assert.That(result, Is.EqualTo(DateTimeConversions.DateTimeEpochStart));
    }

    [Test]
    public async Task InferredHttpParam_DateTimeOffset_Epoch_RoundtripsCorrectly()
    {
        var dto = new DateTimeOffset(DateTimeConversions.DateTimeEpochStart, TimeSpan.Zero);
        var command = connection.CreateCommand();
        command.AddParameter("dt", dto);
        command.CommandText = $"INSERT INTO {tableName} (dt_utc) VALUES (@dt)";
        await command.ExecuteNonQueryAsync();

        var result = (DateTime)await connection.ExecuteScalarAsync($"SELECT dt_utc FROM {tableName}");
        Assert.That(result, Is.EqualTo(DateTimeConversions.DateTimeEpochStart));
    }

    /// <summary>
    /// Type inference must propagate into composite structures so an Array of UTC DateTime
    /// values is inferred as Array(DateTime('UTC')), not Array(DateTime). Without this, each
    /// element's UTC wall-clock would be parsed in session_timezone on non-UTC servers.
    /// </summary>
    [Test]
    public async Task InferredHttpParam_ArrayOfUtcDateTime_PreservesInstants()
    {
        var arr = new[]
        {
            new DateTime(2024, 1, 15, 12, 0, 0, DateTimeKind.Utc),
            new DateTime(2024, 6, 15, 14, 30, 0, DateTimeKind.Utc),
        };
        var expected = arr.Select(dt => new DateTimeOffset(dt).ToUnixTimeSeconds()).ToArray();

        var command = connection.CreateCommand();
        command.AddParameter("arr", arr);
        command.CommandText = "SELECT arrayMap(x -> toUnixTimestamp(x), @arr)";

        using var reader = (ClickHouseDataReader)await command.ExecuteReaderAsync();
        Assert.That(reader.Read(), Is.True);
        var result = ((System.Collections.IEnumerable)reader.GetValue(0)).Cast<object>().Select(Convert.ToInt64).ToArray();
        Assert.That(result, Is.EqualTo(expected));
    }

    [Test]
    public async Task InferredHttpParam_ArrayOfDateTimeOffset_PreservesInstants()
    {
        var arr = new[]
        {
            new DateTimeOffset(2024, 1, 15, 15, 0, 0, TimeSpan.FromHours(3)),
            new DateTimeOffset(2024, 6, 15, 10, 30, 0, TimeSpan.FromHours(-5)),
        };
        var expected = arr.Select(dto => dto.ToUnixTimeSeconds()).ToArray();

        var command = connection.CreateCommand();
        command.AddParameter("arr", arr);
        command.CommandText = "SELECT arrayMap(x -> toUnixTimestamp(x), @arr)";

        using var reader = (ClickHouseDataReader)await command.ExecuteReaderAsync();
        Assert.That(reader.Read(), Is.True);
        var result = ((System.Collections.IEnumerable)reader.GetValue(0)).Cast<object>().Select(Convert.ToInt64).ToArray();
        Assert.That(result, Is.EqualTo(expected));
    }

    /// <summary>
    /// Array of Local DateTime inserted into Array(DateTime('tz')) columns: the inferred
    /// Array(DateTime('UTC')) lets the server preserve the UTC instant for every element,
    /// then implicitly convert to the destination column's tz on store (tz only changes
    /// the display side; the underlying Unix instant is preserved).
    /// </summary>
    [Test]
    [TestCase("arr_utc")]
    [TestCase("arr_amsterdam")]
    [TestCase("arr_ny")]
    public async Task InferredHttpParam_ArrayOfLocalDateTime_PreservesInstants(string col)
    {
        var arr = new[]
        {
            new DateTime(2024, 1, 15, 12, 0, 0, DateTimeKind.Local),
            new DateTime(2024, 6, 15, 14, 30, 0, DateTimeKind.Local),
        };
        var expected = arr.Select(dt => new DateTimeOffset(dt).ToUnixTimeSeconds()).ToArray();

        var command = connection.CreateCommand();
        command.AddParameter("arr", arr);
        command.CommandText = $"INSERT INTO {tableName} ({col}) VALUES (@arr)";
        await command.ExecuteNonQueryAsync();

        using var reader = (ClickHouseDataReader)await connection.ExecuteReaderAsync($"SELECT arrayMap(x -> toUnixTimestamp(x), {col}) FROM {tableName}");
        Assert.That(reader.Read(), Is.True);
        var result = ((System.Collections.IEnumerable)reader.GetValue(0)).Cast<object>().Select(Convert.ToInt64).ToArray();
        Assert.That(result, Is.EqualTo(expected));
    }

    /// <summary>
    /// Same propagation through tuples — Tuple element inference also recurses through
    /// the value-based TypeConverter chain.
    /// </summary>
    [Test]
    public async Task InferredHttpParam_TupleContainingUtcDateTime_PreservesInstant()
    {
        var dt = new DateTime(2024, 1, 15, 12, 0, 0, DateTimeKind.Utc);
        var tup = ("hello", dt);
        var expected = new DateTimeOffset(dt).ToUnixTimeSeconds();

        var command = connection.CreateCommand();
        command.AddParameter("tup", tup);
        command.CommandText = "SELECT toUnixTimestamp(tupleElement(@tup, 2))";

        var unix = Convert.ToInt64(await command.ExecuteScalarAsync());
        Assert.That(unix, Is.EqualTo(expected));
    }

    /// <summary>
    /// Unspecified DateTime has no associated timezone, so inference deliberately leaves
    /// the type as bare DateTime. Documents that the result is therefore session_timezone
    /// dependent — users with wall-clock data must either pass it as UTC-anchored or
    /// supply an explicit {x:DateTime('Zone')} hint.
    /// </summary>
    [Test]
    public async Task InferredHttpParam_UnspecifiedKind_FallsThroughToBareHint_FootGun()
    {
        var dt = new DateTime(2024, 6, 15, 14, 30, 0, DateTimeKind.Unspecified);

        var command = connection.CreateCommand();
        command.AddParameter("dt", dt);
        command.CommandText = $"INSERT INTO {tableName} (dt_no_tz) VALUES (@dt)";
        await command.ExecuteNonQueryAsync();

        var unix = Convert.ToInt64(await connection.ExecuteScalarAsync($"SELECT toUnixTimestamp(dt_no_tz) FROM {tableName}"));

        // Expectation must mirror the foot-gun: wire wall-clock parsed in session_timezone.
        var sessionTz = DateTimeZoneProviders.Tzdb.GetZoneOrNull(sessionTimezone);
        var expected = sessionTz.AtLeniently(LocalDateTime.FromDateTime(dt)).ToInstant().ToUnixTimeSeconds();
        Assert.That(unix, Is.EqualTo(expected));
    }
}

/// <summary>
/// Tests for writing DateTime values via binary bulk copy.
/// This path uses AbstractDateTimeType.CoerceToDateTimeOffset and writes Unix timestamps.
/// </summary>
[TestFixture]
public class WriteDateTimeBulkCopyTests : AbstractConnectionTestFixture
{
    private readonly string tableName;

    public WriteDateTimeBulkCopyTests()
    {
        // Shared by every test in the fixture (recreated per test below); the base fixture drops it.
        tableName = CreateTableName("datetime_bulk_test");
    }

    [SetUp]
    public async Task SetUp()
    {
        // Each test inserts a single row and reads it back, so the shared table is reset here.
        await connection.ExecuteStatementAsync($"DROP TABLE IF EXISTS {tableName}");
        await connection.ExecuteStatementAsync($@"
            CREATE TABLE {tableName} (
                dt_utc DateTime('UTC'),
                dt_amsterdam DateTime('Europe/Amsterdam'),
                dt_no_tz DateTime
            ) ENGINE = Memory");
    }

    [TearDown]
    public async Task TearDown()
    {
        await connection.ExecuteStatementAsync($"DROP TABLE IF EXISTS {tableName}");
    }

    [Test]
    [TestCase("dt_utc")]
    [TestCase("dt_amsterdam")]
    [TestCase("dt_no_tz")]
    public async Task BulkCopy_UnspecifiedKind_RoundtripsWallClock(string col)
    {
        // Unspecified wall-clock is interpreted by the binary writer as already-in-target-tz,
        // so reading back via the same column yields the same wall-clock regardless of column tz.
        var dt = new DateTime(2024, 6, 15, 14, 30, 0, DateTimeKind.Unspecified);

        using var bulkCopy = new ClickHouseBulkCopy(connection)
        {
            DestinationTableName = tableName,
            ColumnNames = [col],
        };
        await bulkCopy.WriteToServerAsync([[dt]]);

        var result = (DateTime)await connection.ExecuteScalarAsync($"SELECT {col} FROM {tableName}");
        Assert.That(result.Ticks, Is.EqualTo(dt.Ticks));
    }

    [Test]
    public async Task BulkCopy_UnspecifiedKind_ToAmsterdamColumn_ReturnsCorrectOffset()
    {
        // June 15 - Amsterdam is UTC+2 (CEST - summer time)
        var original = new DateTime(2024, 6, 15, 14, 30, 0, DateTimeKind.Unspecified);

        using var bulkCopy = new ClickHouseBulkCopy(connection)
        {
            DestinationTableName = tableName,
            ColumnNames = ["dt_amsterdam"],
        };
        await bulkCopy.WriteToServerAsync([[original]]);

        var reader = (ClickHouseDataReader)await connection.ExecuteReaderAsync($"SELECT dt_amsterdam FROM {tableName}");
        Assert.That(reader.Read(), Is.True);
        var dto = reader.GetDateTimeOffset(0);

        Assert.That(dto.Offset.TotalHours, Is.EqualTo(2), "Should have Amsterdam summer time offset (CEST)");
        Assert.That(dto.DateTime, Is.EqualTo(original));
    }

    [Test]
    [TestCase("dt_utc")]
    [TestCase("dt_amsterdam")]
    [TestCase("dt_no_tz")]
    public async Task BulkCopy_UtcKind_PreservesInstant(string col)
    {
        var utcDt = new DateTime(2024, 1, 15, 12, 0, 0, DateTimeKind.Utc);
        var expected = new DateTimeOffset(utcDt).ToUnixTimeSeconds();

        using var bulkCopy = new ClickHouseBulkCopy(connection)
        {
            DestinationTableName = tableName,
            ColumnNames = [col],
        };
        await bulkCopy.WriteToServerAsync([[utcDt]]);

        var unix = Convert.ToInt64(await connection.ExecuteScalarAsync($"SELECT toUnixTimestamp({col}) FROM {tableName}"));
        Assert.That(unix, Is.EqualTo(expected));
    }

    [Test]
    [TestCase("dt_utc")]
    [TestCase("dt_amsterdam")]
    [TestCase("dt_no_tz")]
    public async Task BulkCopy_LocalKind_PreservesInstant(string col)
    {
        var localDt = new DateTime(2024, 1, 15, 12, 0, 0, DateTimeKind.Local);
        var expected = new DateTimeOffset(localDt).ToUnixTimeSeconds();

        using var bulkCopy = new ClickHouseBulkCopy(connection)
        {
            DestinationTableName = tableName,
            ColumnNames = [col],
        };
        await bulkCopy.WriteToServerAsync([[localDt]]);

        var unix = Convert.ToInt64(await connection.ExecuteScalarAsync($"SELECT toUnixTimestamp({col}) FROM {tableName}"));
        Assert.That(unix, Is.EqualTo(expected));
    }

    [Test]
    [TestCase("dt_utc")]
    [TestCase("dt_amsterdam")]
    [TestCase("dt_no_tz")]
    public async Task BulkCopy_DateTimeOffset_PreservesInstant(string col)
    {
        var dto = new DateTimeOffset(2024, 1, 15, 15, 0, 0, TimeSpan.FromHours(3)); // 12:00 UTC
        var expected = dto.ToUnixTimeSeconds();

        using var bulkCopy = new ClickHouseBulkCopy(connection)
        {
            DestinationTableName = tableName,
            ColumnNames = [col],
        };
        await bulkCopy.WriteToServerAsync([[dto]]);

        var unix = Convert.ToInt64(await connection.ExecuteScalarAsync($"SELECT toUnixTimestamp({col}) FROM {tableName}"));
        Assert.That(unix, Is.EqualTo(expected));
    }

    /// <summary>
    /// Test that DateTimeConversions.DateTimeEpochStart works with bulk copy (binary serialization).
    /// </summary>
    [Test]
    public async Task BulkCopy_DateTimeUnixEpoch_ShouldWork()
    {
        var dt = DateTimeConversions.DateTimeEpochStart; // 1970-01-01 00:00:00 UTC

        using var bulkCopy = new ClickHouseBulkCopy(connection)
        {
            DestinationTableName = tableName,
            ColumnNames = ["dt_utc"]
        };
        
        await bulkCopy.WriteToServerAsync([[dt]]);

        var result = (DateTime)await connection.ExecuteScalarAsync($"SELECT dt_utc FROM {tableName}");
        Assert.That(result, Is.EqualTo(DateTimeConversions.DateTimeEpochStart));
    }

    /// <summary>
    /// Test that new DateTimeOffset(DateTimeConversions.DateTimeEpochStart, TimeSpan.Zero) works with bulk copy (binary serialization).
    /// </summary>
    [Test]
    public async Task BulkCopy_DateTimeOffsetUnixEpoch_ShouldWork()
    {
        var dto = new DateTimeOffset(DateTimeConversions.DateTimeEpochStart, TimeSpan.Zero); // 1970-01-01 00:00:00 +00:00

        using var bulkCopy = new ClickHouseBulkCopy(connection)
        {
            DestinationTableName = tableName,
            ColumnNames = ["dt_utc"]
        };

        await bulkCopy.WriteToServerAsync([[dto]]);

        var result = (DateTime)await connection.ExecuteScalarAsync($"SELECT dt_utc FROM {tableName}");
        Assert.That(result, Is.EqualTo(DateTimeConversions.DateTimeEpochStart));
    }
}

/// <summary>
/// Tests for writing DateTime64 values via HTTP parameters with explicit type hints.
/// DateTime64 has sub-second precision and may have different edge cases than DateTime.
/// Parameterized over session_timezone so explicit-hint behavior is verified across server zones.
/// </summary>
[TestFixture("UTC")]
[TestFixture("Europe/Amsterdam")]
public class WriteDateTime64HttpParamTests : IDisposable
{
    protected readonly ClickHouseConnection connection;
    protected readonly ClickHouseClient client;
    private readonly string tableName;
    private bool disposed;

    public WriteDateTime64HttpParamTests(string sessionTimezone)
    {
        var settings = TestUtilities.GetTestClickHouseClientSettings();
        settings.CustomSettings["session_timezone"] = sessionTimezone;
        client = new ClickHouseClient(settings);
        connection = client.CreateConnection();
        client.ExecuteNonQueryAsync("CREATE DATABASE IF NOT EXISTS test;").GetAwaiter().GetResult();
        // One table per fixture instance, recreated per test below, so the session_timezone
        // cases stay apart from each other and from the other concurrent test suites.
        tableName = TestUtilities.CreateTableName($"datetime64_http_{sessionTimezone}");
    }

    [OneTimeTearDown]
    public void Dispose()
    {
        // NUnit both invokes [OneTimeTearDown] and disposes the fixture instance, so this can run twice.
        if (disposed)
            return;
        disposed = true;

        try
        {
            connection?.ExecuteStatementAsync($"DROP TABLE IF EXISTS {tableName}").GetAwaiter().GetResult();
        }
        catch (Exception e)
        {
            // Best effort: a leftover table must not fail an otherwise passing fixture.
            TestContext.Progress.WriteLine($"Failed to drop test table {tableName}: {e.Message}");
        }

        connection?.Dispose();
        client?.Dispose();
    }

    [SetUp]
    public async Task SetUp()
    {
        // Each test inserts a single row and reads it back, so the shared table is reset here.
        await connection.ExecuteStatementAsync($"DROP TABLE IF EXISTS {tableName}");
        await connection.ExecuteStatementAsync($@"
            CREATE TABLE {tableName} (
                dt64_utc DateTime64(3, 'UTC'),
                dt64_amsterdam DateTime64(3, 'Europe/Amsterdam'),
                dt64_no_tz DateTime64(3)
            ) ENGINE = Memory");
    }

    [TearDown]
    public async Task TearDown()
    {
        await connection.ExecuteStatementAsync($"DROP TABLE IF EXISTS {tableName}");
    }

    [Test]
    public async Task HttpParam_DateTime64_UnixEpoch_ShouldWork()
    {
        var dt = DateTimeConversions.DateTimeEpochStart;

        var command = connection.CreateCommand();
        command.AddParameter("dt", dt);
        command.CommandText = $"INSERT INTO {tableName} (dt64_utc) VALUES ({{dt:DateTime64(3,'UTC')}})";
        await command.ExecuteNonQueryAsync();

        var result = (DateTime)await connection.ExecuteScalarAsync($"SELECT dt64_utc FROM {tableName}");
        Assert.That(result, Is.EqualTo(DateTimeConversions.DateTimeEpochStart));
    }

    [Test]
    [TestCase("dt64_utc")]
    [TestCase("dt64_amsterdam")]
    public async Task HttpParam_DateTime64_UtcKind_PreservesInstant(string col)
    {
        var utcDt = new DateTime(2024, 1, 15, 12, 30, 45, 123, DateTimeKind.Utc);
        var expected = new DateTimeOffset(utcDt).ToUnixTimeMilliseconds();

        var command = connection.CreateCommand();
        command.AddParameter("dt", utcDt);
        command.CommandText = $"INSERT INTO {tableName} ({col}) VALUES ({{dt:DateTime64(3,'UTC')}})";
        await command.ExecuteNonQueryAsync();

        var unixMs = Convert.ToInt64(await connection.ExecuteScalarAsync($"SELECT toUnixTimestamp64Milli({col}) FROM {tableName}"));
        Assert.That(unixMs, Is.EqualTo(expected));
    }

    [Test]
    public async Task HttpParam_DateTime64_UnspecifiedKind_ToUtcColumn_PreservesWallClock()
    {
        var dt = new DateTime(2024, 1, 15, 12, 30, 45, 123, DateTimeKind.Unspecified);

        var command = connection.CreateCommand();
        command.AddParameter("dt", dt);
        command.CommandText = $"INSERT INTO {tableName} (dt64_utc) VALUES ({{dt:DateTime64(3,'UTC')}})";
        await command.ExecuteNonQueryAsync();

        var result = (DateTime)await connection.ExecuteScalarAsync($"SELECT dt64_utc FROM {tableName}");

        Assert.That(result, Is.EqualTo(DateTime.SpecifyKind(dt, DateTimeKind.Utc)));
    }

    [Test]
    public async Task HttpParam_DateTime64_LocalKind_ToUtcColumn_PreservesInstant()
    {
        var localDt = new DateTime(2024, 1, 15, 12, 0, 0, DateTimeKind.Local);
        var expectedUtc = new DateTimeOffset(localDt).UtcDateTime;

        var command = connection.CreateCommand();
        command.AddParameter("dt", localDt);
        command.CommandText = $"INSERT INTO {tableName} (dt64_utc) VALUES ({{dt:DateTime64(3,'UTC')}})";
        await command.ExecuteNonQueryAsync();

        var result = (DateTime)await connection.ExecuteScalarAsync($"SELECT dt64_utc FROM {tableName}");

        Assert.That(result, Is.EqualTo(DateTime.SpecifyKind(expectedUtc, DateTimeKind.Utc)).Within(TimeSpan.FromMilliseconds(1)));
    }

    [Test]
    public async Task HttpParam_DateTime64_DateTimeOffset_PreservesInstant()
    {
        var dto = new DateTimeOffset(2024, 1, 15, 15, 0, 0, 123, TimeSpan.FromHours(3)); // 15:00 +03:00 = 12:00 UTC

        var command = connection.CreateCommand();
        command.AddParameter("dt", dto);
        command.CommandText = $"INSERT INTO {tableName} (dt64_utc) VALUES ({{dt:DateTime64(3,'UTC')}})";
        await command.ExecuteNonQueryAsync();

        var result = (DateTime)await connection.ExecuteScalarAsync($"SELECT dt64_utc FROM {tableName}");

        Assert.That(result.Hour, Is.EqualTo(12));
        Assert.That(result.Millisecond, Is.EqualTo(123));
    }
}

/// <summary>
/// Tests for writing DateTime64 values via binary bulk copy.
/// </summary>
[TestFixture]
public class WriteDateTime64BulkCopyTests : AbstractConnectionTestFixture
{
    private readonly string tableName;

    public WriteDateTime64BulkCopyTests()
    {
        // Shared by every test in the fixture (recreated per test below); the base fixture drops it.
        tableName = CreateTableName("datetime64_bulk_test");
    }

    [SetUp]
    public async Task SetUp()
    {
        // Each test inserts a single row and reads it back, so the shared table is reset here.
        await connection.ExecuteStatementAsync($"DROP TABLE IF EXISTS {tableName}");
        await connection.ExecuteStatementAsync($@"
            CREATE TABLE {tableName} (
                dt64_utc DateTime64(3, 'UTC'),
                dt64_amsterdam DateTime64(3, 'Europe/Amsterdam'),
                dt64_no_tz DateTime64(3)
            ) ENGINE = Memory");
    }

    [TearDown]
    public async Task TearDown()
    {
        await connection.ExecuteStatementAsync($"DROP TABLE IF EXISTS {tableName}");
    }

    [Test]
    public async Task BulkCopy_DateTime64_UnixEpoch_ShouldWork()
    {
        var dt = DateTimeConversions.DateTimeEpochStart;

        using var bulkCopy = new ClickHouseBulkCopy(connection)
        {
            DestinationTableName = tableName,
            ColumnNames = ["dt64_utc"]
        };
        
        await bulkCopy.WriteToServerAsync([[dt]]);

        var result = (DateTime)await connection.ExecuteScalarAsync($"SELECT dt64_utc FROM {tableName}");
        Assert.That(result, Is.EqualTo(DateTimeConversions.DateTimeEpochStart));
    }

    [Test]
    [TestCase("dt64_utc")]
    [TestCase("dt64_amsterdam")]
    [TestCase("dt64_no_tz")]
    public async Task BulkCopy_DateTime64_UtcKind_PreservesInstant(string col)
    {
        var utcDt = new DateTime(2024, 1, 15, 12, 30, 45, 123, DateTimeKind.Utc);
        var expected = new DateTimeOffset(utcDt).ToUnixTimeMilliseconds();

        using var bulkCopy = new ClickHouseBulkCopy(connection)
        {
            DestinationTableName = tableName,
            ColumnNames = [col],
        };
        await bulkCopy.WriteToServerAsync([[utcDt]]);

        var unixMs = Convert.ToInt64(await connection.ExecuteScalarAsync($"SELECT toUnixTimestamp64Milli({col}) FROM {tableName}"));
        Assert.That(unixMs, Is.EqualTo(expected));
    }

    [Test]
    [TestCase("dt64_utc")]
    [TestCase("dt64_amsterdam")]
    [TestCase("dt64_no_tz")]
    public async Task BulkCopy_DateTime64_UnspecifiedKind_RoundtripsWallClock(string col)
    {
        // Unspecified wall-clock is interpreted as already-in-target-tz by the binary writer,
        // so reading back via the same column yields the same wall-clock + precision.
        var dt = new DateTime(2024, 1, 15, 12, 30, 45, 123, DateTimeKind.Unspecified);

        using var bulkCopy = new ClickHouseBulkCopy(connection)
        {
            DestinationTableName = tableName,
            ColumnNames = [col],
        };
        await bulkCopy.WriteToServerAsync([[dt]]);

        var result = (DateTime)await connection.ExecuteScalarAsync($"SELECT {col} FROM {tableName}");
        Assert.That(result.Ticks, Is.EqualTo(dt.Ticks));
    }

    [Test]
    [TestCase("dt64_utc")]
    [TestCase("dt64_amsterdam")]
    [TestCase("dt64_no_tz")]
    public async Task BulkCopy_DateTime64_LocalKind_PreservesInstant(string col)
    {
        var localDt = new DateTime(2024, 1, 15, 12, 0, 0, DateTimeKind.Local);
        var expected = new DateTimeOffset(localDt).ToUnixTimeMilliseconds();

        using var bulkCopy = new ClickHouseBulkCopy(connection)
        {
            DestinationTableName = tableName,
            ColumnNames = [col],
        };
        await bulkCopy.WriteToServerAsync([[localDt]]);

        var unixMs = Convert.ToInt64(await connection.ExecuteScalarAsync($"SELECT toUnixTimestamp64Milli({col}) FROM {tableName}"));
        Assert.That(unixMs, Is.EqualTo(expected));
    }
}

/// <summary>
/// Regression tests for GitHub issue #370: DateTime/DateTime64 columns declared with
/// ClickHouse's synthetic fixed-offset timezone names (e.g. <c>Fixed/UTC+05:30:00</c>) were
/// silently dropped because <c>DateTimeZoneProviders.Tzdb.GetZoneOrNull</c> returns null for
/// them, shifting the wall-clock value by the offset amount.
/// </summary>
[TestFixture]
public class ReadDateTimeFixedUtcOffsetTests : AbstractConnectionTestFixture
{
    // (sql, expected wall-clock, expected DateTime.Kind, expected GetDateTimeOffset offset)
    private static IEnumerable<TestCaseData> FixedUtcOffsetCases()
    {
        var wallClock = new DateTime(2024, 1, 15, 10, 30, 0);

        // A non-zero fixed offset preserves the displayed wall-clock and yields Kind=Unspecified.
        yield return new TestCaseData(
            "SELECT toDateTime('2024-01-15 10:30:00', 'Fixed/UTC+05:30:00')",
            wallClock, DateTimeKind.Unspecified, new TimeSpan(5, 30, 0))
            .SetName("ReadDateTime_PositiveFixedUtcOffset");
        yield return new TestCaseData(
            "SELECT toDateTime('2024-01-15 10:30:00', 'Fixed/UTC-07:00:00')",
            wallClock, DateTimeKind.Unspecified, new TimeSpan(-7, 0, 0))
            .SetName("ReadDateTime_NegativeFixedUtcOffset");

        // A zero fixed offset resolves to a UTC-equivalent zone, so Kind=Utc and the offset is zero.
        yield return new TestCaseData(
            "SELECT toDateTime('2024-01-15 10:30:00', 'Fixed/UTC+00:00:00')",
            wallClock, DateTimeKind.Utc, TimeSpan.Zero)
            .SetName("ReadDateTime_ZeroFixedUtcOffset_IsUtc");

        // +/-14 h is the largest offset the server accepts, so it is the widest name a column
        // can carry. Verified against 26.9, which rejects anything further from UTC.
        yield return new TestCaseData(
            "SELECT toDateTime('2024-01-15 10:30:00', 'Fixed/UTC+14:00:00')",
            wallClock, DateTimeKind.Unspecified, new TimeSpan(14, 0, 0))
            .SetName("ReadDateTime_MaxFixedUtcOffset");
        yield return new TestCaseData(
            "SELECT toDateTime('2024-01-15 10:30:00', 'Fixed/UTC-14:00:00')",
            wallClock, DateTimeKind.Unspecified, new TimeSpan(-14, 0, 0))
            .SetName("ReadDateTime_MinFixedUtcOffset");

        // DateTime64 uses the same offset handling and preserves sub-second precision.
        yield return new TestCaseData(
            "SELECT toDateTime64('2024-01-15 10:30:00.123', 3, 'Fixed/UTC+05:30:00')",
            new DateTime(2024, 1, 15, 10, 30, 0, 123), DateTimeKind.Unspecified, new TimeSpan(5, 30, 0))
            .SetName("ReadDateTime64_PositiveFixedUtcOffset");
        yield return new TestCaseData(
            "SELECT toDateTime64('2024-01-15 10:30:00.456', 3, 'Fixed/UTC-07:00:00')",
            new DateTime(2024, 1, 15, 10, 30, 0, 456), DateTimeKind.Unspecified, new TimeSpan(-7, 0, 0))
            .SetName("ReadDateTime64_NegativeFixedUtcOffset");
    }

    /// <summary>
    /// A resolvable Fixed/UTC column must preserve the wall-clock value the server displays,
    /// set DateTime.Kind from the offset (Utc when the offset is zero, otherwise Unspecified),
    /// and expose the fixed offset through GetDateTimeOffset(). Before the fix the synthetic
    /// name resolved to null and the value was silently shifted to the UTC projection.
    /// </summary>
    [TestCaseSource(nameof(FixedUtcOffsetCases))]
    public async Task ReadDateTime_WithFixedUtcOffset_PreservesWallClockKindAndOffset(
        string sql, DateTime expectedWallClock, DateTimeKind expectedKind, TimeSpan expectedOffset)
    {
        using var reader = (ClickHouseDataReader)await connection.ExecuteReaderAsync(sql);
        Assert.That(reader.Read(), Is.True);

        var dateTime = reader.GetDateTime(0);
        var dateTimeOffset = reader.GetDateTimeOffset(0);

        Assert.Multiple(() =>
        {
            Assert.That(dateTime, Is.EqualTo(expectedWallClock), "wall-clock value");
            Assert.That(dateTime.Kind, Is.EqualTo(expectedKind), "DateTime.Kind");
            Assert.That(dateTimeOffset.Offset, Is.EqualTo(expectedOffset), "GetDateTimeOffset offset");
            Assert.That(dateTimeOffset.DateTime, Is.EqualTo(expectedWallClock), "GetDateTimeOffset wall-clock");
        });
    }

    /// <summary>
    /// A minute field above 59 carries into the hour: 26.3 and 26.9 resolve Fixed/UTC+05:60:00 to
    /// +06:00, and the driver has to agree. 26.10 rejects the name, so no column there can carry it.
    /// </summary>
    [Test]
    public async Task ReadDateTime_FixedUtcOffsetWithMinuteCarry_ResolvesToTheNextHour()
    {
        if (TestUtilities.ServerVersion is null || TestUtilities.ServerVersion >= new Version(26, 10))
        {
            Assert.Ignore("ClickHouse 26.10 and later reject a Fixed/UTC minute field above 59.");
        }

        await ReadDateTime_WithFixedUtcOffset_PreservesWallClockKindAndOffset(
            "SELECT toDateTime('2024-01-15 10:30:00', 'Fixed/UTC+05:60:00')",
            new DateTime(2024, 1, 15, 10, 30, 0), DateTimeKind.Unspecified, new TimeSpan(6, 0, 0));
    }

    /// <summary>
    /// Contrast case: a same-offset IANA zone (Asia/Kolkata, UTC+05:30) keeps its existing
    /// behaviour and is unaffected by the Fixed/UTC parsing path, proving the fix is targeted.
    /// </summary>
    [Test]
    public async Task ReadDateTime_WithIanaTimezone_IsUnaffectedByFix()
    {
        // Asia/Kolkata is UTC+05:30 — the same offset as Fixed/UTC+05:30:00.
        using var reader = (ClickHouseDataReader)await connection.ExecuteReaderAsync(
            "SELECT toDateTime('2024-01-15 10:30:00', 'Asia/Kolkata')");
        Assert.That(reader.Read(), Is.True);

        var dateTime = reader.GetDateTime(0);
        var dateTimeOffset = reader.GetDateTimeOffset(0);

        Assert.Multiple(() =>
        {
            Assert.That(dateTime, Is.EqualTo(new DateTime(2024, 1, 15, 10, 30, 0)), "wall-clock value");
            Assert.That(dateTime.Kind, Is.EqualTo(DateTimeKind.Unspecified), "DateTime.Kind");
            Assert.That(dateTimeOffset.Offset, Is.EqualTo(new TimeSpan(5, 30, 0)), "Asia/Kolkata offset (UTC+05:30)");
        });
    }
}

/// <summary>
/// Unit tests for ResolveTimezone via type-string parsing. These exercise branches that cannot
/// be reached through integration tests (the server never emits unrecognised or malformed
/// timezone names) but are needed to cover the fallback paths in
/// AbstractDateTimeType.ResolveTimezone.
/// </summary>
[TestFixture]
public class ResolveTimezoneParseTests
{
    private static IEnumerable<TestCaseData> UnresolvableTimezoneCases()
    {
        // Not IANA and not a Fixed/UTC offset → regex no-match → null TimeZone.
        yield return new TestCaseData("DateTime('Unknown/TZ')").SetName("ParseDateTime_UnrecognizedName");
        yield return new TestCaseData("DateTime64(3, 'Unknown/TZ')").SetName("ParseDateTime64_UnrecognizedName");
        // Each field has to be exactly two digits, the only spelling the server resolves.
        yield return new TestCaseData("DateTime('Fixed/UTC+5:00:00')").SetName("ParseDateTime_FixedUtcSingleDigitHour");
        // Past NodaTime's +/-18 h Offset range → range guard rejects → null TimeZone. Only a
        // server older than 26.9 can send such a name; 26.9 caps a fixed offset at 14 hours.
        yield return new TestCaseData("DateTime('Fixed/UTC+19:00:00')").SetName("ParseDateTime_FixedUtcHoursOutOfRange");
        yield return new TestCaseData("DateTime64(3, 'Fixed/UTC-23:00:00')").SetName("ParseDateTime64_FixedUtcHoursOutOfRange");
        // Carrying every field to its limit is ~100 h, so the range guard still rejects it.
        yield return new TestCaseData("DateTime('Fixed/UTC+99:99:99')").SetName("ParseDateTime_FixedUtcAllFieldsOutOfRange");
    }

    /// <summary>
    /// Names that cannot be resolved (non-IANA, non-matching, or malformed Fixed/UTC) leave
    /// TimeZone null so the driver uses its UTC-wall-clock fallback. Covers the regex-no-match
    /// branch of ResolveTimezone for both DateTime and DateTime64.
    /// </summary>
    [TestCaseSource(nameof(UnresolvableTimezoneCases))]
    public void Parse_WithUnresolvableTimezone_HasNullTimeZone(string typeString)
    {
        var type = (AbstractDateTimeType)TypeConverter.ParseClickHouseType(typeString, TypeSettings.Default);

        Assert.That(type.TimeZone, Is.Null);
    }

    // (type string, expected fixed offset in seconds)
    private static IEnumerable<TestCaseData> ValidFixedUtcOffsetCases()
    {
        yield return new TestCaseData("DateTime('Fixed/UTC+05:59:59')", (5 * 3600) + (59 * 60) + 59)
            .SetName("ParseDateTime_FixedUtcMaxMinutesSeconds");
        yield return new TestCaseData("DateTime('Fixed/UTC+18:00:00')", 18 * 3600)
            .SetName("ParseDateTime_FixedUtcMaxInRangeHours");
        yield return new TestCaseData("DateTime('Fixed/UTC-18:00:00')", -18 * 3600)
            .SetName("ParseDateTime_FixedUtcMinInRangeHours");

        // A field above its natural limit carries into the next one, which is how the server
        // reads it: 26.3 and 26.9 both resolve Fixed/UTC+05:60:00 to +06:00 (26.10 rejects it), and
        // 26.3 resolves Fixed/UTC+05:00:60 to +05:01:00 (26.9 rejects it for being finer than 15 min).
        yield return new TestCaseData("DateTime('Fixed/UTC+05:60:00')", 6 * 3600)
            .SetName("ParseDateTime_FixedUtcMinutesCarryIntoHour");
        yield return new TestCaseData("DateTime('Fixed/UTC+05:00:60')", (5 * 3600) + 60)
            .SetName("ParseDateTime_FixedUtcSecondsCarryIntoMinute");
    }

    /// <summary>
    /// A well-formed Fixed/UTC name within NodaTime's ±18 h range resolves to a fixed-offset
    /// zone with exactly that offset. The boundary cases (59:59 minutes/seconds and the ±18 h
    /// cap) prove the range guard accepts all valid values.
    /// </summary>
    [TestCaseSource(nameof(ValidFixedUtcOffsetCases))]
    public void Parse_WithValidFixedUtcOffset_ResolvesToFixedOffsetZone(string typeString, int expectedOffsetSeconds)
    {
        var type = (AbstractDateTimeType)TypeConverter.ParseClickHouseType(typeString, TypeSettings.Default);

        Assert.That(type.TimeZone, Is.Not.Null);
        Assert.That(type.TimeZone.MaxOffset, Is.EqualTo(Offset.FromSeconds(expectedOffsetSeconds)));
    }
}

/// <summary>
/// Regression tests for GitHub issue #515: GetDateTimeOffset returned the wrong instant for
/// timestamps in the second occurrence of a repeated hour (when the clocks go back), because it re-interpreted the
/// wall-clock DateTime in the column timezone instead of using the offset of the stored instant.
/// </summary>
[TestFixture]
public class ReadDateTimeOffsetAmbiguousDstTests : AbstractConnectionTestFixture
{
    // Both instants render as local 01:30:00 in America/New_York on the 2025 fall-back day:
    //   1762061400 = 2025-11-02 05:30:00Z, the first occurrence  (EDT, -04:00)
    //   1762065000 = 2025-11-02 06:30:00Z, the second occurrence (EST, -05:00)
    private const long FirstOccurrence = 1762061400;
    private const long SecondOccurrence = 1762065000;

    private static readonly DateTime AmbiguousWallClock = new(2025, 11, 2, 1, 30, 0);

    // (sql, expected UTC instant, expected offset)
    private static IEnumerable<TestCaseData> AmbiguousDstCases()
    {
        // The second occurrence is the reported bug: the lenient resolver picked -04:00,
        // shifting the returned instant an hour earlier than the stored one.
        yield return new TestCaseData(
            $"SELECT toTimeZone(toDateTime({SecondOccurrence}, 'UTC'), 'America/New_York')",
            SecondOccurrence, TimeSpan.FromHours(-5))
            .SetName("ReadDateTimeOffset_DateTime_SecondOccurrence");
        yield return new TestCaseData(
            $"SELECT toTimeZone(toDateTime64({SecondOccurrence}, 3, 'UTC'), 'America/New_York')",
            SecondOccurrence, TimeSpan.FromHours(-5))
            .SetName("ReadDateTimeOffset_DateTime64_SecondOccurrence");
        // Every DateTime64 scale reaches the instant through the same tick shift, so the whole range is pinned.
        yield return new TestCaseData(
            $"SELECT toTimeZone(toDateTime64({SecondOccurrence}, 0, 'UTC'), 'America/New_York')",
            SecondOccurrence, TimeSpan.FromHours(-5))
            .SetName("ReadDateTimeOffset_DateTime64Scale0_SecondOccurrence");
        yield return new TestCaseData(
            $"SELECT toTimeZone(toDateTime64({SecondOccurrence}, 9, 'UTC'), 'America/New_York')",
            SecondOccurrence, TimeSpan.FromHours(-5))
            .SetName("ReadDateTimeOffset_DateTime64Scale9_SecondOccurrence");
        yield return new TestCaseData(
            $"SELECT CAST(toTimeZone(toDateTime({SecondOccurrence}, 'UTC'), 'America/New_York') AS Nullable(DateTime('America/New_York')))",
            SecondOccurrence, TimeSpan.FromHours(-5))
            .SetName("ReadDateTimeOffset_NullableDateTime_SecondOccurrence");
        // Wire-transparent wrappers decode through the same slot as the type they wrap.
        yield return new TestCaseData(
            $"SELECT toLowCardinality(toTimeZone(toDateTime({SecondOccurrence}, 'UTC'), 'America/New_York')) SETTINGS allow_suspicious_low_cardinality_types = 1",
            SecondOccurrence, TimeSpan.FromHours(-5))
            .SetName("ReadDateTimeOffset_LowCardinalityDateTime_SecondOccurrence");
        yield return new TestCaseData(
            $"SELECT CAST(toTimeZone(toDateTime({SecondOccurrence}, 'UTC'), 'America/New_York') AS SimpleAggregateFunction(max, DateTime('America/New_York')))",
            SecondOccurrence, TimeSpan.FromHours(-5))
            .SetName("ReadDateTimeOffset_SimpleAggregateFunctionDateTime_SecondOccurrence");

        // Contrast cases: the first occurrence of the same wall clock already agreed with the
        // stored instant and must keep its -04:00 offset.
        yield return new TestCaseData(
            $"SELECT toTimeZone(toDateTime({FirstOccurrence}, 'UTC'), 'America/New_York')",
            FirstOccurrence, TimeSpan.FromHours(-4))
            .SetName("ReadDateTimeOffset_DateTime_FirstOccurrence");
        yield return new TestCaseData(
            $"SELECT toTimeZone(toDateTime64({FirstOccurrence}, 3, 'UTC'), 'America/New_York')",
            FirstOccurrence, TimeSpan.FromHours(-4))
            .SetName("ReadDateTimeOffset_DateTime64_FirstOccurrence");
    }

    /// <summary>
    /// GetDateTimeOffset must return the instant the server stored, with the offset that instant
    /// actually had in the column timezone — including for the ambiguous second occurrence of a
    /// fall-back hour, where the wall clock alone cannot distinguish the two offsets.
    /// </summary>
    [TestCaseSource(nameof(AmbiguousDstCases))]
    public async Task ReadDateTimeOffset_FromAmbiguousDstInstant_PreservesInstantAndOffset(
        string sql, long expectedUnixSeconds, TimeSpan expectedOffset)
    {
        using var reader = (ClickHouseDataReader)await connection.ExecuteReaderAsync(sql);
        Assert.That(reader.Read(), Is.True);

        var dto = reader.GetDateTimeOffset(0);

        Assert.Multiple(() =>
        {
            Assert.That(dto.ToUnixTimeSeconds(), Is.EqualTo(expectedUnixSeconds), "stored instant");
            Assert.That(dto.Offset, Is.EqualTo(expectedOffset), "offset of the stored instant");
            Assert.That(dto.DateTime, Is.EqualTo(AmbiguousWallClock), "wall-clock value");
        });
    }

    /// <summary>
    /// Contrast case: a non-ambiguous instant in the same DST-observing zone keeps the offset and
    /// wall clock it had before the fix, proving the change is limited to instant preservation.
    /// </summary>
    [Test]
    public async Task ReadDateTimeOffset_FromUnambiguousInstant_IsUnchanged()
    {
        // 2025-07-15 16:30:00Z is 12:30 EDT (-04:00), well clear of any transition.
        using var reader = (ClickHouseDataReader)await connection.ExecuteReaderAsync(
            "SELECT toTimeZone(toDateTime('2025-07-15 16:30:00', 'UTC'), 'America/New_York')");
        Assert.That(reader.Read(), Is.True);

        var dto = reader.GetDateTimeOffset(0);

        Assert.Multiple(() =>
        {
            Assert.That(dto.Offset, Is.EqualTo(TimeSpan.FromHours(-4)), "EDT offset");
            Assert.That(dto.DateTime, Is.EqualTo(new DateTime(2025, 7, 15, 12, 30, 0)), "wall-clock value");
            Assert.That(dto.UtcDateTime, Is.EqualTo(new DateTime(2025, 7, 15, 16, 30, 0, DateTimeKind.Utc)), "stored instant");
        });
    }

    /// <summary>
    /// A row mixing date/time columns with other types must stay byte-aligned while the instants are
    /// captured, and every column must keep decoding to the same value it did before.
    /// </summary>
    [Test]
    public async Task ReadDateTimeOffset_FromMixedColumnRow_KeepsAllColumnsAligned()
    {
        using var reader = (ClickHouseDataReader)await connection.ExecuteReaderAsync($@"
            SELECT 'before' AS s1,
                   toTimeZone(toDateTime({SecondOccurrence}, 'UTC'), 'America/New_York') AS dt,
                   CAST(NULL AS Nullable(DateTime('America/New_York'))) AS dt_null,
                   toDate('2025-11-02') AS d,
                   toTimeZone(toDateTime64({SecondOccurrence}, 3, 'UTC'), 'America/New_York') AS dt64,
                   toInt32(42) AS n,
                   'after' AS s2");
        Assert.That(reader.Read(), Is.True);

        Assert.Multiple(() =>
        {
            Assert.That(reader.GetString(0), Is.EqualTo("before"));
            Assert.That(reader.GetDateTimeOffset(1).ToUnixTimeSeconds(), Is.EqualTo(SecondOccurrence));
            Assert.That(reader.IsDBNull(2), Is.True, "NULL date/time column stays null");
            Assert.That(reader.GetDateTime(3), Is.EqualTo(new DateTime(2025, 11, 2)));
            Assert.That(reader.GetDateTimeOffset(3).Offset, Is.EqualTo(TimeSpan.Zero), "Date has no instant");
            Assert.That(reader.GetDateTimeOffset(4).ToUnixTimeSeconds(), Is.EqualTo(SecondOccurrence));
            Assert.That(reader.GetInt32(5), Is.EqualTo(42));
            Assert.That(reader.GetString(6), Is.EqualTo("after"));
        });
    }

    /// <summary>
    /// The captured instant must belong to the current row: reading a second row has to replace the
    /// offset of the first, never leave it visible.
    /// </summary>
    [Test]
    public async Task ReadDateTimeOffset_AcrossRows_UsesCurrentRowInstant()
    {
        using var reader = (ClickHouseDataReader)await connection.ExecuteReaderAsync($@"
            SELECT toTimeZone(toDateTime(ts, 'UTC'), 'America/New_York') AS dt
            FROM values('ts UInt32', ({SecondOccurrence}), ({FirstOccurrence}), (1752597000))
            ORDER BY ts DESC");

        var offsets = new List<DateTimeOffset>();
        while (reader.Read())
            offsets.Add(reader.GetDateTimeOffset(0));

        Assert.Multiple(() =>
        {
            Assert.That(offsets[0].ToUnixTimeSeconds(), Is.EqualTo(SecondOccurrence));
            Assert.That(offsets[0].Offset, Is.EqualTo(TimeSpan.FromHours(-5)));
            Assert.That(offsets[1].ToUnixTimeSeconds(), Is.EqualTo(FirstOccurrence));
            Assert.That(offsets[1].Offset, Is.EqualTo(TimeSpan.FromHours(-4)));
            Assert.That(offsets[2].ToUnixTimeSeconds(), Is.EqualTo(1752597000));
            Assert.That(offsets[2].Offset, Is.EqualTo(TimeSpan.FromHours(-4)));
        });
    }

    /// <summary>
    /// A NULL cell decodes nothing, so the instant kept from an earlier row must not be reported for it:
    /// reading a NULL must throw exactly as it did before, not hand back the previous row's offset.
    /// </summary>
    [Test]
    public async Task ReadDateTimeOffset_FromNullAfterValue_DoesNotReportTheEarlierRowInstant()
    {
        using var reader = (ClickHouseDataReader)await connection.ExecuteReaderAsync($@"
            SELECT CAST(toTimeZone(toDateTime({SecondOccurrence}, 'UTC'), 'America/New_York') AS Nullable(DateTime('America/New_York'))) AS dt
            UNION ALL
            SELECT CAST(NULL AS Nullable(DateTime('America/New_York'))) AS dt
            ORDER BY dt DESC");

        Assert.That(reader.Read(), Is.True);
        Assert.That(reader.GetDateTimeOffset(0).ToUnixTimeSeconds(), Is.EqualTo(SecondOccurrence));

        Assert.That(reader.Read(), Is.True);
        Assert.Multiple(() =>
        {
            Assert.That(reader.IsDBNull(0), Is.True);
            Assert.That(() => reader.GetDateTimeOffset(0), Throws.InstanceOf<InvalidCastException>());
        });
    }

    private static readonly string SecondOccurrenceNewYork = $"SELECT toTimeZone(toDateTime({SecondOccurrence}, 'UTC'), 'America/New_York')";

    // (query, the read-value converter for DateTime, expected result)
    private static IEnumerable<TestCaseData> ConverterCases()
    {
        // A Utc or Local value names one instant: GetDateTimeOffset returns that instant, as it did before the fix.
        yield return new TestCaseData(SecondOccurrenceNewYork, (Func<DateTime, DateTime>)(dt => DateTime.SpecifyKind(dt, DateTimeKind.Utc)),
                new DateTimeOffset(DateTime.SpecifyKind(AmbiguousWallClock, DateTimeKind.Utc)))
            .SetName("ReadDateTimeOffset_WithConverterToUtc_ReturnsTheConvertedInstant");
        yield return new TestCaseData(SecondOccurrenceNewYork, (Func<DateTime, DateTime>)(dt => DateTime.SpecifyKind(dt, DateTimeKind.Local)),
                new DateTimeOffset(DateTime.SpecifyKind(AmbiguousWallClock, DateTimeKind.Local)))
            .SetName("ReadDateTimeOffset_WithConverterToLocal_ReturnsTheConvertedInstant");
        // A converter that changes the wall clock: the converted wall clock is read in the column timezone, as before
        // the fix. 02:30 on the New York fall-back day is after the repeated hour, in EST.
        yield return new TestCaseData(SecondOccurrenceNewYork, (Func<DateTime, DateTime>)(dt => dt.AddHours(1)),
                new DateTimeOffset(2025, 11, 2, 2, 30, 0, TimeSpan.FromHours(-5)))
            .SetName("ReadDateTimeOffset_WithConverterChangingTheWallClock_ReturnsTheConvertedValue");
        // A converter that changes only Utc to Unspecified (DateTime equality ignores Kind): the Unspecified wall clock
        // is read in the column timezone, as before the fix. 2025-10-26 01:30:00Z decodes to Kind=Utc in Europe/London
        // (the second 01:30, GMT); as an Unspecified 01:30 the lenient resolution picks the first one, BST.
        yield return new TestCaseData(
                "SELECT toTimeZone(toDateTime('2025-10-26 01:30:00', 'UTC'), 'Europe/London')",
                (Func<DateTime, DateTime>)(dt => DateTime.SpecifyKind(dt, DateTimeKind.Unspecified)),
                new DateTimeOffset(2025, 10, 26, 1, 30, 0, TimeSpan.FromHours(1)))
            .SetName("ReadDateTimeOffset_WithConverterFromUtcToUnspecified_ReturnsTheConvertedValue");
        // Contrast case: a converter that leaves the value as decoded keeps the stored instant and its offset.
        yield return new TestCaseData(SecondOccurrenceNewYork, (Func<DateTime, DateTime>)(dt => DateTime.SpecifyKind(dt, DateTimeKind.Unspecified)),
                DateTimeOffset.FromUnixTimeSeconds(SecondOccurrence).ToOffset(TimeSpan.FromHours(-5)))
            .SetName("ReadDateTimeOffset_WithConverterKeepingUnspecified_ReturnsTheStoredInstant");
    }

    /// <summary>
    /// A read-value converter that changes the decoded value, or only its <see cref="DateTime.Kind"/>, gives the
    /// caller a different value, so GetDateTimeOffset must agree with that converted value and not report the
    /// stored instant behind it.
    /// </summary>
    [TestCaseSource(nameof(ConverterCases))]
    public async Task ReadDateTimeOffset_WithConverter_FollowsTheConvertedValue(string sql, Func<DateTime, DateTime> convert, DateTimeOffset expected)
    {
        var settings = new ClickHouseClientSettings(TestUtilities.GetTestClickHouseClientSettings())
        {
            ReadValueConverter = new DictionaryReadValueConverter().For(convert),
        };
        using var client = new ClickHouseClient(settings);
        using var reader = (ClickHouseDataReader)await client.ExecuteReaderAsync(sql);
        Assert.That(reader.Read(), Is.True);

        var dto = reader.GetDateTimeOffset(0);

        Assert.Multiple(() =>
        {
            Assert.That(dto.UtcDateTime, Is.EqualTo(expected.UtcDateTime), "instant");
            Assert.That(dto.Offset, Is.EqualTo(expected.Offset), "offset");
        });
    }

    /// <summary>
    /// Contrast case: a zone whose offset is zero at the read instant keeps returning a Kind=Utc
    /// wall clock with a zero offset (the London fall-back hour ends in GMT, not BST).
    /// </summary>
    [Test]
    public async Task ReadDateTimeOffset_FromZoneWithZeroOffsetAtInstant_IsUnchanged()
    {
        // 2025-10-26 01:30:00Z is the second occurrence of local 01:30 in Europe/London, at +00:00.
        using var reader = (ClickHouseDataReader)await connection.ExecuteReaderAsync(
            "SELECT toTimeZone(toDateTime('2025-10-26 01:30:00', 'UTC'), 'Europe/London')");
        Assert.That(reader.Read(), Is.True);

        var dateTime = reader.GetDateTime(0);
        var dto = reader.GetDateTimeOffset(0);

        Assert.Multiple(() =>
        {
            Assert.That(dateTime.Kind, Is.EqualTo(DateTimeKind.Utc), "zero offset yields Kind=Utc");
            Assert.That(dto.Offset, Is.EqualTo(TimeSpan.Zero), "GMT offset");
            Assert.That(dto.UtcDateTime, Is.EqualTo(new DateTime(2025, 10, 26, 1, 30, 0, DateTimeKind.Utc)));
        });
    }

    // (type string, whether the type decodes an absolute instant)
    private static IEnumerable<TestCaseData> InstantReportingTypes()
    {
        yield return new TestCaseData("DateTime('America/New_York')", true).SetName("CapturesInstant_DateTime");
        yield return new TestCaseData("DateTime64(3, 'America/New_York')", true).SetName("CapturesInstant_DateTime64");
        yield return new TestCaseData("Nullable(DateTime('America/New_York'))", true).SetName("CapturesInstant_NullableDateTime");
        yield return new TestCaseData("Date", false).SetName("CapturesInstant_Date");
        yield return new TestCaseData("Date32", false).SetName("CapturesInstant_Date32");
        yield return new TestCaseData("Nullable(Date)", false).SetName("CapturesInstant_NullableDate");
        yield return new TestCaseData("Int32", false).SetName("CapturesInstant_Int32");
    }

    /// <summary>
    /// A column decodes through the instant-capturing reader only when its type decodes an instant, so
    /// Date/Date32 columns — which encode a day number — keep the typed reader of their own type.
    /// </summary>
    [TestCaseSource(nameof(InstantReportingTypes))]
    public void CreateSlot_ForColumnOfType_CapturesInstantOnlyWhenOneIsDecoded(string typeString, bool expected)
    {
        var type = TypeConverter.ParseClickHouseType(typeString, TypeSettings.Default);

        var slot = ColumnSlotFactory.Create(type);

        var reader = slot switch
        {
            ValueSlot<DateTime> valueSlot => valueSlot.Reader,
            NullableSlot<DateTime> nullableSlot => nullableSlot.Reader,
            _ => null,
        };
        Assert.That(reader, expected ? Is.TypeOf<InstantCapturingReader>() : Is.Not.TypeOf<InstantCapturingReader>());
    }
}
