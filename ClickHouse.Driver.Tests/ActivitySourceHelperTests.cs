using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading.Tasks;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.Diagnostic;
using ClickHouse.Driver.Tests.Attributes;

namespace ClickHouse.Driver.Tests;

[TestFixture]
public class ActivitySourceHelperTests : AbstractConnectionTestFixture
{
    private const string DatabaseHeader = "X-ClickHouse-Database";

    private bool originalIncludeSql;
    private int originalStatementLength;

    [SetUp]
    public void SetUpDiagnosticsOptions()
    {
        originalIncludeSql = ClickHouseDiagnosticsOptions.IncludeSqlInActivityTags;
        originalStatementLength = ClickHouseDiagnosticsOptions.StatementMaxLength;
    }

    [TearDown]
    public void RestoreDiagnosticsOptions()
    {
        ClickHouseDiagnosticsOptions.IncludeSqlInActivityTags = originalIncludeSql;
        ClickHouseDiagnosticsOptions.StatementMaxLength = originalStatementLength;
    }

    [Test]
    public void ShouldCreateActivity()
    {
        using var listener = new ActivityListener
        {
            ShouldListenTo = s => true,
            SampleUsingParentId = (ref ActivityCreationOptions<string> activityOptions) => ActivitySamplingResult.AllData,
            Sample = (ref ActivityCreationOptions<ActivityContext> activityOptions) => ActivitySamplingResult.AllData
        };
        ActivitySource.AddActivityListener(listener);

        using var activity = client.StartActivity("TestActivity");
        ClassicAssert.NotNull(activity);
    }

    [Test]
    public void SetQuery_DoesNotAttachTag_WhenDisabled()
    {
        ClickHouseDiagnosticsOptions.IncludeSqlInActivityTags = false;

        using var activity = new Activity("test");
        activity.Start();
        activity.SetQuery("SELECT 1");

        ClassicAssert.IsNull(activity.GetTagItem("db.statement"));
        activity.Stop();
    }

    [Test]
    public void SetQuery_AttachesTruncatedSql_WhenEnabled()
    {
        ClickHouseDiagnosticsOptions.IncludeSqlInActivityTags = true;
        ClickHouseDiagnosticsOptions.StatementMaxLength = 5;

        using var activity = new Activity("test");
        activity.Start();
        activity.SetQuery("SELECT 12345");

        var tagValue = activity.GetTagItem("db.statement") as string;
        ClassicAssert.IsNotNull(tagValue);
        ClassicAssert.That(tagValue, Is.EqualTo("SELEC"));
        activity.Stop();
    }

    [TestCase("", null, "")]
    [TestCase("system", null, "system")]
    [TestCase("", "system", "system")]
    [TestCase("system", "default", "default")]
    [TestCase("system", "", "")]
    public async Task ExecuteScalarAsync_ConfiguredAndQueryOptionsDatabase_SetsDbNameToDatabaseSentWithRequest(
        string configuredDatabase, string queryDatabase, string expectedDbName)
    {
        using var queryClient = CreateClient(configuredDatabase);

        var spans = new List<Activity>();
        using var listener = ListenToDriverSpans(spans);

        await queryClient.ExecuteScalarAsync("SELECT 1", options: new QueryOptions { Database = queryDatabase });

        Assert.That(spans.Single().GetTagItem("db.name"), Is.EqualTo(expectedDbName));
    }

    [TestCase("default", "system", null, null, null)]
    [TestCase("default", null, "system", null, null)]
    [TestCase("default", null, null, "system", null)]
    [TestCase("default", null, null, null, "system")]
    [TestCase("default", "default", "system", null, null)]
    [TestCase("default", null, "default", null, "system")]
    [TestCase("default", null, null, null, " system ")]
    public Task ExecuteScalarAsync_DatabaseCustomSettingOrHeader_SetsDbNameToDatabaseServerSelects(
        string queryDatabase, string clientSetting, string querySetting, string clientHeader, string queryHeader) =>
        AssertDbNameIsSystemDatabaseAsync(queryDatabase, clientSetting, querySetting, clientHeader, queryHeader);

    // ClickHouse 26.3 does not ignore an empty header: it uses the user's default database.
    [Test]
    [IgnoreInVersion(26, 3)]
    public Task ExecuteScalarAsync_EmptyDatabaseHeader_SetsDbNameToUrlDatabase() =>
        AssertDbNameIsSystemDatabaseAsync("system", null, null, null, "");

    private static async Task AssertDbNameIsSystemDatabaseAsync(
        string queryDatabase, string clientSetting, string querySetting, string clientHeader, string queryHeader)
    {
        var customHeaders = new Dictionary<string, string>(TestUtilities.GetTestCustomHeaders());
        if (clientHeader != null)
            customHeaders[DatabaseHeader] = clientHeader;
        var settings = new ClickHouseClientSettings(TestUtilities.GetTestClickHouseClientSettings()) { CustomHeaders = customHeaders };
        settings.Database = "default";
        if (clientSetting != null)
            settings.CustomSettings["database"] = clientSetting;
        using var queryClient = new ClickHouseClient(settings);

        var options = new QueryOptions
        {
            Database = queryDatabase,
            CustomSettings = querySetting == null ? null : new Dictionary<string, object> { ["database"] = querySetting },
            CustomHeaders = queryHeader == null ? null : new Dictionary<string, string> { [DatabaseHeader] = queryHeader },
        };

        var spans = new List<Activity>();
        using var listener = ListenToDriverSpans(spans);

        var serverDatabase = await queryClient.ExecuteScalarAsync("SELECT currentDatabase()", options: options);

        Assert.That(serverDatabase, Is.EqualTo("system"));
        Assert.That(spans.Single().GetTagItem("db.name"), Is.EqualTo("system"));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task InsertBinaryAsync_WithInsertOptionsDatabaseOrHeader_SetsDbNameToInsertDatabaseOnEverySpan(bool useDatabaseHeader)
    {
        var table = CreateTableName();
        await client.ExecuteNonQueryAsync($"CREATE TABLE {table} (x UInt32) ENGINE = Memory");
        var bareTable = TestUtilities.BareTableName(table);
        using var insertClient = CreateClient("system");
        var options = useDatabaseHeader
            ? new InsertOptions { CustomHeaders = new Dictionary<string, string> { [DatabaseHeader] = TestUtilities.TestDatabase } }
            : new InsertOptions { Database = TestUtilities.TestDatabase };

        var spans = new List<Activity>();
        using var listener = ListenToDriverSpans(spans);

        await insertClient.InsertBinaryAsync(bareTable, ["x"], [[1u]], options);

        Assert.That(
            spans.Select(s => (s.OperationName, s.GetTagItem("db.name"))),
            Is.EqualTo(new[]
            {
                ("PostSqlQueryAsync", (object)TestUtilities.TestDatabase),
                ("PostStreamAsync", TestUtilities.TestDatabase),
            }));
    }

    [Test]
    public async Task ExecuteScalarAsync_AfterChangeDatabase_SetsDbNameToSelectedDatabase()
    {
        using var connectionClient = CreateClient(TestUtilities.TestDatabase);
        using var conn = connectionClient.CreateConnection();
        await conn.OpenAsync();
        conn.ChangeDatabase("system");
        using var command = conn.CreateCommand("SELECT currentDatabase()");

        var spans = new List<Activity>();
        using var listener = ListenToDriverSpans(spans);

        var serverDatabase = await command.ExecuteScalarAsync();

        Assert.That(serverDatabase, Is.EqualTo("system"));
        Assert.That(spans.Single().GetTagItem("db.name"), Is.EqualTo("system"));
    }

    private static ClickHouseClient CreateClient(string database)
    {
        var settings = TestUtilities.GetTestClickHouseClientSettings();
        settings.Database = database;
        return new ClickHouseClient(settings);
    }

    private static ActivityListener ListenToDriverSpans(List<Activity> spans)
    {
        var listener = new ActivityListener
        {
            ShouldListenTo = s => s.Name == ClickHouseDiagnosticsOptions.ActivitySourceName,
            SampleUsingParentId = (ref ActivityCreationOptions<string> _) => ActivitySamplingResult.AllDataAndRecorded,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = a =>
            {
                lock (spans)
                    spans.Add(a);
            },
        };
        ActivitySource.AddActivityListener(listener);
        return listener;
    }
}
