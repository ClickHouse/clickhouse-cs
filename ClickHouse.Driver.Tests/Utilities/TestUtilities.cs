using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using System.Net;
using System.Numerics;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.Versioning;
using System.Text;
using System.Threading.Tasks;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.Numerics;
using ClickHouse.Driver.Utility;
using System.Text.Json.Nodes;
using NUnit.Framework.Constraints;
using Testcontainers.ClickHouse;

namespace ClickHouse.Driver.Tests;

/// <summary>
/// Represents the test environment type.
/// </summary>
public enum TestEnv
{
    /// <summary>
    /// Local single-node ClickHouse instance with full capabilities (default).
    /// Typically a Docker-based setup with access storage enabled.
    /// </summary>
    LocalSingleNode,

    /// <summary>
    /// Local ClickHouse cluster.
    /// </summary>
    LocalCluster,

    /// <summary>
    /// ClickHouse Cloud.
    /// </summary>
    Cloud,

    /// <summary>
    /// Local quick-setup ClickHouse instance with limited capabilities.
    /// Uses "curl https://clickhouse.com/ | sh" style installation.
    /// Does not support user/role management (no access storage).
    /// </summary>
    LocalQuickSetup
}

public static class TestUtilities
{
    public static readonly Feature SupportedFeatures;
    public static readonly Version ServerVersion;

    /// <summary>
    /// Gets the test environment type.
    /// Set via CLICKHOUSE_TEST_ENVIRONMENT environment variable.
    /// Possible values: "local_single_node" (default), "local_cluster", "cloud", "local_quick_setup".
    /// </summary>
    public static readonly TestEnv TestEnvironment;

    static TestUtilities()
    {
        // Initialize test environment
        TestEnvironment = GetClickHouseTestEnvironment();

        var versionString = Environment.GetEnvironmentVariable("CLICKHOUSE_VERSION");
        if (string.IsNullOrEmpty(versionString) || versionString == "latest" || versionString == "head")
        {
            // If there's no version string in the env, get it from the server
            var conn = TestUtilities.GetTestClickHouseConnection();
            var reader = conn.ExecuteReaderAsync("SELECT version()").Result;
            reader.Read();
            versionString = reader.GetString(0);
        }

        try
        {
            ServerVersion = Version.Parse(versionString.Split(':').Last().Trim());
            SupportedFeatures = ClickHouseFeatureMap.GetFeatureFlags(ServerVersion);
        }
        catch
        {
            SupportedFeatures = Feature.All;
        }
    }

    /// <summary>
    /// The database that tests should create their tables in.
    /// </summary>
    public const string TestDatabase = "test";

    /// <summary>
    /// The <c>X-ClickHouse-Replica-Tag</c> value that every test client sends to a Cloud service.
    /// </summary>
    /// <remarks>
    /// The Cloud proxy can send each HTTP request to a different replica, also on one keep-alive
    /// connection. A temporary table exists only in its session on one replica, a <c>Memory</c> table
    /// keeps its rows on one replica, and a replica can read a <c>MergeTree</c> table before it has the
    /// parts that another replica inserted. With replica-aware routing, the proxy sends all requests
    /// with the same tag to the same replica while the number of replicas stays the same, so one tag
    /// for the whole run keeps these tests on one replica. See
    /// https://clickhouse.com/docs/products/cloud/features/infrastructure/replica-aware-routing.
    /// </remarks>
    private static readonly string CloudReplicaTag = $"clickhouse-cs-tests-{Guid.NewGuid():N}";

    /// <summary>
    /// The HTTP headers that every test client sends: on Cloud the replica tag (see
    /// <see cref="CloudReplicaTag"/>), else none. A test that makes its own
    /// <see cref="ClickHouseClientSettings"/> for a real server must set them as its
    /// <see cref="ClickHouseClientSettings.CustomHeaders"/>.
    /// </summary>
    public static IReadOnlyDictionary<string, string> GetTestCustomHeaders() =>
        TestEnvironment == TestEnv.Cloud
            ? new Dictionary<string, string> { ["X-ClickHouse-Replica-Tag"] = CloudReplicaTag }
            : new Dictionary<string, string>();

    /// <summary>
    /// Identifies which of the concurrently running net6.0/net8.0/net9.0/net10.0/net11.0 suites produced a
    /// name. Uniqueness itself comes from the random token in <see cref="CreateTableName"/>, not from
    /// this; the moniker is here so a table observed on the shared server can be attributed to a suite.
    /// </summary>
    private static readonly string TargetFrameworkMoniker = GetTargetFrameworkMoniker();

    /// <remarks>
    /// Reads the assembly's compiled-in target framework rather than <see cref="Environment.Version"/>,
    /// which reports the *runtime* version. Those differ under roll-forward — a net6.0 build runs on the
    /// .NET 10 runtime when 6.0 is absent — and every suite would then report the same major, so the
    /// moniker would point at the wrong one.
    /// </remarks>
    private static string GetTargetFrameworkMoniker()
    {
        // ".NETCoreApp,Version=v9.0" -> "net9"
        var frameworkName = typeof(TestUtilities).Assembly
            .GetCustomAttribute<TargetFrameworkAttribute>()?.FrameworkName;
        var major = frameworkName?.Split("Version=v").ElementAtOrDefault(1)?.Split('.').FirstOrDefault();

        return string.IsNullOrEmpty(major) ? "netunknown" : $"net{major}";
    }

    /// <summary>
    /// Strips everything that is not valid in an unquoted ClickHouse identifier. Note that this
    /// also removes the <c>.</c> separator, so it must be applied to a bare name rather than to
    /// an already database-qualified one.
    /// </summary>
    /// <remarks>
    /// Deliberately ASCII-only rather than <see cref="char.IsLetterOrDigit(char)"/>: that is
    /// Unicode-aware and would keep letters like <c>Ç</c>, which the server rejects in an unquoted
    /// identifier (<c>Code: 62, Unrecognized token</c>).
    /// </remarks>
    public static string SanitizeTableName(string input)
    {
        var builder = new StringBuilder(input?.Length ?? 0);
        foreach (var c in input ?? string.Empty)
        {
            if (c is (>= 'a' and <= 'z') or (>= 'A' and <= 'Z') or (>= '0' and <= '9') or '_')
                builder.Append(c);
        }

        return builder.ToString();
    }

    /// <summary>
    /// Builds a unique, database-qualified table name for a test.
    /// </summary>
    /// <remarks>
    /// Tests share a single ClickHouse server across concurrently executing target frameworks, so a
    /// fixed table name lets one test truncate, drop or read another test's data. Every name produced
    /// here carries the target framework moniker and a random token, which keeps parallel suites,
    /// repeated runs and parametrized test cases apart.
    /// </remarks>
    /// <param name="prefix">
    /// Readable part of the name, to make it possible to tell which test owns a table. Defaults to
    /// the calling member's name. Sanitized, so interpolating test-case values into it is safe.
    /// </param>
    /// <param name="database">
    /// Database to qualify the name with, <see cref="TestDatabase"/> by default. Pass <c>null</c>
    /// for an unqualified name, for the rare test that has to use the connection's own database.
    /// </param>
    /// <param name="testName">Do not pass explicitly; filled in by the compiler.</param>
    public static string CreateTableName(string prefix = null, string database = TestDatabase, [CallerMemberName] string testName = null)
    {
        var name = SanitizeTableName(prefix ?? testName);
        if (name.Length == 0)
            name = "table";

        // Keep names short enough to stay readable in server logs and error messages.
        if (name.Length > 80)
            name = name[..80];

        var token = Guid.NewGuid().ToString("N")[..12];
        var unique = $"{name}_{TargetFrameworkMoniker}_{token}";
        return database is null ? unique : $"{database}.{unique}";
    }

    /// <summary>
    /// Strips the database qualifier from a name produced by <see cref="CreateTableName"/>.
    /// </summary>
    /// <remarks>
    /// Needed in two situations. First, the server stores the unqualified name, so assertions against
    /// <c>system.tables</c>/<c>system.columns</c>/<c>DESCRIBE</c> have to compare against this.
    /// Second, an API whose database resolution is under test (<c>InsertOptions.Database</c>,
    /// <c>QueryOptions.Database</c>) must be given the bare name — a qualified one resolves the
    /// database by itself, making the override a no-op and the assertion vacuous.
    /// </remarks>
    public static string BareTableName(string qualifiedName)
    {
        var separator = qualifiedName?.IndexOf('.') ?? -1;
        return separator < 0 ? qualifiedName : qualifiedName[(separator + 1)..];
    }

    /// <summary>
    /// Equality assertion with special handling for certain object types
    /// </summary>
    /// <param name="expected"></param>
    /// <param name="result"></param>
    public static void AssertEqual(object expected, object result)
    {
        if (expected is JsonNode)
        {
            // Necessary because the ordering of the fields is not guaranteed to be the same
            Assert.That(result, Is.EqualTo(expected).Using<JsonObject, JsonObject>(JsonNode.DeepEquals));
        }
        else if (expected is ITuple expectedTuple && result is ITuple resultTuple)
        {
            // Handle Tuple vs ValueTuple comparison element-by-element via ITuple interface
            Assert.That(resultTuple.Length, Is.EqualTo(expectedTuple.Length), "Tuple length mismatch");
            for (int i = 0; i < expectedTuple.Length; i++)
                AssertEqual(expectedTuple[i], resultTuple[i]);
        }
        else
        {
            Assert.That(result, Is.EqualTo(expected).UsingPropertiesComparer());
        }
    }

    public static ClickHouseClientSettings GetTestClickHouseClientSettings(bool compression = true, bool session = false, bool customDecimals = true, string password = null, bool useFormDataParameters = false, JsonReadMode jsonReadMode = JsonReadMode.Binary, JsonWriteMode jsonWriteMode = JsonWriteMode.String, JsonNullPathMode jsonNullPathMode = JsonNullPathMode.Include)
    {
        var builder = GetConnectionStringBuilder();
        builder.Compression = compression;
        builder.UseSession = session;
        builder.UseCustomDecimals = customDecimals;
        builder.JsonReadMode = jsonReadMode;
        builder.JsonWriteMode = jsonWriteMode;
        builder.JsonNullPathMode = jsonNullPathMode;

        if (password is not null)
        {
            builder.Password = password;
        }
        builder["set_session_timeout"] = 1; // Expire sessions quickly after test
        builder["set_allow_experimental_geo_types"] = 1; // Allow support for geo types
        builder["set_flatten_nested"] = 0; // Nested should be a single column, see https://clickhouse.com/docs/reference/settings/session-settings/other#flatten_nested

        if (SupportedFeatures.HasFlag(Feature.Map))
        {
            builder["set_allow_experimental_map_type"] = 1;
        }
        if (SupportedFeatures.HasFlag(Feature.Variant))
        {
            builder["set_allow_experimental_variant_type"] = 1;
        }
        if (SupportedFeatures.HasFlag(Feature.Json))
        {
            builder["set_allow_experimental_json_type"] = 1;
        }
        if (SupportedFeatures.HasFlag(Feature.Dynamic))
        {
            builder["set_allow_experimental_dynamic_type"] = 1;
        }
        if (SupportedFeatures.HasFlag(Feature.Time))
        {
            builder["set_enable_time_time64_type"] = 1;
        }
        if (SupportedFeatures.HasFlag(Feature.Geometry))
        {
            // Revisit this if the Geometry type is updated to not require this setting in the future
            // it could cause problems by hiding other issues
            builder["set_allow_suspicious_variant_types"] = 1;
        }
        if (SupportedFeatures.HasFlag(Feature.QBit) && TestEnvironment != TestEnv.Cloud)
        {
            // Cloud doesn't want us changing this option
            builder["set_allow_experimental_qbit_type"] = 1;
        }

        return new ClickHouseClientSettings(builder)
        {
            UseFormDataParameters = useFormDataParameters,
            CustomHeaders = GetTestCustomHeaders(),
        };
    }

    public static ClickHouseClient GetTestClickHouseClient(bool compression = true, bool session = false, bool customDecimals = true, string password = null, bool useFormDataParameters = false, JsonReadMode jsonReadMode = JsonReadMode.Binary, JsonWriteMode jsonWriteMode = JsonWriteMode.String, JsonNullPathMode jsonNullPathMode = JsonNullPathMode.Include)
    {
        var settings = GetTestClickHouseClientSettings(compression, session, customDecimals, password, useFormDataParameters, jsonReadMode, jsonWriteMode, jsonNullPathMode);
        return new ClickHouseClient(settings);
    }

    /// <summary>
    /// Utility method to allow to redirect ClickHouse connections to different machine, in case of Windows development environment
    /// </summary>
    /// <returns></returns>
    public static ClickHouseConnection GetTestClickHouseConnection(bool compression = true, bool session = false, bool customDecimals = true, string password = null, bool useFormDataParameters = false, JsonReadMode jsonReadMode = JsonReadMode.Binary, JsonWriteMode jsonWriteMode = JsonWriteMode.String)
    {
        // Construct from settings so the connection owns its internal ClickHouseClient.
        // Using client.CreateConnection() would set ownsClient=false, leaking the client on dispose.
        var settings = GetTestClickHouseClientSettings(compression, session, customDecimals, password, useFormDataParameters, jsonReadMode, jsonWriteMode);
        var conn = new ClickHouseConnection(settings);
        conn.Open();
        return conn;
    }

    public static ClickHouseConnectionStringBuilder GetConnectionStringBuilder()
    {
        var envConnectionString = Environment.GetEnvironmentVariable("CLICKHOUSE_CONNECTION");
        if (!string.IsNullOrEmpty(envConnectionString))
            return new ClickHouseConnectionStringBuilder(envConnectionString);

        var container = _container.Value ??
            throw new InvalidOperationException(
                "Must set CLICKHOUSE_CONNECTION environment variable pointing at ClickHouse server, " +
                "or run with Docker available so Testcontainers can start a container automatically.");

        return new ClickHouseConnectionStringBuilder
        {
            Host = container.Hostname,
            Port = (ushort)container.GetMappedPublicPort(ClickHouseHttpPort),
            Username = ContainerUsername,
            Password = ContainerPassword,
        };
    }

    // Lazily starts a ClickHouse container when CLICKHOUSE_CONNECTION is not provided.
    // Must be lazy (not a [SetUpFixture]) because IApplyToTest attributes (FromVersion,
    // RequiredFeature) touch ServerVersion during test-building, before any OneTimeSetUp runs.
    internal const int ClickHouseHttpPort = 8123;
    private const string ContainerUsername = "default";
    private const string ContainerPassword = "clickhouse";

    private static readonly Lazy<ClickHouseContainer?> _container = new(StartContainerIfNeeded);

    public static ClickHouseContainer? TestContainer => _container.IsValueCreated ? _container.Value : null;

    private static ClickHouseContainer? StartContainerIfNeeded()
    {
        if (!string.IsNullOrEmpty(Environment.GetEnvironmentVariable("CLICKHOUSE_CONNECTION")))
            return null;

        if (GetClickHouseTestEnvironment() != TestEnv.LocalSingleNode)
            return null;

        var version = Environment.GetEnvironmentVariable("CLICKHOUSE_VERSION");
        var tag = string.IsNullOrEmpty(version) ? "latest" : version;

        var container = new ClickHouseBuilder()
            .WithImage($"clickhouse/clickhouse-server:{tag}")
            .WithUsername(ContainerUsername)
            .WithPassword(ContainerPassword)
            .WithEnvironment("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1")
            .Build();

        try
        {
            container.StartAsync().GetAwaiter().GetResult();
        }
        catch (Exception ex)
        {
            throw new InvalidOperationException(
                "Failed to start a ClickHouse container via Testcontainers. " +
                "Ensure Docker is installed and running, or set CLICKHOUSE_CONNECTION " +
                "to point at an existing ClickHouse instance.",
                ex);
        }

        return container;
    }

    /// <summary>
    /// Parses the CLICKHOUSE_TEST_ENVIRONMENT environment variable to determine the test environment.
    /// </summary>
    public static TestEnv GetClickHouseTestEnvironment()
    {
        var value = Environment.GetEnvironmentVariable("CLICKHOUSE_TEST_ENVIRONMENT");
        return value switch
        {
            "cloud" => TestEnv.Cloud,
            "local_cluster" => TestEnv.LocalCluster,
            "local_quick_setup" => TestEnv.LocalQuickSetup,
            "local_single_node" or null or "" => TestEnv.LocalSingleNode,
            _ => throw new InvalidOperationException(
                $"Unexpected CLICKHOUSE_TEST_ENVIRONMENT value: '{value}'. " +
                "Possible options: 'local_single_node', 'local_cluster', 'local_quick_setup', 'cloud'. " +
                "You can keep it unset to fall back to 'local_single_node'.")
        };
    }

    public static object[] GetEnsureSingleRow(this DbDataReader reader)
    {
        ClassicAssert.IsTrue(reader.HasRows, "Reader expected to have rows");
        ClassicAssert.IsTrue(reader.Read(), "Failed to read first row");

        var data = reader.GetFieldValues();

        // Read the extra row's values only once there is one. The argument to IsFalse is evaluated eagerly,
        // so inlining GetFieldValues() there read the row *after* Read() had returned false — which the
        // reader now rejects — and allocated a joined string of every column on every successful call just
        // to discard it.
        if (reader.Read())
            Assert.Fail("Unexpected extra row: " + string.Join(",", reader.GetFieldValues()));

        return data;
    }

    public static Type[] GetFieldTypes(this DbDataReader reader) => Enumerable.Range(0, reader.FieldCount).Select(reader.GetFieldType).ToArray();

    public static string[] GetFieldNames(this DbDataReader reader) => Enumerable.Range(0, reader.FieldCount).Select(reader.GetName).ToArray();

    public static object[] GetFieldValues(this DbDataReader reader) => Enumerable.Range(0, reader.FieldCount).Select(reader.GetValue).ToArray();

    public static void AssertHasFieldCount(this DbDataReader reader, int expectedCount) => Assert.That(reader.FieldCount, Is.EqualTo(expectedCount));
}
