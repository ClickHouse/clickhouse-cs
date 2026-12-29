using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using ClickHouse.Driver.Tcp.Client;
using ClickHouse.Driver.Tcp.Protocol;
using Testcontainers.ClickHouse;

namespace ClickHouse.Driver.Tcp.Tests.Integration;

/// <summary>
/// Provides the ClickHouse server the native-TCP integration tests run against. Three ways to point it, in
/// precedence order:
/// <list type="number">
/// <item><c>CLICKHOUSE_TCP_CONNECTION</c>, a whole native connection string. Every option reaches the tests
/// through it, TLS included, so a Cloud run needs no second code path.</item>
/// <item><c>CLICKHOUSE_TCP_HOST</c>, with <c>_PORT</c>, <c>_USER</c> and <c>_PASSWORD</c>, for a server already
/// running.</item>
/// <item>A Testcontainers container, pinned by <c>CLICKHOUSE_VERSION</c> to match the main test suite.</item>
/// </list>
/// <para>
/// Because it lives in the <c>Integration</c> namespace, the unit tests never pay for a container.
/// </para>
/// <para>
/// One thing to know when writing a test that will also run on Cloud: <c>ENGINE = Memory</c> data is
/// node-local, and a Cloud service has several replicas. Sequential operations on one client stay on one
/// connection, and so on one replica, because the pool hands back the connection it just took in. Two shapes
/// leave that guarantee and read an empty table on Cloud: a second connection opened to read what the first
/// wrote, and a connection that retires mid-test — a server error, an enumerator dropped mid-response — before
/// the table it wrote is read back. Use <c>MergeTree ORDER BY tuple()</c> for either, and read with
/// <c>select_sequential_consistency = 1</c>: a replica loads the parts that another replica inserted
/// asynchronously, so without the setting the read can miss them.
/// </para>
/// </summary>
[SetUpFixture]
public sealed class TcpServerFixture
{
    /// <summary>The connection string that supersedes both the host variables and the container.</summary>
    internal const string ConnectionVariable = "CLICKHOUSE_TCP_CONNECTION";

    /// <summary>Names the kind of server under test, matching the main suite's variable and values.</summary>
    internal const string EnvironmentVariable = "CLICKHOUSE_TEST_ENVIRONMENT";

    private const int NativePort = 9000;
    private const string ContainerUsername = "default";
    private const string ContainerPassword = "clickhouse";

    // Embedded Keeper, so that ON CLUSTER queries run on the container. The image already defines a cluster
    // named "default" with this server as its only replica.
    private const string KeeperConfig = """
        <clickhouse>
          <keeper_server>
            <tcp_port>9181</tcp_port>
            <server_id>1</server_id>
            <log_storage_path>/var/lib/clickhouse/coordination/log</log_storage_path>
            <snapshot_storage_path>/var/lib/clickhouse/coordination/snapshots</snapshot_storage_path>
            <raft_configuration>
              <server><id>1</id><hostname>localhost</hostname><port>9234</port></server>
            </raft_configuration>
          </keeper_server>
          <zookeeper>
            <node><host>localhost</host><port>9181</port></node>
          </zookeeper>
        </clickhouse>
        """;

    // The form of the table names that the tests build in their UniqueTableName() helpers: "tcp_", the area, "_", and
    // a Guid in the "N" format, as in "tcp_insert_test_" + Guid.NewGuid().ToString("N"). DropLeftoverTablesAsync
    // drops only a table with a name of this form.
    private static readonly Regex SuiteTableName = new(@"^tcp_[a-z0-9_]+_[0-9a-f]{32}\z", RegexOptions.CultureInvariant);

    // The longest that the cleanup of leftover tables can take, before the run and after it.
    private static readonly TimeSpan LeftoverCleanupTimeout = TimeSpan.FromMinutes(2);

    private static ClickHouseContainer container;
    private static TcpConnectionFactory factory;
    private static ClickHouseTcpClientOptions serverOptions;

    /// <summary>The server host the integration tests connect to.</summary>
    public static string Host => serverOptions.Host;

    /// <summary>The server's native-protocol port.</summary>
    public static int Port => serverOptions.ResolvedPort;

    /// <summary>The username the integration tests authenticate with.</summary>
    public static string Username => serverOptions.Username;

    /// <summary>The password the integration tests authenticate with.</summary>
    public static string Password => serverOptions.Password;

    /// <summary>
    /// Whether <c>ON CLUSTER</c> and <c>clusterAllReplicas</c> work against the cluster named <c>default</c>.
    /// True for Cloud and for the fixture's own container. False for a server named by
    /// <c>CLICKHOUSE_TCP_HOST</c>, which usually has no Keeper.
    /// </summary>
    internal static bool HasDefaultCluster => IsCloud || container is not null;

    /// <summary>Whether the server under test is a ClickHouse Cloud service.</summary>
    internal static bool IsCloud { get; } =
        string.Equals(Environment.GetEnvironmentVariable(EnvironmentVariable), "cloud", StringComparison.Ordinal);

    /// <summary>
    /// Settings a Cloud service will not let a query change. It answers such a query with "Setting ... should
    /// not be changed" instead of applying its own value, so a test that needs one cannot run there at all.
    /// </summary>
    private static readonly string[] CloudLockedSettings =
    [
        "allow_suspicious_low_cardinality_types",

        // Both names for the one setting: a test may set either, and the server reports the second.
        "enable_nullable_tuple_type",
        "allow_experimental_nullable_tuple_type",
    ];

    /// <summary>
    /// Ignores the calling test when it needs a setting Cloud locks. Keyed on the settings a test asks for
    /// rather than on a list of test names, so a new case carrying a locked setting is covered by writing it.
    /// </summary>
    /// <param name="settings">The settings the test applies, or null when it applies none.</param>
    internal static void SkipIfCloudLocksASetting(IReadOnlyDictionary<string, string> settings)
    {
        if (!IsCloud || settings is null)
        {
            return;
        }

        foreach (string locked in CloudLockedSettings)
        {
            if (settings.ContainsKey(locked))
            {
                Assert.Ignore($"ClickHouse Cloud does not allow a query to change {locked}.");
            }
        }
    }

    /// <summary>
    /// Checks the transport a Cloud run connects with: TLS, with the service certificate validated through the
    /// host's public trust store. Whatever connects on a Cloud run checks this first, so that nothing sends the
    /// password before the run is refused.
    /// </summary>
    /// <param name="options">The options the run would connect with.</param>
    /// <returns>One message for each check the options fail; empty when they pass.</returns>
    internal static List<string> CloudTransportProblems(ClickHouseTcpClientOptions options)
    {
        var problems = new List<string>();
        if (!options.UseTls)
        {
            problems.Add($"{ConnectionVariable} must set UseTls=true when {EnvironmentVariable}=cloud.");
        }

        if (options.TlsAllowInvalidCertificates)
        {
            problems.Add(
                $"{ConnectionVariable} must not set TlsAllowInvalidCertificates=true when {EnvironmentVariable}=cloud; " +
                "the service certificate has to be validated.");
        }

        if (options.TlsCaCertificatePath is not null)
        {
            problems.Add(
                $"{ConnectionVariable} must not set TlsCaCertificatePath when {EnvironmentVariable}=cloud; " +
                "the service certificate has to validate through the host's public trust store.");
        }

        return problems;
    }

    [OneTimeSetUp]
    public async Task StartAsync()
    {
        serverOptions = await ResolveServerAsync();

        if (IsCloud)
        {
            // A Cloud run reaches the service over the public internet, where the handshake carries the password
            // in the clear. Fail rather than connect: a suite that quietly ran without TLS would still pass, and
            // would prove nothing about the transport it is meant to cover.
            Assert.Multiple(() =>
            {
                foreach (string problem in CloudTransportProblems(serverOptions))
                {
                    Assert.Fail(problem);
                }
            });
        }

        // One factory for the whole run, disposed last. It owns the TLS configuration, so a per-connection
        // factory would release the certificate authorities while later connections still need them.
        factory = new TcpConnectionFactory(serverOptions);

        if (IsCloud)
        {
            await TryDropLeftoverTablesAsync("before the run");
        }
    }

    [OneTimeTearDown]
    public async Task StopAsync()
    {
        if (IsCloud && factory is not null)
        {
            await TryDropLeftoverTablesAsync("after the run");
        }

        factory?.Dispose();

        if (container is not null)
        {
            await container.DisposeAsync();
        }
    }

    /// <summary>
    /// Drops the tables of the suite that an earlier run left in the current database. A test drops its own
    /// tables in a <c>finally</c> block, but a connection that broke during the test cannot run that statement.
    /// On a Cloud service that every run shares, such a table stays until someone drops it. It then fails the
    /// HTTP suite: <c>GetSchema("Columns")</c> reads the columns of every table, and the HTTP client cannot parse
    /// a column type such as <c>IntervalDay</c>.
    /// </summary>
    /// <remarks>
    /// Only a name of the form <c>tcp_&lt;area&gt;_&lt;32 hex digits&gt;</c> is dropped. Call this only when no other
    /// run of the suite uses the server. The Cloud job has the concurrency group <c>tests-cloud-tcp</c>, so that
    /// one run at a time uses the Cloud service.
    /// </remarks>
    /// <param name="prefix">Only a table whose name starts with this text is dropped. The default covers the whole
    /// suite. A test of this method passes a prefix of its own, so that it does not drop the tables of other tests.</param>
    /// <param name="cancellationToken">A token to observe for cancellation.</param>
    /// <returns>The names of the tables that were dropped.</returns>
    /// <exception cref="AggregateException">Some tables could not be dropped. The others were dropped.</exception>
    internal static async Task<IReadOnlyList<string>> DropLeftoverTablesAsync(
        string prefix = "tcp_",
        CancellationToken cancellationToken = default)
    {
        await using var client = CreateClient();
        var options = new ClickHouseTcpQueryOptions
        {
            Parameters = new ClickHouseTcpParameterCollection { { "prefix", prefix } },
        };

        var leftovers = new List<string>();
        await foreach (object[] row in client.QueryAsync(
            "SELECT name FROM system.tables WHERE database = currentDatabase() AND startsWith(name, {prefix:String})",
            options,
            cancellationToken))
        {
            var name = (string)row[0];
            if (SuiteTableName.IsMatch(name))
            {
                leftovers.Add(name);
            }
        }

        var dropped = new List<string>();
        var failures = await DropEachAsync(client, leftovers, dropped, cancellationToken);
        if (failures.Count > 0)
        {
            throw new AggregateException(
                $"Could not drop {failures.Count} of {leftovers.Count} leftover tables: {string.Join(", ", failures.Select(failure => failure.Table))}.",
                failures.Select(failure => failure.Error));
        }

        return dropped;
    }

    /// <summary>
    /// Drops tables on a connection of its own, and does not throw when a DROP fails. Use it in the
    /// <c>finally</c> block of a test that has more than one table, or a connection that can break. A DROP on
    /// the test's own connection then fails, and it must neither skip the next table nor hide the result of the
    /// test. This method writes each failure to <c>TestContext.Progress</c>. On Cloud, the sweep of
    /// <see cref="DropLeftoverTablesAsync"/> drops the table later.
    /// </summary>
    /// <param name="tables">The names of the tables, without a database. A table that does not exist is skipped.</param>
    internal static async Task DropTablesAsync(params string[] tables)
    {
        await using var client = CreateClient();
        foreach ((string table, Exception error) in await DropEachAsync(client, tables, dropped: null, CancellationToken.None))
        {
            TestContext.Progress.WriteLine($"Could not drop the test table {table}: {error.Message}");
        }
    }

    /// <summary>Drops each table, also when the DROP of an earlier one fails.</summary>
    /// <param name="client">The client to drop with.</param>
    /// <param name="tables">The names of the tables.</param>
    /// <param name="dropped">Receives the name of each table that was dropped, or null when the caller does not need them.</param>
    /// <param name="cancellationToken">A token to observe for cancellation. It stops the work.</param>
    /// <returns>The tables whose DROP failed, with their exceptions.</returns>
    private static async Task<List<(string Table, Exception Error)>> DropEachAsync(
        ClickHouseTcpClient client,
        IEnumerable<string> tables,
        ICollection<string> dropped,
        CancellationToken cancellationToken)
    {
        var failures = new List<(string Table, Exception Error)>();
        foreach (string table in tables)
        {
            try
            {
                await client.ExecuteAsync($"DROP TABLE IF EXISTS `{table}`", cancellationToken: cancellationToken);
                dropped?.Add(table);
            }
            catch (Exception exception) when (exception is not OperationCanceledException)
            {
                failures.Add((table, exception));
            }
        }

        return failures;
    }

    /// <summary>
    /// Drops the leftover tables of an earlier run, and reports a failure instead of throwing it. A failed
    /// cleanup must not fail the whole run. When the service is down, the tests fail and show the real problem.
    /// The cleanup also stops after <see cref="LeftoverCleanupTimeout"/>, so that a service that does not answer
    /// cannot hold the run until its job limit.
    /// </summary>
    /// <param name="moment">Where the call stands in the run, for the report.</param>
    private static async Task TryDropLeftoverTablesAsync(string moment)
    {
        using var timeout = new CancellationTokenSource(LeftoverCleanupTimeout);
        try
        {
            IReadOnlyList<string> dropped = await DropLeftoverTablesAsync(cancellationToken: timeout.Token);
            if (dropped.Count > 0)
            {
                TestContext.Progress.WriteLine($"Dropped {dropped.Count} leftover test tables {moment}: {string.Join(", ", dropped)}");
            }
        }
        catch (OperationCanceledException) when (timeout.IsCancellationRequested)
        {
            TestContext.Progress.WriteLine($"Stopped dropping the leftover test tables {moment} after {LeftoverCleanupTimeout.TotalMinutes} minutes.");
        }
        catch (Exception exception)
        {
            TestContext.Progress.WriteLine($"Could not drop the leftover test tables {moment}: {exception.Message}");
        }
    }

    /// <summary>Opens a native-TCP connection to the test server, optionally overriding the credentials.</summary>
    /// <param name="cancellationToken">A token to observe for cancellation.</param>
    /// <param name="username">The username to authenticate with, or null for the fixture default.</param>
    /// <param name="password">The password to authenticate with, or null for the fixture default.</param>
    /// <returns>A connected, handshaken connection.</returns>
    internal static async ValueTask<ClickHouseTcpConnection> ConnectAsync(
        CancellationToken cancellationToken = default,
        string username = null,
        string password = null)
    {
        if (username is null && password is null)
        {
            return await factory.CreateAsync(cancellationToken);
        }

        // Its own factory: a factory resolves the TLS configuration from one set of options. Disposing it here
        // releases that configuration, which CreateAsync has finished the handshake with by the time it returns.
        using var scoped = new TcpConnectionFactory(Options(username, password));
        return await scoped.CreateAsync(cancellationToken);
    }

    /// <summary>Builds client options pointed at the test server, optionally overriding the credentials.</summary>
    /// <param name="username">The username to authenticate with, or null for the fixture default.</param>
    /// <param name="password">The password to authenticate with, or null for the fixture default.</param>
    /// <returns>Options for a <see cref="ClickHouseTcpClient"/> against the test server.</returns>
    internal static ClickHouseTcpClientOptions Options(string username = null, string password = null)
        => username is null && password is null
            ? serverOptions
            : serverOptions with
            {
                Username = username ?? serverOptions.Username,
                Password = password ?? serverOptions.Password,
            };

    /// <summary>Creates a client connected to the test server, optionally overriding the credentials.</summary>
    /// <param name="username">The username to authenticate with, or null for the fixture default.</param>
    /// <param name="password">The password to authenticate with, or null for the fixture default.</param>
    /// <returns>A client against the test server.</returns>
    internal static ClickHouseTcpClient CreateClient(string username = null, string password = null)
        => new(Options(username, password));

    /// <summary>The connection string that addresses the test server with the fixture credentials.</summary>
    internal static string ConnectionString
    {
        get
        {
            var builder = new ClickHouseTcpConnectionStringBuilder
            {
                Host = serverOptions.Host,
                Port = serverOptions.ResolvedPort,
                Username = serverOptions.Username,
                Password = serverOptions.Password,
                UseTls = serverOptions.UseTls,
            };

            // Carried only under TLS: Validate() refuses a Tls* key alongside UseTls=false, which is how a
            // plaintext run reads. All of them have to come across, or a run against a server whose certificate
            // needs a pinned authority would fail here and nowhere else.
            if (serverOptions.UseTls)
            {
                builder.TlsAllowInvalidCertificates = serverOptions.TlsAllowInvalidCertificates;

                if (serverOptions.TlsServerName is not null)
                {
                    builder.TlsServerName = serverOptions.TlsServerName;
                }

                if (serverOptions.TlsCaCertificatePath is not null)
                {
                    builder.TlsCaCertificatePath = serverOptions.TlsCaCertificatePath;
                }
            }

            return builder.ConnectionString;
        }
    }

    /// <summary>Works out which server to run against, starting a container only when nothing else points one out.</summary>
    /// <returns>The options the whole suite connects with.</returns>
    private static async Task<ClickHouseTcpClientOptions> ResolveServerAsync()
    {
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable);
        if (!string.IsNullOrEmpty(connectionString))
        {
            return ClickHouseTcpClientOptions.FromConnectionString(connectionString);
        }

        string hostOverride = Environment.GetEnvironmentVariable("CLICKHOUSE_TCP_HOST");
        if (!string.IsNullOrEmpty(hostOverride))
        {
            return new ClickHouseTcpClientOptions
            {
                Host = hostOverride,
                Port = int.TryParse(Environment.GetEnvironmentVariable("CLICKHOUSE_TCP_PORT"), out int overridePort) ? overridePort : NativePort,
                Username = Environment.GetEnvironmentVariable("CLICKHOUSE_TCP_USER") ?? ContainerUsername,
                Password = Environment.GetEnvironmentVariable("CLICKHOUSE_TCP_PASSWORD") ?? ContainerPassword,
            };
        }

        string version = Environment.GetEnvironmentVariable("CLICKHOUSE_VERSION");
        string tag = string.IsNullOrEmpty(version) ? "latest" : version;

        container = new ClickHouseBuilder($"clickhouse/clickhouse-server:{tag}")
            .WithUsername(ContainerUsername)
            .WithPassword(ContainerPassword)

            // Readonly-user tests require access-management privileges for fixture setup.
            .WithEnvironment("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1")
            .WithResourceMapping(Encoding.UTF8.GetBytes(KeeperConfig), "/etc/clickhouse-server/config.d/keeper.xml")
            .Build();

        await container.StartAsync();

        return new ClickHouseTcpClientOptions
        {
            Host = container.Hostname,
            Port = container.GetMappedPublicPort(NativePort),
            Username = ContainerUsername,
            Password = ContainerPassword,
        };
    }
}
