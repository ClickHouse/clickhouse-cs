using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Text;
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
    /// The connect timeout for the first contact with a Cloud service. A service that has been idle wakes on the
    /// first connection, and the dial blocks until it runs, which can take longer than the default
    /// <see cref="ClickHouseTcpClientOptions.DialTimeout"/>. The ClickHouse docs give 1–2 minutes for a client that
    /// can be the first to reach an idle service.
    /// </summary>
    internal static readonly TimeSpan CloudWakeDialTimeout = TimeSpan.FromMinutes(2);

    /// <summary>How long a wait for a Cloud service that is waking tries again before it stops.</summary>
    internal static readonly TimeSpan CloudWakeLimit = TimeSpan.FromMinutes(3);

    private static readonly TimeSpan CloudWakeRetryDelay = TimeSpan.FromSeconds(1);

    /// <summary>Gives the options at least <see cref="CloudWakeDialTimeout"/> to connect.</summary>
    /// <param name="options">The options to connect with.</param>
    /// <returns>The options, with the longer connect timeout.</returns>
    internal static ClickHouseTcpClientOptions WithCloudWakeDialTimeout(ClickHouseTcpClientOptions options)
        => options.DialTimeout >= CloudWakeDialTimeout ? options : options with { DialTimeout = CloudWakeDialTimeout };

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
                Assert.That(
                    serverOptions.UseTls,
                    Is.True,
                    $"{ConnectionVariable} must set UseTls=true when {EnvironmentVariable}=cloud.");
                Assert.That(
                    serverOptions.TlsAllowInvalidCertificates,
                    Is.False,
                    $"{ConnectionVariable} must not set TlsAllowInvalidCertificates=true when {EnvironmentVariable}=cloud; " +
                    "the service certificate has to be validated.");
                Assert.That(
                    serverOptions.TlsCaCertificatePath,
                    Is.Null,
                    $"{ConnectionVariable} must not set TlsCaCertificatePath when {EnvironmentVariable}=cloud; " +
                    "the service certificate has to validate through the host's public trust store.");
            });

            await WaitForEveryReplicaAsync();
        }

        // One factory for the whole run, disposed last. It owns the TLS configuration, so a per-connection
        // factory would release the certificate authorities while later connections still need them.
        factory = new TcpConnectionFactory(serverOptions);
    }

    [OneTimeTearDown]
    public async Task StopAsync()
    {
        factory?.Dispose();

        if (container is not null)
        {
            await container.DisposeAsync();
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

    /// <summary>
    /// Waits until the Cloud service answers on every replica. A service that has been idle wakes on the first
    /// connection, and its other replicas can start after the one that answers. Until they run, a
    /// <c>clusterAllReplicas</c> read, which the <c>QueryLog</c> lookups use, fails: mostly with
    /// ALL_CONNECTION_TRIES_FAILED, sometimes with another network error.
    /// </summary>
    /// <remarks>
    /// The run fails here only when no connection to the service succeeds (see <see cref="ScalarWhileWakingAsync"/>).
    /// A server error of <c>SELECT 1</c> on a connected service, for example wrong credentials or an unknown
    /// database, does not change while the service runs, so it ends the wait at once. A replica that still fails at
    /// the limit also ends it. The tests then meet the error one by one, as they would with no wait.
    /// </remarks>
    private static async Task WaitForEveryReplicaAsync()
    {
        await using var client = new ClickHouseTcpClient(WithCloudWakeDialTimeout(serverOptions));
        using var limit = new CancellationTokenSource(CloudWakeLimit);
        var waited = Stopwatch.StartNew();
        try
        {
            await ScalarWhileWakingAsync(client, "SELECT 1", limit.Token);
        }
        catch (ClickHouseTcpServerException e)
        {
            TestContext.Progress.WriteLine(
                $"Cloud service: answered with an error after {waited.Elapsed.TotalSeconds:0} s; the tests start anyway. " +
                $"Error (code {e.RawCode}): {e.Message}");
            return;
        }

        Exception last = null;
        for (int attempt = 1; ; attempt++)
        {
            try
            {
                object replicas = await client.ExecuteScalarAsync(
                    "SELECT count() FROM clusterAllReplicas(default, system.one)",
                    cancellationToken: limit.Token);
                TestContext.Progress.WriteLine(
                    $"Cloud service: {replicas} replicas answered after {waited.Elapsed.TotalSeconds:0} s ({attempt} attempts).");
                return;
            }
            catch (Exception e) when (e is ClickHouseTcpServerException or ClickHouseTcpConnectionException)
            {
                // A replica that still starts.
                last = e;
            }
            catch (OperationCanceledException) when (limit.IsCancellationRequested)
            {
            }

            await Task.Delay(CloudWakeRetryDelay, limit.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            if (limit.IsCancellationRequested)
            {
                TestContext.Progress.WriteLine(
                    $"Cloud service: not every replica answered after {waited.Elapsed.TotalSeconds:0} s ({attempt} attempts); " +
                    $"the tests start anyway. Last error: {last?.Message ?? "none, the last attempt did not finish"}");
                return;
            }
        }
    }

    /// <summary>
    /// Runs a query on a Cloud service that can still be waking, and returns its first value. A connection error that
    /// a waking service gives (see <see cref="IsWaking"/>) is tried again until <paramref name="limit"/> is cancelled.
    /// Any other error reaches the caller.
    /// </summary>
    /// <param name="client">The client to run the query on.</param>
    /// <param name="sql">The query.</param>
    /// <param name="limit">Cancelled when the wait must stop.</param>
    /// <returns>The first value of the result.</returns>
    /// <exception cref="InvalidOperationException">No connection succeeded before <paramref name="limit"/> was cancelled.</exception>
    internal static async Task<object> ScalarWhileWakingAsync(ClickHouseTcpClient client, string sql, CancellationToken limit)
    {
        var waited = Stopwatch.StartNew();
        ClickHouseTcpConnectionException last = null;
        for (int attempt = 1; ; attempt++)
        {
            try
            {
                return await client.ExecuteScalarAsync(sql, cancellationToken: limit);
            }
            catch (ClickHouseTcpConnectionException e) when (IsWaking(e) || limit.IsCancellationRequested)
            {
                last = e;
            }
            catch (OperationCanceledException) when (limit.IsCancellationRequested)
            {
            }

            await Task.Delay(CloudWakeRetryDelay, limit).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            if (limit.IsCancellationRequested)
            {
                throw new InvalidOperationException(
                    $"No connection to the Cloud service after {waited.Elapsed.TotalSeconds:0} s ({attempt} attempts). " +
                    $"Last error: {last?.Message ?? "none, the first connection did not finish"}",
                    last);
            }
        }
    }

    /// <summary>Whether a connection error is one that a waking service gives.</summary>
    /// <param name="e">The error of an attempt.</param>
    /// <returns>
    /// True for a connection that failed or timed out. False for a rejected certificate and an unknown host, which do
    /// not go away while the service wakes.
    /// </returns>
    private static bool IsWaking(ClickHouseTcpConnectionException e)
        => e.InnerException is not (AuthenticationException or SocketException { SocketErrorCode: SocketError.HostNotFound });
}
