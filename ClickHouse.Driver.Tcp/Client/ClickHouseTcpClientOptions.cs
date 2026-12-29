using System;
using System.Collections.Generic;
using System.Net.Security;
using ClickHouse.Driver.Compression;
using ClickHouse.Driver.Tcp.Protocol;
using Microsoft.Extensions.Logging;

namespace ClickHouse.Driver.Tcp;

/// <summary>
/// Client-level configuration for a <see cref="ClickHouseTcpClient"/>: the server endpoint, credentials, and
/// the connection-lifetime knobs. Values are init-only; build one directly, parse a connection string with
/// <see cref="FromConnectionString"/>, or derive a variant of an existing instance with a <c>with</c> expression.
/// </summary>
/// <remarks>
/// Being a record, two instances compare equal when every property does. <see cref="CustomSettings"/>,
/// <see cref="Compressor"/>, <see cref="LoggerFactory"/>, <see cref="ConfigureTls"/> and
/// <see cref="CredentialsProvider"/> are not compared by content: <see cref="ConfigureTls"/> is a delegate, compared
/// by method and target, and the others are interfaces with no value-equality contract, compared with their own
/// <see cref="object.Equals(object)"/> (by reference, unless the implementation overrides it). Two options that hold
/// equal-but-distinct dictionaries, distinct provider instances, or equivalent-but-distinct lambdas are <b>not</b>
/// equal. Do not use these options as a cache or pool key; use a purpose-built key type.
/// </remarks>
public sealed record ClickHouseTcpClientOptions
{
    internal const string DefaultHost = "localhost";
    internal const int DefaultPort = 9000;
    internal const int DefaultTlsPort = 9440;
    internal const string DefaultUsername = "default";
    internal const string DefaultDatabase = "default";
    internal const int DefaultMaxSendBufferBytes = Format.BlockWriter.DefaultFlushThresholdBytes;
    internal const int DefaultMinPoolSize = 0;
    internal const int DefaultMaxPoolSize = 20;
    internal const ClickHouseTcpPoolReusePolicy DefaultPoolReusePolicy = ClickHouseTcpPoolReusePolicy.Lifo;
    internal const int DefaultStatementMaxLength = 5;

    /// <summary>
    /// The <c>Compression</c> connection-string value used when the key is absent. LZ4 is what
    /// <c>clickhouse-client</c> uses on this protocol: the cheapest codec in CPU and the lightest on the
    /// server. Pass <c>Compression=none</c>, or a null <see cref="Compressor"/>, to turn it off.
    /// </summary>
    internal const string DefaultCompression = CompressionLz4;

    internal const string CompressionNone = "none";
    internal const string CompressionLz4 = "lz4";
    internal const string CompressionZstd = "zstd";
    internal static readonly TimeSpan DefaultDialTimeout = TimeSpan.FromSeconds(30);
    internal static readonly TimeSpan DefaultReadTimeout = TimeSpan.FromSeconds(300);
    internal static readonly TimeSpan DefaultPoolTimeout = TimeSpan.FromSeconds(30);
    internal static readonly TimeSpan DefaultMaxConnectionLifetime = TimeSpan.FromMinutes(30);
    internal static readonly TimeSpan DefaultIdleTimeout = TimeSpan.FromMinutes(5);

    /// <summary>The server host name or address. Defaults to <c>localhost</c>.</summary>
    public string Host { get; init; } = DefaultHost;

    /// <summary>
    /// The server's native-protocol port. Null, the default, derives the port from <see cref="UseTls"/>:
    /// <c>9440</c> for the secure native port, <c>9000</c> for the plaintext one. An explicit value is always
    /// used as given, so a server on a non-standard port needs no other change.
    /// </summary>
    public int? Port { get; init; }

    /// <summary>
    /// The port a connection actually dials: <see cref="Port"/> when set, otherwise derived from
    /// <see cref="UseTls"/>. Read this rather than <see cref="Port"/> to report or check the endpoint, which is
    /// null on a client that never named one.
    /// </summary>
    public int ResolvedPort => Port ?? (UseTls ? DefaultTlsPort : DefaultPort);

    /// <summary>The user to authenticate as. Defaults to <c>default</c>.</summary>
    public string Username { get; init; } = DefaultUsername;

    /// <summary>
    /// The password, sent to the server in plaintext during the handshake. Without <see cref="UseTls"/> the
    /// native-protocol transport is not encrypted, so the password (and all data) travels in the clear — over an
    /// untrusted network, enable TLS. Defaults to empty.
    /// </summary>
    public string Password { get; init; } = string.Empty;

    /// <summary>
    /// A JWT to authenticate with instead of <see cref="Username"/> and <see cref="Password"/>. Null or empty, the
    /// default, uses them. ClickHouse Cloud accepts JWT authentication; a self-managed server does not.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The handshake sends the token in plaintext, as it sends a password, so use <see cref="UseTls"/>. A
    /// connection authenticates once, when it opens. To give new connections a new token, use
    /// <see cref="CredentialsProvider"/>.
    /// </para>
    /// <para>
    /// <see cref="ToString"/> never shows it.
    /// </para>
    /// </remarks>
    public string BearerToken { get; init; }

    /// <summary>
    /// Gets the credentials for each new connection: a JWT, or a username and a password. Null, the default, uses
    /// <see cref="BearerToken"/>, else <see cref="Username"/> and <see cref="Password"/>. Cannot be set from a
    /// connection string.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The client gets credentials before it opens a connection. It reads the expiry of a JWT from its <c>exp</c>
    /// claim (or takes <see cref="ClickHouseCredentials.ExpiresAt"/>), caches the credentials, and calls the provider
    /// for new ones up to one minute before they expire. When the expiry is unknown, it calls the provider for each new
    /// connection; connections that it opens at the same time share one call. A provider that returns null selects <see cref="BearerToken"/>, else <see cref="Username"/> and
    /// <see cref="Password"/>.
    /// </para>
    /// <para>
    /// Each connection keeps the credentials it opened with. The pool does not hand out a connection whose
    /// credentials expire in 10 seconds or less. If the server rejects the credentials during the handshake (error
    /// 516, <c>AUTHENTICATION_FAILED</c>, or 194, <c>REQUIRED_PASSWORD</c>), the client calls the provider once
    /// more, with <see cref="ClickHouseCredentialsRefreshReason.Rejected"/>, and connects again. An operation that
    /// fails with one of these errors does not cause a refresh: its connection has already authenticated, so the
    /// error is about another login, for example in <c>remote()</c>.
    /// </para>
    /// <para>
    /// A session (<c>OpenSessionAsync</c>) keeps its connection, and so the credentials that it opened with: it is not
    /// closed when they expire. ClickHouse Cloud can remove the user of a JWT after the token expires, so keep a
    /// session shorter than the lifetime of its token.
    /// </para>
    /// <para>
    /// The wait for the provider counts against <see cref="DialTimeout"/>. A provider that throws fails the
    /// operation that needed the connection, with the provider's exception.
    /// </para>
    /// </remarks>
    public IClickHouseCredentialsProvider CredentialsProvider { get; init; }

    /// <summary>
    /// Whether to encrypt the transport with TLS, negotiated before the handshake. Defaults to false. The
    /// protocol bytes are identical either way, so this changes nothing above the transport — but the handshake
    /// carries <see cref="Password"/> in plaintext, so TLS is the only thing protecting credentials in transit.
    /// </summary>
    /// <remarks>
    /// The server must be listening for secure native connections (<c>tcp_port_secure</c>, conventionally 9440);
    /// TLS is not negotiated in-band, so pointing a TLS client at a plaintext port fails the TLS handshake rather
    /// than falling back. With <see cref="Port"/> left null the correct port is chosen for you.
    /// </remarks>
    public bool UseTls { get; init; }

    /// <summary>
    /// The host name to present as SNI and to match the server certificate against. Null, the default, uses
    /// <see cref="Host"/>. Set it when <see cref="Host"/> is an address or an internal alias that the certificate
    /// does not name.
    /// </summary>
    public string TlsServerName { get; init; }

    /// <summary>
    /// Whether to accept a server certificate that fails validation — an expired or self-signed certificate, or
    /// one naming another host. Defaults to false, and should stay false outside development.
    /// </summary>
    /// <remarks>
    /// This stops the client from making sure the peer is the server it asked for. An attacker who can intercept
    /// the connection can then present any certificate and read the handshake password. To trust a private
    /// certificate authority and keep that check, use <see cref="TlsCaCertificatePath"/>.
    /// </remarks>
    public bool TlsAllowInvalidCertificates { get; init; }

    /// <summary>
    /// Path to a PEM file of certificate authorities to validate the server against, instead of the host's trust
    /// store. Null, the default, uses the host's trust store. The file must contain at least one self-issued root;
    /// it may also contain intermediate certificates needed to build the server's chain. The host name is still
    /// matched either way.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Instead of, not as well as: the server must chain to one of these authorities, and a certificate the
    /// host's trust store would accept on its own is refused. That is the point of naming an authority — an
    /// additive check would still take a certificate mis-issued by any public authority.
    /// </para>
    /// <para>
    /// The file is read once, when the client is constructed, so a missing or malformed file fails there rather
    /// than on the first connection. Self-issued certificates are the trust anchors; other certificates in the
    /// file are available only to build a chain to one of those anchors. Cannot be combined with
    /// <see cref="TlsAllowInvalidCertificates"/>.
    /// </para>
    /// </remarks>
    public string TlsCaCertificatePath { get; init; }

    /// <summary>
    /// A hook to adjust the TLS client options before the handshake, applied last and so able to override
    /// everything the properties above set. Null, the default, leaves them as configured.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This is the escape hatch for anything the declarative properties do not cover — client certificates, a
    /// protocol-version floor, cipher suites, a bespoke validation callback. It runs once per connection.
    /// </para>
    /// <para>
    /// Because it runs last it can also weaken the transport, and in two ways that are easy to miss: replacing
    /// <c>RemoteCertificateValidationCallback</c> drops the check configured above, and clearing
    /// <c>TargetHost</c> stops the server name being matched at all while chain validation still appears to run.
    /// </para>
    /// <para>
    /// With <see cref="TlsCaCertificatePath"/> set, a <c>CertificateChainPolicy</c> is already in place, and the
    /// hook receives it and may edit it. In that case .NET ignores <c>CertificateRevocationCheckMode</c>; configure
    /// revocation through the policy's own <c>RevocationMode</c> property instead.
    /// </para>
    /// </remarks>
    public Action<SslClientAuthenticationOptions> ConfigureTls { get; init; }

    /// <summary>The default database for queries. Defaults to <c>default</c>.</summary>
    public string Database { get; init; } = DefaultDatabase;

    /// <summary>The keyed-quota resource key, or empty when the client uses no keyed quota.</summary>
    public string QuotaKey { get; init; } = string.Empty;

    /// <summary>
    /// Client-level settings applied to every query and insert (a per-query
    /// <see cref="ClickHouseTcpQueryOptions.Settings"/> value overrides the client-level one). Populated from
    /// the <c>set_&lt;name&gt;</c> keys of a connection string, or set directly. Null means none.
    /// </summary>
    public IReadOnlyDictionary<string, string> CustomSettings { get; init; }

    /// <summary>
    /// Whether to request the <c>JSON</c> and <c>Dynamic</c> wire formats supported by this client.
    /// Defaults to true.
    /// </summary>
    /// <remarks>
    /// The client sends <c>output_format_native_use_flattened_dynamic_and_json_serialization</c> and
    /// <c>output_format_native_write_json_as_string</c>. Disable this for readonly users that cannot modify
    /// settings. Without these settings, reading <c>JSON</c> or <c>Dynamic</c> may fail if the server uses an
    /// unsupported serialization. Values in <see cref="CustomSettings"/> override the injected settings.
    /// </remarks>
    public bool SendJsonAndDynamicSerializationSettings { get; init; } = true;

    /// <summary>
    /// The soft cap, in bytes, on the client's send buffer during an insert: while a wire block is written, the
    /// buffered bytes are flushed to the socket once they pass this, bounding peak memory for a large insert.
    /// Independent of the block-split target, so blocks stay their natural size and simply stream out within this
    /// cap. Defaults to 1 MiB.
    ///
    /// <para>
    /// The cap is checked after each column, so peak buffered bytes are the cap plus the column that crossed it,
    /// and a single column larger than the cap buffers in full. Raising it also raises what the send buffer keeps:
    /// it grows by doubling, and every size it passes through stays in the array pool.
    /// </para>
    /// </summary>
    public int MaxSendBufferBytes { get; init; } = DefaultMaxSendBufferBytes;

    /// <summary>
    /// The timeout for establishing a connection: the wait for <see cref="CredentialsProvider"/>, the socket connect,
    /// TLS, and the handshake. The same timeout also covers each further connect: after the server rejects the
    /// provider's credentials, and for credentials that expire within 10 seconds after the handshake. On expiry, the
    /// connect throws <see cref="ClickHouseTcpConnectionException"/> with a <see cref="TimeoutException"/> as the
    /// inner exception.
    /// Defaults to 30s.
    /// </summary>
    public TimeSpan DialTimeout { get; init; } = DefaultDialTimeout;

    /// <summary>
    /// Maximum time to wait for a transport read during an operation. On expiry, the operation throws
    /// <see cref="ClickHouseTcpConnectionException"/> with a <see cref="TimeoutException"/> as the inner exception,
    /// and discards the connection. Defaults to 300 seconds;
    /// <see cref="TimeSpan.Zero"/> disables this timeout.
    /// </summary>
    /// <remarks>
    /// The timer starts before each transport read and stops when that read completes. Total query duration
    /// and time spent processing a returned block are unrestricted by this timeout.
    /// Connection establishment, including the handshake, uses <see cref="DialTimeout"/>.
    /// </remarks>
    public TimeSpan ReadTimeout { get; init; } = DefaultReadTimeout;

    /// <summary>
    /// The number of connections the pool keeps open when it can, counting both idle and in-use ones. Defaults to 0.
    /// Neither <see cref="MaxConnectionLifetime"/> nor <see cref="IdleTimeout"/> respects this floor: an expired
    /// connection is retired whatever the count, and the floor is then restored by opening a fresh one. So a quiet
    /// pool rotates its connections rather than holding the same ones. That is what makes the floor useful, because a
    /// checkout refuses an expired connection: keeping one to meet the count would hold a socket that serves nobody.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The floor is maintained by the same sweep that closes expired connections. When the floor is positive, the
    /// first sweep runs immediately and starts filling the pool in the background; later gaps are filled within one
    /// sweep period. A burst that reaches the pool first still opens its own connections. Topping up never takes a
    /// slot from a waiting caller: it uses only capacity that is free at that moment, so a pool already at
    /// <see cref="MaxPoolSize"/> skips it.
    /// </para>
    /// <para>
    /// Because the rotation is what holds the floor, a pool carrying no traffic at all still reconnects: this many
    /// connections per <see cref="IdleTimeout"/>, indefinitely. At the defaults that is nothing, the floor being 0.
    /// Raising the floor while lowering <see cref="IdleTimeout"/> multiplies the two, so a floor of 10 against a
    /// 5-second idle limit is 10 connects, handshakes and authentications every 5 seconds from an application issuing
    /// no queries. Size the pair together.
    /// </para>
    /// </remarks>
    public int MinPoolSize { get; init; } = DefaultMinPoolSize;

    /// <summary>
    /// The hard cap on connections the pool opens, and so on operations that run at once, one connection carrying one
    /// query. Defaults to 20. Further callers queue for up to <see cref="PoolTimeout"/>.
    /// </summary>
    /// <remarks>
    /// Each connection running an insert buffers up to <see cref="MaxSendBufferBytes"/>, so the client's peak
    /// send-buffer memory is about that times this cap when every connection inserts at once.
    /// </remarks>
    public int MaxPoolSize { get; init; } = DefaultMaxPoolSize;

    /// <summary>
    /// How long an operation waits for a connection when <see cref="MaxPoolSize"/> are already in use, after
    /// which it throws a <see cref="TimeoutException"/>. Defaults to 30s. Waiters are not served in a
    /// guaranteed order.
    /// </summary>
    /// <remarks>
    /// This bounds the wait for a free slot only. Opening the connection that follows is bounded separately by
    /// <see cref="DialTimeout"/>, so a checkout can take up to the sum of the two.
    /// </remarks>
    public TimeSpan PoolTimeout { get; init; } = DefaultPoolTimeout;

    /// <summary>
    /// How long after it was opened a connection may still be handed out, after which the pool retires it.
    /// Defaults to 30 minutes; <see cref="TimeSpan.Zero"/> disables the limit and lets a connection live until
    /// it fails.
    /// </summary>
    /// <remarks>
    /// The age is read at checkout and at return, both of which fall between operations, so this never
    /// interrupts a running query: an operation longer than the limit carries its connection past it, and the
    /// connection is closed when it comes back rather than reused.
    /// </remarks>
    public TimeSpan MaxConnectionLifetime { get; init; } = DefaultMaxConnectionLifetime;

    /// <summary>
    /// How long a connection may sit unused before the pool retires it. Defaults to 5 minutes;
    /// <see cref="TimeSpan.Zero"/> keeps idle connections until they expire by age.
    /// </summary>
    /// <remarks>
    /// This releases sockets nobody is using, and it is also the client's defence against a connection killed while
    /// idle. A proxy or load balancer between client and server drops an idle connection on its own schedule, and
    /// such a drop can arrive without a FIN, in which case the transport still looks alive and the next operation over
    /// it stalls until TCP gives up. So a connection past this limit is not handed out, just as an over-age one is
    /// not. Set it below the shortest idle timeout on the path to the server.
    /// </remarks>
    public TimeSpan IdleTimeout { get; init; } = DefaultIdleTimeout;

    /// <summary>
    /// How often the pool looks for connections to retire and tops itself back up to <see cref="MinPoolSize"/>.
    /// Null, the default, derives the period from the limits in force. An explicit value is used as given.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The derived period is a quarter of the shorter of <see cref="MaxConnectionLifetime"/> and
    /// <see cref="IdleTimeout"/>, held between 1 and 30 seconds. The fraction keeps the delay in noticing an
    /// expiry proportional to the limit being enforced, which one fixed period cannot do for limits that range
    /// from seconds to hours. The lower bound stops a short limit making the sweep spin; the upper bound still
    /// releases idle sockets in good time when both limits are long. At the default limits the period is 30
    /// seconds.
    /// </para>
    /// <para>
    /// Set this only for a workload the derivation does not suit. The value is used unclamped, so a very short period
    /// costs a wake-up that often for as long as the client lives. It must be positive. When both limits are zero,
    /// there is no floor to hold and no <see cref="CredentialsProvider"/>, the pool schedules no sweep at all, whatever
    /// this says.
    /// </para>
    /// </remarks>
    public TimeSpan? SweepInterval { get; init; }

    /// <summary>Which idle connection the pool hands out next. Defaults to <see cref="ClickHouseTcpPoolReusePolicy.Lifo"/>.</summary>
    public ClickHouseTcpPoolReusePolicy PoolReusePolicy { get; init; } = DefaultPoolReusePolicy;

    /// <summary>
    /// The codec for blocks sent by this client, or null to disable compression in both directions. When enabled,
    /// the server chooses the response codec through <c>network_compression_method</c>; set it in
    /// <see cref="CustomSettings"/> or per query.
    /// </summary>
    public IClickHouseCompressor Compressor { get; init; } = ResolveCompressor(DefaultCompression);

    /// <summary>
    /// Where the client gets its loggers, or null to log nothing. Cannot be set from a connection string.
    /// </summary>
    /// <remarks>
    /// The client logs its own lifecycle — connects, handshakes, pool checkouts and retirements, operation
    /// outcomes — under the <c>ClickHouse.Driver.Tcp.*</c> categories, and formats nothing while the matching
    /// category and level are disabled. It does <b>not</b> log what the <i>server</i> reports: server log lines
    /// go to <see cref="ClickHouseTcpQueryCallbacks.OnLog"/>. Statement text on the Debug line is capped by
    /// <see cref="StatementMaxLength"/>, which by default allows only a stub.
    /// </remarks>
    public ILoggerFactory LoggerFactory { get; init; }

    /// <summary>
    /// Whether to put the statement text in the <c>db.query.text</c> span attribute. Defaults to false, because
    /// a statement can carry data a trace is not meant to hold.
    /// </summary>
    public bool IncludeSqlInActivityTags { get; init; }

    /// <summary>
    /// How much of the statement may leave the client as telemetry, in characters; longer text is truncated.
    /// Defaults to 5, a stub rather than a statement, so recording query text has to be asked for.
    /// </summary>
    /// <remarks>
    /// It caps both channels — the <c>db.query.text</c> span attribute and the <c>Debug</c> log line — so raise
    /// it to record statements, and set it to zero or less to keep them out even where
    /// <see cref="IncludeSqlInActivityTags"/> is on.
    /// </remarks>
    public int StatementMaxLength { get; init; } = DefaultStatementMaxLength;

    /// <summary>
    /// The statement text as telemetry may carry it: truncated to <see cref="StatementMaxLength"/>, or empty
    /// when that allows none.
    /// </summary>
    /// <param name="sql">The statement.</param>
    /// <returns>The text to report, possibly empty, never null.</returns>
    internal string StatementForTelemetry(string sql)
    {
        if (sql is null || StatementMaxLength <= 0)
        {
            return string.Empty;
        }

        return sql.Length <= StatementMaxLength ? sql : sql[..StatementMaxLength];
    }

    /// <summary>
    /// These options with <see cref="CustomSettings"/> replaced by a private snapshot, or this instance when there
    /// are none to copy. A client holds its options for its lifetime and merges the settings on every operation, so
    /// it must own them: keeping the caller's dictionary would let a later mutation of it fault or partially apply
    /// mid-merge. Every other property is init-only and so cannot change after construction.
    /// </summary>
    /// <remarks>
    /// The <c>with</c> expression carries every other property across, so a property added later needs no change
    /// here. Keep it that way: a hand-written copy is what silently drops a new property.
    /// </remarks>
    internal ClickHouseTcpClientOptions WithOwnedCustomSettings()
        => CustomSettings is null
            ? this
            : this with { CustomSettings = new Dictionary<string, string>(CustomSettings, StringComparer.Ordinal) };

    /// <summary>Parses a ClickHouse native-protocol connection string into options.</summary>
    /// <param name="connectionString">The connection string (keys such as <c>Host</c>, <c>Port</c>, <c>Username</c>, <c>set_&lt;name&gt;</c>).</param>
    /// <returns>The parsed options.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="connectionString"/> is null.</exception>
    public static ClickHouseTcpClientOptions FromConnectionString(string connectionString)
    {
        ArgumentNullException.ThrowIfNull(connectionString);
        return new ClickHouseTcpConnectionStringBuilder(connectionString).ToOptions();
    }

    /// <summary>
    /// Maps a <c>Compression</c> connection-string value to its codec. <c>none</c> yields
    /// <see langword="null"/>, meaning the query is not compressed at all.
    /// </summary>
    /// <param name="name">The codec name, case-insensitive. Null or empty means none.</param>
    /// <returns>The codec, or null for no compression.</returns>
    /// <exception cref="ArgumentException"><paramref name="name"/> names no known codec.</exception>
    internal static IClickHouseCompressor ResolveCompressor(string name) => name?.Trim().ToLowerInvariant() switch
    {
        null or "" or CompressionNone => null,
        CompressionLz4 => Lz4Compressor.Default,
        CompressionZstd => ZstdCompressor.Default,
        _ => throw new ArgumentException(
            $"Compression '{name}' is not a known codec; expected '{CompressionLz4}', '{CompressionZstd}' or '{CompressionNone}'.",
            nameof(name)),
    };

    /// <summary>Validates the options, throwing if any value is unusable. Runs at client construction.</summary>
    /// <exception cref="ArgumentException"><see cref="Host"/>, <see cref="Username"/>, or <see cref="Database"/> is null or empty.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><see cref="Port"/> is out of range, or a timeout / buffer size is not positive.</exception>
    internal void Validate()
    {
        // A codec that only implements the HTTP body path cannot frame a block. Refuse it here rather than
        // mid-query, where the Query packet has already promised the server compressed blocks.
        if (Compressor is not null)
        {
            try
            {
                _ = Compressor.MethodByte;
            }
            catch (NotSupportedException e)
            {
                throw new ArgumentException(
                    $"{Compressor.GetType().Name} does not support the native block path, so it cannot frame a block; use {nameof(Lz4Compressor)} or {nameof(ZstdCompressor)}.",
                    nameof(Compressor),
                    e);
            }
        }

        if (string.IsNullOrEmpty(Host))
        {
            throw new ArgumentException("Host must not be null or empty.", nameof(Host));
        }

        if (string.IsNullOrEmpty(Username))
        {
            throw new ArgumentException("Username must not be null or empty.", nameof(Username));
        }

        if (string.IsNullOrEmpty(Database))
        {
            throw new ArgumentException("Database must not be null or empty.", nameof(Database));
        }

        // Only when set. Null is not a value here but a request to derive the port, which cannot be out of range.
        if (Port is { } port && port is < 1 or > 65535)
        {
            throw new ArgumentOutOfRangeException(nameof(Port), port, "Port must be between 1 and 65535.");
        }

        if (TlsCaCertificatePath is not null && string.IsNullOrWhiteSpace(TlsCaCertificatePath))
        {
            throw new ArgumentException(
                $"{nameof(TlsCaCertificatePath)} must be null or a non-empty path.",
                nameof(TlsCaCertificatePath));
        }

        RequireTlsFor(!string.IsNullOrEmpty(TlsServerName), nameof(TlsServerName));
        RequireTlsFor(TlsAllowInvalidCertificates, nameof(TlsAllowInvalidCertificates));
        RequireTlsFor(TlsCaCertificatePath is not null, nameof(TlsCaCertificatePath));
        RequireTlsFor(ConfigureTls is not null, nameof(ConfigureTls));

        // Contradictory: with validation off no certificate is checked against anything, so the authority would
        // be read from disk and never consulted. Refusing beats a precedence rule nobody reads.
        if (TlsAllowInvalidCertificates && TlsCaCertificatePath is not null)
        {
            throw new ArgumentException(
                $"{nameof(TlsAllowInvalidCertificates)} and {nameof(TlsCaCertificatePath)} cannot both be set: with certificate validation off the authority is never consulted.",
                nameof(TlsCaCertificatePath));
        }

        RequireUsableTimeout(DialTimeout, nameof(DialTimeout));

        // Zero disables the read timeout.
        if (ReadTimeout < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(ReadTimeout), ReadTimeout, "ReadTimeout must not be negative; use TimeSpan.Zero to disable the timeout.");
        }

        if (ReadTimeout.TotalMilliseconds > int.MaxValue)
        {
            throw new ArgumentOutOfRangeException(nameof(ReadTimeout), ReadTimeout, $"ReadTimeout must not exceed {TimeSpan.FromMilliseconds(int.MaxValue)} (about 24.8 days).");
        }

        if (MaxSendBufferBytes <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxSendBufferBytes), MaxSendBufferBytes, "MaxSendBufferBytes must be positive.");
        }

        RequireUsableTimeout(PoolTimeout, nameof(PoolTimeout));

        if (MaxConnectionLifetime < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxConnectionLifetime), MaxConnectionLifetime, "MaxConnectionLifetime must not be negative; use TimeSpan.Zero to disable the limit.");
        }

        if (IdleTimeout < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(IdleTimeout), IdleTimeout, "IdleTimeout must not be negative; use TimeSpan.Zero to disable idle closing.");
        }

        // Only when set. Null is not a value here but a request to derive the period, which cannot be out of range.
        if (SweepInterval is { } sweepInterval)
        {
            RequireUsableTimeout(sweepInterval, nameof(SweepInterval));
        }

        if (MaxPoolSize < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxPoolSize), MaxPoolSize, "MaxPoolSize must be at least 1.");
        }

        if (MinPoolSize < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(MinPoolSize), MinPoolSize, "MinPoolSize must not be negative.");
        }

        if (MinPoolSize > MaxPoolSize)
        {
            throw new ArgumentOutOfRangeException(nameof(MinPoolSize), MinPoolSize, $"MinPoolSize must not exceed MaxPoolSize ({MaxPoolSize}).");
        }

        if (!Enum.IsDefined(PoolReusePolicy))
        {
            throw new ArgumentOutOfRangeException(nameof(PoolReusePolicy), PoolReusePolicy, "PoolReusePolicy is not a defined value.");
        }

        if (CustomSettings is not null)
        {
            foreach (KeyValuePair<string, string> setting in CustomSettings)
            {
                // An empty setting name would collide with the empty key that terminates the settings list on the
                // wire, silently truncating the rest; a null value cannot be written. Reject both up front.
                if (string.IsNullOrEmpty(setting.Key))
                {
                    throw new ArgumentException("A custom setting name must not be null or empty.", nameof(CustomSettings));
                }

                if (setting.Value is null)
                {
                    throw new ArgumentException($"Custom setting '{setting.Key}' has a null value; use an empty string for a flag-style setting.", nameof(CustomSettings));
                }
            }
        }
    }

    /// <summary>
    /// Rejects a TLS property configured on a client that does not use TLS. Such a property has no effect, and
    /// silently ignoring it would let a connection meant to be encrypted run in the clear — the exact mistake a
    /// forgotten <see cref="UseTls"/> makes, with a configured certificate authority as the evidence.
    /// </summary>
    /// <param name="isSet">Whether the property carries a value.</param>
    /// <param name="name">The property's name, for the exception.</param>
    private void RequireTlsFor(bool isSet, string name)
    {
        if (isSet && !UseTls)
        {
            throw new ArgumentException($"{name} is set but {nameof(UseTls)} is false, so the connection would not be encrypted. Set {nameof(UseTls)} to true, or remove {name}.", name);
        }
    }

    /// <summary>
    /// Rejects a timeout that cannot be armed. The timer APIs these feed (<c>CancelAfter</c>,
    /// <c>SemaphoreSlim.WaitAsync</c>) take a millisecond count as an <see cref="int"/>, so a span beyond about
    /// 24.85 days would throw from inside every operation instead of at construction.
    /// </summary>
    /// <param name="value">The configured timeout.</param>
    /// <param name="name">The option's name, for the exception.</param>
    private static void RequireUsableTimeout(TimeSpan value, string name)
    {
        if (value <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(name, value, $"{name} must be positive.");
        }

        if (value.TotalMilliseconds > int.MaxValue)
        {
            throw new ArgumentOutOfRangeException(name, value, $"{name} must not exceed {TimeSpan.FromMilliseconds(int.MaxValue)} (about 24.8 days).");
        }
    }

    /// <summary>
    /// Builds the handshake input for a connection from these options. The password or token is copied, not
    /// retained.
    /// </summary>
    /// <param name="credentials">
    /// The credentials from <see cref="CredentialsProvider"/>, or null for the static credentials:
    /// <see cref="BearerToken"/>, else <see cref="Username"/> and <see cref="Password"/>.
    /// </param>
    internal ClientHandshakeParameters ToHandshakeParameters(ClickHouseCredentials credentials = null)
    {
        (string username, string password) = credentials switch
        {
            { IsBearer: true } => (ClientHandshakeParameters.JwtAuthenticationMarker, credentials.BearerToken),
            not null => (credentials.Username, credentials.Password),
            null when !string.IsNullOrEmpty(BearerToken) => (ClientHandshakeParameters.JwtAuthenticationMarker, BearerToken),
            null => (Username, Password),
        };

        return new()
        {
            Username = username,
            Password = password ?? string.Empty,
            Database = string.IsNullOrEmpty(Database) ? DefaultDatabase : Database,
            QuotaKey = QuotaKey ?? string.Empty,
        };
    }

    /// <summary>
    /// The endpoint and user this client connects as. Never includes <see cref="Password"/> or
    /// <see cref="BearerToken"/>.
    /// </summary>
    /// <remarks>
    /// A record's generated <c>ToString</c> prints every property, which would put the plaintext password into any
    /// log line that formats these options. This override names the safe properties explicitly instead, so a secret
    /// added later is left out until someone chooses to include it. The port shown is the resolved one, which is
    /// what a connection dials.
    /// </remarks>
    public override string ToString()
        => $"{nameof(ClickHouseTcpClientOptions)} {{ Host = {Host}, Port = {ResolvedPort}, Username = {Username}, Database = {Database}, UseTls = {UseTls} }}";
}
