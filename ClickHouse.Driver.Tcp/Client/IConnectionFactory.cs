using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using ClickHouse.Driver.Authentication;
using ClickHouse.Driver.Tcp.Diagnostic;
using ClickHouse.Driver.Tcp.Logging;
using ClickHouse.Driver.Tcp.Protocol;
using Microsoft.Extensions.Logging;

namespace ClickHouse.Driver.Tcp.Client;

/// <summary>
/// Opens connections for the pool: dial, handshake, and whatever else a connection needs before it can carry an
/// operation. A seam rather than a direct call so the pool's own behaviour — queueing, reuse, retirement — can
/// be exercised over connections that need no server.
/// </summary>
/// <remarks>
/// Disposable because a factory may hold resources for the client's whole life: the TLS certificate authorities,
/// and the cache of the credentials provider. The pool disposes it at the very end of its teardown, once no connection can
/// still be handshaking against them.
/// </remarks>
internal interface IConnectionFactory : IDisposable
{
    /// <summary>Opens a connection and returns it Ready. On failure nothing is left open.</summary>
    /// <param name="cancellationToken">A token to observe while connecting.</param>
    /// <returns>A connected, handshaken connection.</returns>
    ValueTask<ClickHouseTcpConnection> CreateAsync(CancellationToken cancellationToken);
}

/// <summary>
/// Opens real connections to the configured endpoint, bounding connect plus handshake with
/// <see cref="ClickHouseTcpClientOptions.DialTimeout"/>.
/// </summary>
/// <remarks>
/// With a <see cref="ClickHouseTcpClientOptions.CredentialsProvider"/>, the factory gets the credentials for each
/// connection from a <see cref="CredentialsCache"/> that it owns. If the server rejects them during the handshake
/// (<see cref="CredentialsCache.IsRejection"/>), it invalidates them, gets new ones, and connects once more. If the
/// server rejects the new ones too, it invalidates them as well and throws. When the credentials expire within
/// <see cref="CredentialsCache.ExpiredMargin"/> after the handshake, the pool would not reuse the connection: the factory
/// closes it, gets new credentials, and connects once more. <see cref="ClickHouseTcpClientOptions.DialTimeout"/> covers
/// every step.
/// </remarks>
internal sealed class TcpConnectionFactory : IConnectionFactory
{
    private readonly ClickHouseTcpClientOptions options;
    private readonly TlsParameters tls;
    private readonly ILogger logger;

    // Null without a CredentialsProvider.
    private readonly CredentialsCache credentials;

    /// <summary>
    /// Initializes the factory over the client's validated options, resolving the TLS configuration once. A
    /// certificate authority file is read here, so a missing or malformed one fails at client construction
    /// rather than on every connect.
    /// </summary>
    /// <param name="options">The endpoint, credentials, TLS configuration, and dial timeout to open connections with.</param>
    internal TcpConnectionFactory(ClickHouseTcpClientOptions options)
    {
        this.options = options;
        tls = BuildTlsParameters(options);
        logger = DiagnosticLogger.Create(options.LoggerFactory, ClickHouseTcpDiagnostics.ConnectionLogCategory);
        if (options.CredentialsProvider is not null)
        {
            credentials = new CredentialsCache(options.CredentialsProvider, ReportBackgroundRefreshFailure);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<ClickHouseTcpConnection> CreateAsync(CancellationToken cancellationToken)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        linked.CancelAfter(options.DialTimeout);

        // One span over the socket connect, the TLS negotiation and the handshake, which is what a slow first
        // operation is usually waiting on.
        using Activity activity = TcpActivity.StartConnect(options);
        long startedAt = Stopwatch.GetTimestamp();
        if (logger is not null)
        {
            ConnectionLog.Opening(logger, options.Host, options.ResolvedPort, options.Username, options.UseTls);
        }

        // True while the dial waits for the provider, so that a DialTimeout there names the provider.
        bool gettingCredentials = false;
        try
        {
            ClickHouseTcpConnection connection;
            if (credentials is null)
            {
                connection = await ConnectAsync(options.ToHandshakeParameters(), linked.Token).ConfigureAwait(false);
            }
            else
            {
                gettingCredentials = true;
                ClickHouseCredentials used = await credentials.GetAsync(linked.Token).ConfigureAwait(false);
                gettingCredentials = false;
                try
                {
                    connection = await ConnectOrInvalidateAsync(used, linked.Token).ConfigureAwait(false);
                }
                catch (ClickHouseTcpServerException e) when (used is not null && CredentialsCache.IsRejection(e.RawCode))
                {
                    // The handshake terminated the first connection. Connect once more with new credentials; a
                    // second rejection goes to the caller, and the next connect asks the provider again.
                    if (logger is not null)
                    {
                        ConnectionLog.CredentialsRejected(logger, options.Host, options.ResolvedPort);
                    }

                    gettingCredentials = true;
                    used = await credentials.GetAsync(linked.Token).ConfigureAwait(false);
                    gettingCredentials = false;
                    connection = await ConnectOrInvalidateAsync(used, linked.Token).ConfigureAwait(false);
                }

                if (used?.EffectiveExpiresAt is { } expiry && CredentialsCache.IsExpired(expiry, DateTimeOffset.UtcNow))
                {
                    // The credentials expire within ExpiredMargin: the pool would not reuse this connection, and the
                    // server can remove the user of a JWT after its expiry. Connect once more with new credentials.
                    // When the new credentials expire that soon too, that connection goes to the caller: the provider
                    // gave no better ones.
                    connection.Dispose();
                    gettingCredentials = true;
                    used = await credentials.GetAsync(linked.Token).ConfigureAwait(false);
                    gettingCredentials = false;
                    connection = await ConnectOrInvalidateAsync(used, linked.Token).ConfigureAwait(false);
                }

                if (used?.EffectiveExpiresAt is { } expiresAt)
                {
                    connection.CredentialsExpiry = new CredentialsExpiry(credentials, expiresAt);
                }
            }

            activity?.SetSuccess();
            if (logger is not null)
            {
                ServerHandshake server = connection.Server;
                ConnectionLog.Opened(
                    logger,
                    server.ServerName,
                    server.VersionMajor,
                    server.VersionMinor,
                    server.VersionPatch,
                    Stopwatch.GetElapsedTime(startedAt).TotalMilliseconds,
                    server.Negotiated.Version,
                    server.Revision,
                    server.Timezone);
            }

            return connection;
        }
        catch (Exception e) when (e is OperationCanceledException or ClickHouseTcpConnectionException
            && !cancellationToken.IsCancellationRequested && linked.IsCancellationRequested)
        {
            // The linked token, not the caller's, fired: DialTimeout elapsed. Report a timeout so a hung connect is
            // distinguishable from a caller cancellation. A connection exception counts too, because SslStream can
            // report cancellation as an IOException. The timeout covers the TLS handshake as well.
            var timeout = ConnectionFailure.Timeout(gettingCredentials
                ? $"Getting credentials from the CredentialsProvider to connect to {options.Host}:{options.ResolvedPort} timed out after {options.DialTimeout.TotalSeconds:0.###}s (DialTimeout)."
                : $"Connecting to {options.Host}:{options.ResolvedPort} timed out after {options.DialTimeout.TotalSeconds:0.###}s (DialTimeout).");
            ReportFailure(activity, startedAt, timeout);
            throw timeout;
        }
        catch (OperationCanceledException e) when (cancellationToken.IsCancellationRequested)
        {
            // The pool dials on its shutdown token, so a client being disposed cancels any top-up in flight.
            // That is disposal working, not a server that cannot be reached, and it is not worth a warning. A
            // cancellation that no token here asked for, such as a timeout inside the credentials provider, is a
            // failure and goes to the next catch.
            activity?.SetError(e);
            if (logger is not null)
            {
                ConnectionLog.OpenCancelled(logger, options.Host, options.ResolvedPort, Stopwatch.GetElapsedTime(startedAt).TotalMilliseconds);
            }

            throw;
        }
        catch (Exception e)
        {
            ReportFailure(activity, startedAt, e);
            throw;
        }
    }

    // Connects with credentials from the provider (null: the static ones). When the handshake rejects provider credentials,
    // it invalidates them, so that the next GetAsync asks the provider again instead of returning them once more.
    private async ValueTask<ClickHouseTcpConnection> ConnectOrInvalidateAsync(ClickHouseCredentials used, CancellationToken cancellationToken)
    {
        try
        {
            return await ConnectAsync(options.ToHandshakeParameters(used), cancellationToken).ConfigureAwait(false);
        }
        catch (ClickHouseTcpServerException e) when (used is not null && CredentialsCache.IsRejection(e.RawCode))
        {
            credentials.Invalidate(used);
            throw;
        }
    }

    private ValueTask<ClickHouseTcpConnection> ConnectAsync(ClientHandshakeParameters handshake, CancellationToken cancellationToken)
        => ClickHouseTcpConnection.ConnectAsync(
            options.Host, options.ResolvedPort, handshake, tls, cancellationToken, options.Compressor, options.ReadTimeout);

    private void ReportBackgroundRefreshFailure(Exception exception)
    {
        if (logger is not null)
        {
            ConnectionLog.BackgroundRefreshFailed(logger, exception);
        }
    }

    // Marks the connect span failed and logs it. A dial the pool started in the background has no caller to
    // report to, so without this line it fails invisibly.
    private void ReportFailure(Activity activity, long startedAt, Exception exception)
    {
        activity?.SetError(exception);
        if (logger is not null)
        {
            ConnectionLog.OpenFailed(logger, options.Host, options.ResolvedPort, Stopwatch.GetElapsedTime(startedAt).TotalMilliseconds, exception);
        }
    }

    /// <summary>
    /// Releases the TLS configuration this factory built, and with it the certificate authorities it loaded, and
    /// cancels a call to the credentials provider that still runs. Safe to call more than once.
    /// </summary>
    public void Dispose()
    {
        credentials?.Dispose();
        tls?.Dispose();
    }

    /// <summary>The TLS configuration these options describe, or null when the client connects in the clear.</summary>
    /// <param name="options">The client's validated options.</param>
    /// <returns>The parameters a connect uses to wrap its socket, or null.</returns>
    private static TlsParameters BuildTlsParameters(ClickHouseTcpClientOptions options)
        => options.UseTls
            ? new TlsParameters
            {
                // The certificate names the server, which is Host unless the caller says the certificate
                // names something else (an internal alias, or a Host given as an address).
                TargetHost = string.IsNullOrEmpty(options.TlsServerName) ? options.Host : options.TlsServerName,
                AllowInvalidCertificates = options.TlsAllowInvalidCertificates,
                CaCertificates = options.TlsCaCertificatePath is null
                    ? null
                    : TlsParameters.LoadCaCertificates(options.TlsCaCertificatePath),
                Configure = options.ConfigureTls,
            }
            : null;
}
