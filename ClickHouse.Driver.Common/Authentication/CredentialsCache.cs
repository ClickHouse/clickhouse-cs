using System;
using System.Threading;
using System.Threading.Tasks;

namespace ClickHouse.Driver.Authentication;

/// <summary>
/// The credentials of one client, from its <see cref="IClickHouseCredentialsProvider"/>. Both clients use
/// it: the HTTP client for each request, the native TCP client for each new connection.
/// </summary>
/// <remarks>
/// <para>
/// Credentials without a known expiry are not cached: a <see cref="GetAsync"/> that comes while no provider call runs
/// starts one. Callers that come while a call runs share its result, so the provider gives the credentials of one
/// identity for the whole client.
/// Credentials with a known expiry (<see cref="ClickHouseCredentials.EffectiveExpiresAt"/>) are cached.
/// They are <em>expired</em> from <see cref="ExpiredMargin"/> before the expiry: callers then wait for a
/// new value. They are <em>expiring</em> from the refresh window before the expiry (the smaller of
/// <see cref="MaxRefreshWindow"/> and half the lifetime): callers then get the cached value, and one
/// background refresh starts.
/// </para>
/// <para>
/// The expiry is the normal reason for a refresh. <see cref="Invalidate"/> covers credentials that stop working
/// earlier. An error code alone does not show that: a query also fails with
/// <see cref="AuthenticationFailedErrorCode"/> when another server rejects a login of the query, for example in
/// <c>remote()</c>. So a client calls it only for an error that the server sent instead of a login.
/// </para>
/// <para>
/// At most one provider call runs at a time, on a thread-pool thread. It gets a token that
/// <see cref="Dispose"/> cancels; the token of a caller cancels only the wait of that caller. Callers that wait for
/// a call when a rejection comes do not get its result, which can be the rejected credentials: they wait for the
/// next call, which has the reason <see cref="ClickHouseCredentialsRefreshReason.Rejected"/>.
/// </para>
/// </remarks>
internal sealed class CredentialsCache : IDisposable
{
    /// <summary>The server error code <c>AUTHENTICATION_FAILED</c>.</summary>
    internal const int AuthenticationFailedErrorCode = 516;

    /// <summary>
    /// The server error code <c>REQUIRED_PASSWORD</c>. The server sends it instead of
    /// <see cref="AuthenticationFailedErrorCode"/> when HTTP Basic credentials of the user <c>default</c>, or of an
    /// empty user name, are wrong.
    /// </summary>
    internal const int RequiredPasswordErrorCode = 194;

    internal static readonly TimeSpan ExpiredMargin = TimeSpan.FromSeconds(10);
    internal static readonly TimeSpan MaxRefreshWindow = TimeSpan.FromSeconds(60);
    internal static readonly TimeSpan FailedRefreshBackoff = TimeSpan.FromSeconds(5);

    private readonly IClickHouseCredentialsProvider provider;
    private readonly Action<Exception> onBackgroundRefreshFailed;
    private readonly Func<DateTimeOffset> utcNow;
    private readonly CancellationTokenSource disposal = new();
    private readonly object gate = new();

    // All the fields below are guarded by `gate`.
    private ClickHouseCredentials cached;
    private DateTimeOffset cachedAt;
    private Refresh refresh;
    private int rejections;
    private ClickHouseCredentialsRefreshReason nextReason = ClickHouseCredentialsRefreshReason.Initial;
    private DateTimeOffset noBackgroundRefreshBefore = DateTimeOffset.MinValue;
    private bool disposed;

    /// <param name="provider">The provider of the client.</param>
    /// <param name="onBackgroundRefreshFailed">
    /// Called when a background refresh fails; the cached credentials stay in use. The client logs a
    /// warning here. A failure that a caller waits for goes to that caller instead.
    /// </param>
    /// <param name="utcNow">The clock. Tests replace it.</param>
    internal CredentialsCache(
        IClickHouseCredentialsProvider provider,
        Action<Exception> onBackgroundRefreshFailed = null,
        Func<DateTimeOffset> utcNow = null)
    {
        ArgumentNullException.ThrowIfNull(provider);
        this.provider = provider;
        this.onBackgroundRefreshFailed = onBackgroundRefreshFailed;
        this.utcNow = utcNow ?? (static () => DateTimeOffset.UtcNow);
    }

    /// <summary>
    /// Returns <see langword="true"/> when the server fails a login with this error code:
    /// <see cref="AuthenticationFailedErrorCode"/> or <see cref="RequiredPasswordErrorCode"/>. A query can fail with
    /// the same codes after its own login succeeded, so the caller must also know that the login failed.
    /// </summary>
    internal static bool IsRejection(int errorCode)
        => errorCode is AuthenticationFailedErrorCode or RequiredPasswordErrorCode;

    /// <summary>
    /// Returns <see langword="true"/> when credentials with this effective expiry must no longer be used:
    /// the expiry is known, and it is <see cref="ExpiredMargin"/> away or less.
    /// </summary>
    internal static bool IsExpired(DateTimeOffset? effectiveExpiry, DateTimeOffset now)
        => effectiveExpiry.HasValue && now + ExpiredMargin >= effectiveExpiry.Value;

    /// <summary>
    /// Gets the credentials to use now. <see langword="null"/> means the provider returned
    /// <see langword="null"/>: use the static credentials of the client settings.
    /// </summary>
    /// <param name="cancellationToken">Cancels the wait of this caller only.</param>
    internal ValueTask<ClickHouseCredentials> GetAsync(CancellationToken cancellationToken)
    {
        ClickHouseCredentials usable = null;
        Task<ClickHouseCredentials> pending = null;
        Refresh started = null;

        lock (gate)
        {
            // ObjectDisposedException.ThrowIf is unavailable on net6.0 (a supported target), so throw manually.
#pragma warning disable CA1513
            if (disposed)
            {
                throw new ObjectDisposedException(GetType().FullName);
            }
#pragma warning restore CA1513

            var now = utcNow();
            if (cached is not null && !IsExpired(cached.EffectiveExpiresAt, now))
            {
                usable = cached;
                started = BeginRefreshIfExpiringLocked(now);
            }
            else
            {
                // A call that started before the last rejection can return the rejected credentials, so a
                // caller does not join it: a new call runs after it.
                if (refresh is null || refresh.StartedAtRejection != rejections)
                {
                    started = BeginRefreshLocked(background: false);
                }

                pending = refresh.Completion.Task;
            }
        }

        Run(started);

        if (usable is not null)
        {
            return new ValueTask<ClickHouseCredentials>(usable);
        }

        return new ValueTask<ClickHouseCredentials>(
            cancellationToken.CanBeCanceled ? pending.WaitAsync(cancellationToken) : pending);
    }

    /// <summary>
    /// Starts the background refresh when the cached credentials expire soon, without a use of the credentials.
    /// The native TCP client calls it when it reuses a connection: a pool that opens no connection does not call
    /// <see cref="GetAsync"/>.
    /// </summary>
    internal void RefreshIfExpiring()
    {
        Refresh started = null;
        lock (gate)
        {
            var now = utcNow();
            if (!disposed && cached is not null && !IsExpired(cached.EffectiveExpiresAt, now))
            {
                started = BeginRefreshIfExpiringLocked(now);
            }
        }

        Run(started);
    }

    /// <summary>
    /// Tells the cache that the server rejected <paramref name="rejected"/>, which <see cref="GetAsync"/>
    /// returned. The next provider call has the reason <see cref="ClickHouseCredentialsRefreshReason.Rejected"/>,
    /// and the cache drops <paramref name="rejected"/> if it holds them.
    /// </summary>
    /// <remarks>
    /// Many requests can fail at the same time, with the credentials of one or more provider calls. They cause one
    /// refresh. A rejection is ignored when the cache holds other credentials (another token or password), and
    /// when another rejection came after the provider call that returned <paramref name="rejected"/>: the refresh
    /// for that one covers it. Cached credentials with the same token or password are rejected too: a refresh
    /// stores a new copy also when the provider returns the same token again.
    /// </remarks>
    internal void Invalidate(ClickHouseCredentials rejected)
    {
        if (rejected is null)
        {
            return;
        }

        lock (gate)
        {
            var isReplaced = cached is not null && !ReferenceEquals(cached, rejected) && !cached.HasSameSecretAs(rejected);
            if (isReplaced || rejected.RejectionsAtFetch != rejections)
            {
                return;
            }

            cached = null;
            nextReason = ClickHouseCredentialsRefreshReason.Rejected;
            rejections++;
        }
    }

    /// <summary>
    /// Cancels a provider call that runs, and makes <see cref="GetAsync"/> throw
    /// <see cref="ObjectDisposedException"/>.
    /// </summary>
    public void Dispose()
    {
        lock (gate)
        {
            if (disposed)
            {
                return;
            }

            disposed = true;
            cached = null;
        }

        // Not disposed on purpose: a provider call that still runs may use the token.
        disposal.Cancel();
    }

    private static bool IsExpiring(DateTimeOffset expiry, DateTimeOffset fetchedAt, DateTimeOffset now)
    {
        var halfLifetime = TimeSpan.FromTicks(Math.Max(0, (expiry - fetchedAt).Ticks / 2));
        var window = halfLifetime < MaxRefreshWindow ? halfLifetime : MaxRefreshWindow;
        return now + window >= expiry;
    }

    private Refresh BeginRefreshIfExpiringLocked(DateTimeOffset now)
        => refresh is null && now >= noBackgroundRefreshBefore && IsExpiring(cached.EffectiveExpiresAt.Value, cachedAt, now)
            ? BeginRefreshLocked(background: true)
            : null;

    private Refresh BeginRefreshLocked(bool background)
    {
        var started = new Refresh(nextReason, rejections, background, previous: refresh?.ProviderCallEnded.Task);
        refresh = started;
        return started;
    }

    private void Run(Refresh started)
    {
        if (started is null)
        {
            return;
        }

        // Run the provider off the caller's thread. A provider that blocks before its first await must not
        // delay a request that has usable credentials, and must not keep a waiting caller from stopping at
        // its cancellation token (the HTTP client) or at DialTimeout (the TCP client). A thread-pool thread
        // also has no SynchronizationContext, so a provider that awaits without ConfigureAwait(false)
        // cannot deadlock a caller that blocks on the operation (the synchronous ADO.NET methods).
        _ = Task.Run(() => RunRefreshAsync(started), CancellationToken.None);
    }

    private async Task RunRefreshAsync(Refresh run)
    {
        if (run.Previous is not null)
        {
            // One provider call at a time: wait for the older call to return. Not for its waiters: they can wait
            // for this call.
            await run.Previous.ConfigureAwait(false);
        }

        ClickHouseCredentials credentials;
        try
        {
            credentials = await provider.GetCredentialsAsync(new ClickHouseCredentialsRequest(run.Reason), disposal.Token).ConfigureAwait(false);
            credentials = credentials?.ForCache(run.StartedAtRejection);
        }
        catch (Exception ex)
        {
            lock (gate)
            {
                if (ReferenceEquals(refresh, run))
                {
                    refresh = null;
                }

                if (run.Background)
                {
                    noBackgroundRefreshBefore = utcNow() + FailedRefreshBackoff;
                }
            }

            run.ProviderCallEnded.TrySetResult();

            run.Completion.TrySetException(ex);

            // The waiters can all have stopped waiting (a background refresh can have none). Read the
            // exception so that it does not reach TaskScheduler.UnobservedTaskException.
            _ = run.Completion.Task.Exception;
            if (run.Background && !disposal.IsCancellationRequested)
            {
                ReportBackgroundFailure(ex);
            }

            return;
        }

        Refresh next = null;
        Refresh joined = null;
        bool overtakenAfterDisposal = false;
        lock (gate)
        {
            if (ReferenceEquals(refresh, run))
            {
                refresh = null;
            }

            if (run.StartedAtRejection == rejections)
            {
                nextReason = ClickHouseCredentialsRefreshReason.Expiring;
                if (!disposed && credentials?.EffectiveExpiresAt is not null)
                {
                    cached = credentials;
                    cachedAt = utcNow();
                }
                else
                {
                    cached = null;
                }
            }
            else if (!disposed)
            {
                // A rejection came while this call ran, so the result can be the rejected credentials. Do not keep
                // it, and do not give it to the waiters of this call: they wait for the next call, which has the
                // reason Rejected. A call that started after the rejection can already run.
                if (refresh is null || refresh.StartedAtRejection != rejections)
                {
                    next = BeginRefreshLocked(background: false);
                }

                joined = refresh;
            }
            else
            {
                overtakenAfterDisposal = true;
            }
        }

        run.ProviderCallEnded.TrySetResult();
        if (overtakenAfterDisposal)
        {
            // The result can be the rejected credentials, and a disposed cache starts no next call.
            run.Completion.TrySetException(new ObjectDisposedException(GetType().FullName));
            _ = run.Completion.Task.Exception;
            return;
        }

        if (joined is null)
        {
            run.Completion.TrySetResult(credentials);
            return;
        }

        Run(next);
        CompleteWith(run.Completion, joined.Completion.Task);
    }

    // Gives the result of a later provider call to the waiters of an earlier one.
    private static void CompleteWith(TaskCompletionSource<ClickHouseCredentials> waiters, Task<ClickHouseCredentials> call)
        => call.ContinueWith(
            static (completed, state) =>
            {
                var target = (TaskCompletionSource<ClickHouseCredentials>)state;
                if (completed.IsFaulted)
                {
                    target.TrySetException(completed.Exception.InnerExceptions);

                    // As for the call itself: the waiters can all have stopped waiting.
                    _ = target.Task.Exception;
                }
                else if (completed.IsCanceled)
                {
                    target.TrySetCanceled();
                }
                else
                {
                    target.TrySetResult(completed.Result);
                }
            },
            waiters,
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

    private void ReportBackgroundFailure(Exception exception)
    {
        try
        {
            onBackgroundRefreshFailed?.Invoke(exception);
        }
#pragma warning disable CA1031 // Nothing waits for a background refresh: a failing logger must not fault it.
        catch (Exception)
#pragma warning restore CA1031
        {
        }
    }

    private sealed class Refresh
    {
        internal Refresh(ClickHouseCredentialsRefreshReason reason, int startedAtRejection, bool background, Task previous)
        {
            Reason = reason;
            StartedAtRejection = startedAtRejection;
            Background = background;
            Previous = previous;
        }

        // Waiters continue on their own threads, not inside RunRefreshAsync.
        internal TaskCompletionSource<ClickHouseCredentials> Completion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        // Set when the provider call returns or throws, before the waiters get a result. The next call waits for
        // it, and not for Completion: the waiters of this call can wait for that next call.
        internal TaskCompletionSource ProviderCallEnded { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal ClickHouseCredentialsRefreshReason Reason { get; }

        internal int StartedAtRejection { get; }

        internal bool Background { get; }

        internal Task Previous { get; }
    }
}
