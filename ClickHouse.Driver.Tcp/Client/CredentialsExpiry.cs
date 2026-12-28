using System;
using ClickHouse.Driver.Authentication;

namespace ClickHouse.Driver.Tcp.Client;

/// <summary>
/// When the credentials that a connection authenticated with expire. A connection has one only when its credentials
/// came from the client's <see cref="ClickHouseTcpClientOptions.CredentialsProvider"/> and their expiry is known.
/// </summary>
internal sealed class CredentialsExpiry
{
    private readonly CredentialsCache cache;
    private readonly DateTimeOffset expiresAt;

    /// <summary>Records the expiry of the credentials that a new connection authenticated with.</summary>
    /// <param name="cache">The cache of the client that opened the connection.</param>
    /// <param name="expiresAt">The time at which the credentials expire.</param>
    internal CredentialsExpiry(CredentialsCache cache, DateTimeOffset expiresAt)
    {
        this.cache = cache;
        this.expiresAt = expiresAt;
    }

    /// <summary>
    /// Whether the connection must no longer be handed out, because its credentials expire within
    /// <see cref="CredentialsCache.ExpiredMargin"/>.
    /// </summary>
    /// <param name="now">The current time.</param>
    /// <returns>True when the credentials have expired.</returns>
    internal bool IsExpired(DateTimeOffset now) => CredentialsCache.IsExpired(expiresAt, now);

    /// <summary>
    /// Starts to get new credentials in the background when these expire soon, so that the connection that replaces
    /// this one does not wait for the provider.
    /// </summary>
    /// <param name="now">The current time.</param>
    internal void RefreshIfExpiring(DateTimeOffset now)
    {
        // The refresh window is never longer than MaxRefreshWindow, so most checkouts do not take the lock of the cache.
        if (now + CredentialsCache.MaxRefreshWindow >= expiresAt)
        {
            cache.RefreshIfExpiring();
        }
    }
}
