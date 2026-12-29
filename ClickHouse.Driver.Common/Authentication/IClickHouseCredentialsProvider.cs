using System.Threading;
using System.Threading.Tasks;

namespace ClickHouse.Driver;

/// <summary>
/// Gives the credentials that a client authenticates with. Use it for tokens that expire (refresh them in
/// <see cref="GetCredentialsAsync"/>) and for passwords that rotate.
/// </summary>
/// <remarks>
/// <para>
/// The client decides when to refresh: the provider only gets new credentials. The client reads the expiry of a
/// JWT from its <c>exp</c> claim (or takes <see cref="ClickHouseCredentials.ExpiresAt"/>), caches the credentials,
/// and calls the provider again up to one minute before they expire. Operations use the cached credentials
/// meanwhile. At most one call runs at a time. Credentials without a known expiry are not cached: the client calls
/// the provider when it needs them and no call runs. Operations that need credentials at the same time share one
/// call, so the provider gives the credentials of one identity for the whole client.
/// </para>
/// <para>
/// The server can also reject credentials before they expire, for example a revoked token. The next call then has
/// <see cref="ClickHouseCredentialsRefreshReason.Rejected"/>. In the HTTP client, the rejected request fails with the
/// server error and is not sent again. The native TCP client connects once more, because it has not sent a query yet.
/// </para>
/// <para>
/// An exception from the provider goes to the operation that waits for the credentials. When the client
/// refreshes cached credentials in the background, it logs a failure as a warning and uses the cached
/// credentials until they expire.
/// </para>
/// <para>
/// The client does not limit how long a call takes. It calls the provider on a thread-pool thread, so an
/// operation that waits for new credentials stops at its cancellation token (and, in the native TCP client,
/// at <c>DialTimeout</c>), also when the provider blocks; the call itself goes on. Give the provider its
/// own timeout.
/// </para>
/// </remarks>
public interface IClickHouseCredentialsProvider
{
    /// <summary>
    /// Gets new credentials for the client. The client calls this method only when it needs new credentials (see the
    /// remarks of <see cref="IClickHouseCredentialsProvider"/>).
    /// </summary>
    /// <param name="request">Why the client asks for credentials.</param>
    /// <param name="cancellationToken">
    /// Cancelled when the client is disposed. A caller that stops waiting does not cancel the call.
    /// </param>
    /// <returns>
    /// The credentials, or <see langword="null"/> to use the static credentials of the client settings.
    /// </returns>
    ValueTask<ClickHouseCredentials> GetCredentialsAsync(
        ClickHouseCredentialsRequest request,
        CancellationToken cancellationToken);
}
