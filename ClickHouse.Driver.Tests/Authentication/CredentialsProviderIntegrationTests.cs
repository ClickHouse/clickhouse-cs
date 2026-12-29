using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.Tests.Attributes;
using ClickHouse.Driver.Tests.Utilities;
using ClickHouse.Driver.Utility;

namespace ClickHouse.Driver.Tests.Authentication;

/// <summary>
/// <see cref="ClickHouseClientSettings.CredentialsProvider"/> against a real server: a password that rotates,
/// the rejection codes of the server, and no resend after a rejection. The JWT flow needs ClickHouse Cloud: see
/// <c>BearerAuthenticationTests</c>.
/// </summary>
public class CredentialsProviderIntegrationTests : AbstractConnectionTestFixture
{
    [Test]
    public async Task ExecuteScalarAsync_PasswordRotatedOnServer_ThrowsOnceThenNextCallGetsPasswordFromProvider()
    {
        if (TestUtilities.TestEnvironment != TestEnv.LocalSingleNode)
        {
            Assert.Ignore("Requires local_single_node environment with access storage");
        }

        var userName = $"test_rotation_{Guid.NewGuid():N}"[..30];
        var oldPassword = $"Old_{Guid.NewGuid():N}";
        var newPassword = $"New_{Guid.NewGuid():N}";
        await client.ExecuteNonQueryAsync($"CREATE USER {userName} IDENTIFIED BY '{oldPassword}'");
        try
        {
            // A provider that keeps its own cache, as one in front of a secret store does: it reads the
            // store again only when the client says the server rejected the password.
            var store = oldPassword;
            var known = oldPassword;
            var reasons = new ConcurrentQueue<ClickHouseCredentialsRefreshReason>();
            var settings = new ClickHouseClientSettings(TestUtilities.GetConnectionStringBuilder())
            {
                CredentialsProvider = new FuncCredentialsProvider((request, _) =>
                {
                    reasons.Enqueue(request.Reason);
                    if (request.Reason == ClickHouseCredentialsRefreshReason.Rejected)
                    {
                        known = store;
                    }

                    return new ValueTask<ClickHouseCredentials>(ClickHouseCredentials.CreateBasic(userName, known));
                }),
            };
            using var rotatingClient = new ClickHouseClient(settings);

            var before = await rotatingClient.ExecuteScalarAsync("SELECT currentUser()");
            await client.ExecuteNonQueryAsync($"ALTER USER {userName} IDENTIFIED BY '{newPassword}'");
            store = newPassword;
            var rejection = Assert.ThrowsAsync<ClickHouseServerException>(() => rotatingClient.ExecuteScalarAsync("SELECT currentUser()"));
            var after = await rotatingClient.ExecuteScalarAsync("SELECT currentUser()");

            Assert.Multiple(() =>
            {
                Assert.That(before, Is.EqualTo(userName));
                Assert.That(rejection.ErrorCode, Is.EqualTo(516));
                Assert.That(after, Is.EqualTo(userName));
                Assert.That(reasons.ToArray(), Is.EqualTo(new[]
                {
                    ClickHouseCredentialsRefreshReason.Initial,
                    ClickHouseCredentialsRefreshReason.Expiring,
                    ClickHouseCredentialsRefreshReason.Rejected,
                }));
            });
        }
        finally
        {
            await client.ExecuteNonQueryAsync($"DROP USER IF EXISTS {userName}");
        }
    }

    [Test]
    public async Task ExecuteScalarAsync_WrongPasswordFromProvider_ThrowsAuthenticationFailedWithoutResend()
    {
        if (TestUtilities.TestEnvironment != TestEnv.LocalSingleNode)
        {
            Assert.Ignore("Requires local_single_node environment with access storage");
        }

        var userName = $"test_rotation_{Guid.NewGuid():N}"[..30];
        await client.ExecuteNonQueryAsync($"CREATE USER {userName} IDENTIFIED BY 'Right_{Guid.NewGuid():N}'");
        try
        {
            var calls = 0;
            var settings = new ClickHouseClientSettings(TestUtilities.GetConnectionStringBuilder())
            {
                CredentialsProvider = new FuncCredentialsProvider((_, _) =>
                {
                    calls++;
                    return new ValueTask<ClickHouseCredentials>(ClickHouseCredentials.CreateBasic(userName, "wrong"));
                }),
            };
            using var rotatingClient = new ClickHouseClient(settings);

            var ex = Assert.ThrowsAsync<ClickHouseServerException>(() => rotatingClient.ExecuteScalarAsync("SELECT 1"));

            // Credentials without an expiry are not cached: one provider call is one request.
            Assert.Multiple(() =>
            {
                Assert.That(ex.ErrorCode, Is.EqualTo(516));
                Assert.That(calls, Is.EqualTo(1));
            });
        }
        finally
        {
            await client.ExecuteNonQueryAsync($"DROP USER IF EXISTS {userName}");
        }
    }

    [Test]
    public async Task ExecuteScalarAsync_StalePasswordOfDefaultUser_Throws194AndNextCallAsksWithReasonRejected()
    {
        if (TestUtilities.TestEnvironment != TestEnv.LocalSingleNode)
        {
            Assert.Ignore("Requires local_single_node environment");
        }

        // The server answers wrong HTTP Basic credentials of the user default with 194 (REQUIRED_PASSWORD), not 516.
        var builder = TestUtilities.GetConnectionStringBuilder();
        var reasons = new ConcurrentQueue<ClickHouseCredentialsRefreshReason>();
        var settings = new ClickHouseClientSettings(builder)
        {
            CredentialsProvider = new FuncCredentialsProvider((request, _) =>
            {
                reasons.Enqueue(request.Reason);
                return new ValueTask<ClickHouseCredentials>(request.Reason == ClickHouseCredentialsRefreshReason.Rejected
                    ? ClickHouseCredentials.CreateBasic(builder.Username, builder.Password)
                    : ClickHouseCredentials.CreateBasic("default", $"Stale_{Guid.NewGuid():N}"));
            }),
        };
        using var rotatingClient = new ClickHouseClient(settings);

        var ex = Assert.ThrowsAsync<ClickHouseServerException>(() => rotatingClient.ExecuteScalarAsync("SELECT 1"));
        var after = await rotatingClient.ExecuteScalarAsync("SELECT currentUser()");

        Assert.Multiple(() =>
        {
            Assert.That(ex.ErrorCode, Is.EqualTo(194));
            Assert.That(after, Is.EqualTo(string.IsNullOrEmpty(builder.Username) ? "default" : builder.Username));
            Assert.That(reasons.ToArray(), Is.EqualTo(new[]
            {
                ClickHouseCredentialsRefreshReason.Initial,
                ClickHouseCredentialsRefreshReason.Rejected,
            }));
        });
    }

    [Test]
    public async Task ExecuteScalarAsync_RemoteServerRejectsTheLoginOfTheQuery_ThrowsAndKeepsTheCredentials()
    {
        if (TestUtilities.TestEnvironment != TestEnv.LocalSingleNode)
        {
            Assert.Ignore("Requires local_single_node environment: remote() connects to the native port of the server itself");
        }

        var builder = TestUtilities.GetConnectionStringBuilder();
        var reasons = new ConcurrentQueue<ClickHouseCredentialsRefreshReason>();
        var settings = new ClickHouseClientSettings(builder)
        {
            CredentialsProvider = new FuncCredentialsProvider((request, _) =>
            {
                reasons.Enqueue(request.Reason);
                return new ValueTask<ClickHouseCredentials>(ClickHouseCredentials.CreateBasic(builder.Username, builder.Password));
            }),
        };
        using var providerClient = new ClickHouseClient(settings);

        // prefer_localhost_replica = 0 makes remote() open a connection.
        var ex = Assert.ThrowsAsync<ClickHouseServerException>(() => providerClient.ExecuteScalarAsync(
            "SELECT dummy FROM remote('localhost', system.one, 'no_such_user', 'wrong') SETTINGS prefer_localhost_replica = 0"));
        await providerClient.ExecuteScalarAsync("SELECT 1");

        // The same code as for a rejected login of the request, but not a rejection: the next provider call has the
        // reason of credentials without an expiry, not Rejected.
        Assert.Multiple(() =>
        {
            Assert.That(ex.ErrorCode, Is.EqualTo(516));
            Assert.That(reasons.ToArray(), Is.EqualTo(new[]
            {
                ClickHouseCredentialsRefreshReason.Initial,
                ClickHouseCredentialsRefreshReason.Expiring,
            }));
        });
    }

    [Test]
    public async Task ExecuteNonQueryAsync_InsertFailsWith516AfterTheRowIsStored_SendsTheInsertOnceAndKeepsTheCredentials()
    {
        if (TestUtilities.TestEnvironment != TestEnv.LocalSingleNode)
        {
            Assert.Ignore("Requires local_single_node environment: remote() connects to the native port of the server itself");
        }

        // A materialized view that reads from remote() with wrong credentials fails the INSERT with 516 after the
        // source table has stored the row. prefer_localhost_replica = 0 makes remote() open a connection.
        var source = CreateTableName("source");
        var target = CreateTableName("target");
        var view = CreateTableName("view");
        await client.ExecuteNonQueryAsync($"CREATE TABLE {source} (x UInt32) ENGINE = MergeTree ORDER BY x");
        await client.ExecuteNonQueryAsync($"CREATE TABLE {target} (x UInt32) ENGINE = MergeTree ORDER BY x");
        await client.ExecuteNonQueryAsync(
            $"CREATE MATERIALIZED VIEW {view} TO {target} AS SELECT x FROM {source} " +
            "WHERE x IN (SELECT toUInt32(dummy) FROM remote('localhost', system.one, 'no_such_user', 'wrong'))");
        try
        {
            var builder = TestUtilities.GetConnectionStringBuilder();
            var reasons = new ConcurrentQueue<ClickHouseCredentialsRefreshReason>();
            var settings = new ClickHouseClientSettings(builder)
            {
                CredentialsProvider = new FuncCredentialsProvider((request, _) =>
                {
                    reasons.Enqueue(request.Reason);
                    return new ValueTask<ClickHouseCredentials>(ClickHouseCredentials.CreateBasic(builder.Username, builder.Password));
                }),
            };
            using var providerClient = new ClickHouseClient(settings);

            var ex = Assert.ThrowsAsync<ClickHouseServerException>(
                () => providerClient.ExecuteNonQueryAsync($"INSERT INTO {source} SETTINGS prefer_localhost_replica = 0 VALUES (1)"));
            var rows = await providerClient.ExecuteScalarAsync($"SELECT count() FROM {source}");

            // Credentials without an expiry are not cached: one provider call is one request, first the INSERT and then
            // the count. The second call has the reason of such credentials, not Rejected.
            Assert.Multiple(() =>
            {
                Assert.That(ex.ErrorCode, Is.EqualTo(516));
                Assert.That(rows, Is.EqualTo(1UL));
                Assert.That(reasons.ToArray(), Is.EqualTo(new[]
                {
                    ClickHouseCredentialsRefreshReason.Initial,
                    ClickHouseCredentialsRefreshReason.Expiring,
                }));
            });
        }
        finally
        {
            await client.ExecuteNonQueryAsync($"DROP VIEW IF EXISTS {view}");
        }
    }

    [Test]
    [FromVersion(25, 11)]
    public async Task ExecuteNonQueryAsync_InsertFailsWith516AfterProgressHeaders_ThrowsAndKeepsTheCredentials()
    {
        if (TestUtilities.TestEnvironment != TestEnv.LocalSingleNode)
        {
            Assert.Ignore("Requires local_single_node environment: remote() connects to the native port of the server itself");
        }

        // With progress headers, the server sends status 200 before the view fails, and the 516 of remote() comes in the
        // X-ClickHouse-Exception-Code header. The server accepted the credentials of the request before it sent status 200.
        var source = CreateTableName("source");
        var target = CreateTableName("target");
        var view = CreateTableName("view");
        await client.ExecuteNonQueryAsync($"CREATE TABLE {source} (x UInt32) ENGINE = MergeTree ORDER BY x");
        await client.ExecuteNonQueryAsync($"CREATE TABLE {target} (x UInt32) ENGINE = MergeTree ORDER BY x");
        await client.ExecuteNonQueryAsync(
            $"CREATE MATERIALIZED VIEW {view} TO {target} AS SELECT x FROM {source} " +
            "WHERE x IN (SELECT toUInt32(dummy) FROM remote('localhost', system.one, 'no_such_user', 'wrong'))");
        try
        {
            var builder = TestUtilities.GetConnectionStringBuilder();
            var reasons = new ConcurrentQueue<ClickHouseCredentialsRefreshReason>();
            var settings = new ClickHouseClientSettings(builder)
            {
                CredentialsProvider = new FuncCredentialsProvider((request, _) =>
                {
                    reasons.Enqueue(request.Reason);
                    return new ValueTask<ClickHouseCredentials>(ClickHouseCredentials.CreateBasic(builder.Username, builder.Password));
                }),
            };
            using var providerClient = new ClickHouseClient(settings);
            var progressHeaders = new QueryOptions
            {
                CustomSettings = new Dictionary<string, object>
                {
                    ["send_progress_in_http_headers"] = 1,
                    ["http_headers_progress_interval_ms"] = 0,
                    ["async_insert"] = 0,
                },
            };

            var ex = Assert.ThrowsAsync<ClickHouseServerException>(
                () => providerClient.ExecuteNonQueryAsync($"INSERT INTO {source} SETTINGS prefer_localhost_replica = 0 VALUES (1)", options: progressHeaders));
            await providerClient.ExecuteScalarAsync("SELECT 1");

            // Not a rejection: the next provider call has the reason of credentials without an expiry, not Rejected.
            Assert.Multiple(() =>
            {
                Assert.That(ex.ErrorCode, Is.EqualTo(516));
                Assert.That(reasons.ToArray(), Is.EqualTo(new[]
                {
                    ClickHouseCredentialsRefreshReason.Initial,
                    ClickHouseCredentialsRefreshReason.Expiring,
                }));
            });
        }
        finally
        {
            await client.ExecuteNonQueryAsync($"DROP VIEW IF EXISTS {view}");
        }
    }
}
