using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using ClickHouse.Driver.Authentication;
using ClickHouse.Driver.Tcp.Client;
using ClickHouse.Driver.Tcp.Diagnostic;
using ClickHouse.Driver.Tcp.Format;
using ClickHouse.Driver.Tcp.Protocol;
using ClickHouse.Driver.Tcp.Tests.Utilities;

namespace ClickHouse.Driver.Tcp.Tests.Client;

/// <summary>
/// <see cref="ClickHouseTcpClientOptions.CredentialsProvider"/> and <see cref="ClickHouseTcpClientOptions.BearerToken"/>
/// without a server: the factory against a socket server that only does the handshake, and the pool over connections
/// that carry credentials. JWT authentication needs ClickHouse Cloud; the password-rotation flow against a real server
/// is in <c>CredentialsProviderIntegrationTests</c>.
/// </summary>
[TestFixture]
public class CredentialsProviderTests
{
    private const int Hello = 0;
    private const int AuthenticationFailed = 516;
    private const int RequiredPassword = 194;
    private const string JwtMarker = " JWT AUTHENTICATION ";

    private static readonly CancellationToken None = CancellationToken.None;

    // Precedence: the provider, then BearerToken, then Username and Password.
    private static IEnumerable<TestCaseData> HelloCases()
    {
        yield return new TestCaseData("static-token", false, null, JwtMarker, "static-token")
            .SetName("CreateAsync_BearerTokenOption_SendsTheJwtMarkerAndTheToken");
        yield return new TestCaseData("static-token", true, ClickHouseCredentials.CreateBearer("provided-token"), JwtMarker, "provided-token")
            .SetName("CreateAsync_ProviderReturnsABearerToken_SendsTheJwtMarkerAndTheProvidersToken");
        yield return new TestCaseData("static-token", true, ClickHouseCredentials.CreateBasic("bob", "new"), "bob", "new")
            .SetName("CreateAsync_ProviderReturnsBasicCredentials_SendsThemInsteadOfTheOptions");
        yield return new TestCaseData(null, true, null, "alice", "password")
            .SetName("CreateAsync_ProviderReturnsNull_SendsTheStaticCredentials");
        yield return new TestCaseData("static-token", true, null, JwtMarker, "static-token")
            .SetName("CreateAsync_ProviderReturnsNullWithABearerTokenOption_SendsTheJwtMarkerAndTheStaticToken");
    }

    [TestCaseSource(nameof(HelloCases))]
    public async Task CreateAsync_Credentials_SendsTheExpectedHello(
        string bearerToken,
        bool withProvider,
        ClickHouseCredentials provided,
        string expectedUsername,
        string expectedPassword)
    {
        await using var server = new HandshakeServer(Hello);
        ClickHouseTcpClientOptions options = Options(server) with
        {
            Username = "alice",
            Password = "password",
            BearerToken = bearerToken,
            CredentialsProvider = withProvider ? new FuncCredentialsProvider((_, _) => new(provided)) : null,
        };
        using var factory = new TcpConnectionFactory(options);

        using ClickHouseTcpConnection connection = await factory.CreateAsync(None);

        Assert.Multiple(() =>
        {
            Assert.That(server.Hellos, Is.EqualTo(new[] { (expectedUsername, expectedPassword) }));
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
        });
    }

    // Only an expiry that the client can act on is kept: a new connection would send a static token again.
    [TestCase(true, true, TestName = "CreateAsync_ProviderReturnsAJwtWithAnExpClaim_KeepsTheExpiryOnTheConnection")]
    [TestCase(true, false, TestName = "CreateAsync_ProviderReturnsATokenWithoutAnExpiry_KeepsNoExpiry")]
    [TestCase(false, true, TestName = "CreateAsync_StaticJwtWithAnExpClaim_KeepsNoExpiry")]
    public async Task CreateAsync_TokenExpiry_IsKeptOnlyForTheProvidersCredentials(bool fromProvider, bool hasExpiry)
    {
        DateTimeOffset expiry = DateTimeOffset.FromUnixTimeSeconds(1900000000);
        string token = hasExpiry ? $"e30.{Convert.ToBase64String(Encoding.UTF8.GetBytes("{\"exp\":1900000000}")).TrimEnd('=')}.c2ln" : "opaque";
        await using var server = new HandshakeServer(Hello);
        ClickHouseTcpClientOptions options = Options(server) with
        {
            BearerToken = fromProvider ? null : token,
            CredentialsProvider = fromProvider ? new FuncCredentialsProvider((_, _) => new(ClickHouseCredentials.CreateBearer(token))) : null,
        };
        using var factory = new TcpConnectionFactory(options);

        using ClickHouseTcpConnection connection = await factory.CreateAsync(None);

        if (fromProvider && hasExpiry)
        {
            Assert.Multiple(() =>
            {
                Assert.That(connection.CredentialsExpiry.IsExpired(expiry - TimeSpan.FromSeconds(11)), Is.False);
                Assert.That(connection.CredentialsExpiry.IsExpired(expiry - TimeSpan.FromSeconds(10)), Is.True);
            });
        }
        else
        {
            Assert.That(connection.CredentialsExpiry, Is.Null);
        }
    }

    [TestCase(AuthenticationFailed, TestName = "CreateAsync_HandshakeRejectsTheProvidersCredentialsWith516_ConnectsOnceMoreWithNewCredentials")]
    [TestCase(RequiredPassword, TestName = "CreateAsync_HandshakeRejectsTheProvidersCredentialsWith194_ConnectsOnceMoreWithNewCredentials")]
    public async Task CreateAsync_HandshakeRejectsTheProvidersCredentials_ConnectsOnceMoreWithNewCredentials(int code)
    {
        await using var server = new HandshakeServer(code, Hello);
        var reasons = new ConcurrentQueue<ClickHouseCredentialsRefreshReason>();
        using var logs = new CapturingLoggerFactory();
        ClickHouseTcpClientOptions options = Options(server) with
        {
            LoggerFactory = logs,
            CredentialsProvider = new FuncCredentialsProvider((request, _) =>
            {
                reasons.Enqueue(request.Reason);
                return new(ClickHouseCredentials.CreateBearer($"token-{reasons.Count}"));
            }),
        };
        using var factory = new TcpConnectionFactory(options);

        using ClickHouseTcpConnection connection = await factory.CreateAsync(None);

        Assert.Multiple(() =>
        {
            Assert.That(server.Hellos, Is.EqualTo(new[] { (JwtMarker, "token-1"), (JwtMarker, "token-2") }));
            Assert.That(reasons, Is.EqualTo(new[] { ClickHouseCredentialsRefreshReason.Initial, ClickHouseCredentialsRefreshReason.Rejected }));
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
            Assert.That(logs.Logger(ClickHouseTcpDiagnostics.ConnectionLogCategory).WithEventId(2004), Has.Count.EqualTo(1));
        });
    }

    [TestCase(AuthenticationFailed, AuthenticationFailed, TestName = "CreateAsync_HandshakeRejectsTheNewCredentialsToo_ThrowsAfterOneMoreConnect")]
    [TestCase(RequiredPassword, RequiredPassword, TestName = "CreateAsync_HandshakeRejectsTheNewCredentialsTooWith194_ThrowsAfterOneMoreConnect")]
    public async Task CreateAsync_HandshakeRejectsTheNewCredentialsToo_ThrowsAfterOneMoreConnect(int first, int second)
    {
        await using var server = new HandshakeServer(first, second, Hello);
        int calls = 0;
        ClickHouseTcpClientOptions options = Options(server) with
        {
            CredentialsProvider = new FuncCredentialsProvider((_, _) =>
            {
                Interlocked.Increment(ref calls);
                return new(ClickHouseCredentials.CreateBearer("wrong"));
            }),
        };
        using var factory = new TcpConnectionFactory(options);

        var thrown = Assert.ThrowsAsync<ClickHouseTcpServerException>(async () => await factory.CreateAsync(None));

        Assert.Multiple(() =>
        {
            Assert.That(thrown.RawCode, Is.EqualTo(second));
            Assert.That(calls, Is.EqualTo(2));
            Assert.That(server.Hellos, Has.Count.EqualTo(2));
        });
    }

    // Credentials with a known expiry stay in the cache. After the second rejection the next connect must not send
    // them again.
    [TestCase(AuthenticationFailed, TestName = "CreateAsync_HandshakeRejectsTheNewCachedCredentialsToo_NextConnectGetsNewOnes")]
    [TestCase(RequiredPassword, TestName = "CreateAsync_HandshakeRejectsTheNewCachedCredentialsTooWith194_NextConnectGetsNewOnes")]
    public async Task CreateAsync_HandshakeRejectsTheNewCachedCredentialsToo_NextConnectGetsNewOnes(int second)
    {
        await using var server = new HandshakeServer(AuthenticationFailed, second, Hello);
        var reasons = new ConcurrentQueue<ClickHouseCredentialsRefreshReason>();
        ClickHouseTcpClientOptions options = Options(server) with
        {
            CredentialsProvider = new FuncCredentialsProvider((request, _) =>
            {
                reasons.Enqueue(request.Reason);
                return new(ClickHouseCredentials.CreateBearer($"token-{reasons.Count}", DateTimeOffset.UtcNow.AddHours(1)));
            }),
        };
        using var factory = new TcpConnectionFactory(options);

        Assert.ThrowsAsync<ClickHouseTcpServerException>(async () => await factory.CreateAsync(None));
        using ClickHouseTcpConnection connection = await factory.CreateAsync(None);

        Assert.Multiple(() =>
        {
            Assert.That(server.Hellos, Is.EqualTo(new[] { (JwtMarker, "token-1"), (JwtMarker, "token-2"), (JwtMarker, "token-3") }));
            Assert.That(reasons, Is.EqualTo(new[]
            {
                ClickHouseCredentialsRefreshReason.Initial,
                ClickHouseCredentialsRefreshReason.Rejected,
                ClickHouseCredentialsRefreshReason.Rejected,
            }));
        });
    }

    // The pool does not reuse a connection whose credentials expire within 10 seconds, so the factory does not give
    // out a new one: it connects once more with new credentials. When the provider gives only such credentials, the
    // second connection goes to the caller.
    [TestCase(false, TestName = "CreateAsync_CredentialsExpireWithin10SecondsAfterTheHandshake_ConnectsOnceMoreWithNewCredentials")]
    [TestCase(true, TestName = "CreateAsync_ProviderGivesOnlyCredentialsThatExpireWithin10Seconds_ReturnsTheSecondConnection")]
    public async Task CreateAsync_CredentialsExpireWithin10SecondsAfterTheHandshake_ConnectsOnceMore(bool onlyShortLived)
    {
        await using var server = new HandshakeServer(Hello, Hello);
        var reasons = new ConcurrentQueue<ClickHouseCredentialsRefreshReason>();
        ClickHouseTcpClientOptions options = Options(server) with
        {
            CredentialsProvider = new FuncCredentialsProvider((request, _) =>
            {
                reasons.Enqueue(request.Reason);
                TimeSpan lifetime = reasons.Count == 1 || onlyShortLived ? TimeSpan.FromSeconds(5) : TimeSpan.FromHours(1);
                return new(ClickHouseCredentials.CreateBearer($"token-{reasons.Count}", DateTimeOffset.UtcNow + lifetime));
            }),
        };
        using var factory = new TcpConnectionFactory(options);

        using ClickHouseTcpConnection connection = await factory.CreateAsync(None);
        bool firstClosed = await server.ClosedByClientAsync(0, TimeSpan.FromSeconds(10));
        bool secondClosed = await server.ClosedByClientAsync(1, TimeSpan.FromMilliseconds(200));

        Assert.Multiple(() =>
        {
            Assert.That(server.Hellos, Is.EqualTo(new[] { (JwtMarker, "token-1"), (JwtMarker, "token-2") }));
            Assert.That(reasons, Is.EqualTo(new[] { ClickHouseCredentialsRefreshReason.Initial, ClickHouseCredentialsRefreshReason.Expiring }));
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
            Assert.That(connection.CredentialsExpiry.IsExpired(DateTimeOffset.UtcNow), Is.EqualTo(onlyShortLived));
            Assert.That(firstClosed, Is.True, "the client closes the first connection");
            Assert.That(secondClosed, Is.False, "the client keeps the connection that it returns");
        });
    }

    // DialTimeout also covers the wait for the provider before the connect for credentials that expire within 10
    // seconds.
    [Test]
    public async Task CreateAsync_ProviderDoesNotAnswerAfterCredentialsThatExpireWithin10Seconds_ThrowsATimeoutThatNamesTheProvider()
    {
        await using var server = new HandshakeServer(Hello);
        int calls = 0;
        ClickHouseTcpClientOptions options = Options(server) with
        {
            DialTimeout = TimeSpan.FromSeconds(1),
            CredentialsProvider = new FuncCredentialsProvider(async (_, cancellationToken) =>
            {
                if (Interlocked.Increment(ref calls) > 1)
                {
                    await Task.Delay(Timeout.Infinite, cancellationToken);
                }

                return ClickHouseCredentials.CreateBearer("token-1", DateTimeOffset.UtcNow + TimeSpan.FromSeconds(5));
            }),
        };
        using var factory = new TcpConnectionFactory(options);

        // WaitAsync: without the DialTimeout, the test fails with a TimeoutException and does not hang.
        var thrown = Assert.ThrowsAsync<ClickHouseTcpConnectionException>(
            async () => await factory.CreateAsync(None).AsTask().WaitAsync(TimeSpan.FromSeconds(10)));

        Assert.Multiple(() =>
        {
            Assert.That(thrown.InnerException, Is.TypeOf<TimeoutException>());
            Assert.That(thrown.Message, Does.StartWith("Getting credentials from the CredentialsProvider").And.Contain("DialTimeout"));
            Assert.That(server.Hellos, Is.EqualTo(new[] { (JwtMarker, "token-1") }));
            Assert.That(Volatile.Read(ref calls), Is.EqualTo(2));
        });
    }

    // No new connection when it would send the same credentials (the static ones), or when the error is not a
    // rejection of the credentials.
    [TestCase(AuthenticationFailed, ProviderResult.NoProvider, TestName = "CreateAsync_HandshakeRejectsTheStaticCredentials_DoesNotConnectAgain")]
    [TestCase(AuthenticationFailed, ProviderResult.Null, TestName = "CreateAsync_HandshakeRejectsTheStaticCredentialsTheProviderSelected_DoesNotConnectAgain")]
    [TestCase(192, ProviderResult.Bearer, TestName = "CreateAsync_HandshakeFailsWithAnotherErrorCode_DoesNotConnectAgain")]
    public async Task CreateAsync_HandshakeFails_DoesNotConnectAgain(int code, ProviderResult provider)
    {
        await using var server = new HandshakeServer(code, Hello);
        ClickHouseTcpClientOptions options = Options(server) with
        {
            CredentialsProvider = provider switch
            {
                ProviderResult.Null => new FuncCredentialsProvider((_, _) => new((ClickHouseCredentials)null)),
                ProviderResult.Bearer => new FuncCredentialsProvider((_, _) => new(ClickHouseCredentials.CreateBearer("token"))),
                _ => null,
            },
        };
        using var factory = new TcpConnectionFactory(options);

        var thrown = Assert.ThrowsAsync<ClickHouseTcpServerException>(async () => await factory.CreateAsync(None));

        Assert.Multiple(() =>
        {
            Assert.That(thrown.RawCode, Is.EqualTo(code));
            Assert.That(server.Hellos, Has.Count.EqualTo(1));
        });
    }

    [TestCase(true, TestName = "CreateAsync_ProviderDoesNotAnswerWithinDialTimeout_ThrowsATimeoutThatNamesTheProvider")]
    [TestCase(false, TestName = "CreateAsync_ServerDoesNotAnswerAfterTheProvider_ThrowsATimeoutThatNamesTheConnect")]
    public async Task CreateAsync_DialTimeoutElapses_NamesTheStageThatTimedOut(bool providerHangs)
    {
        // Accepts and never replies, so a connect that gets past the provider waits for the server Hello.
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        Task<TcpClient> accepted = listener.AcceptTcpClientAsync();
        ClickHouseTcpClientOptions options = new()
        {
            Host = "127.0.0.1",
            Port = ((IPEndPoint)listener.LocalEndpoint).Port,
            DialTimeout = TimeSpan.FromMilliseconds(250),
            CredentialsProvider = new FuncCredentialsProvider(async (_, cancellationToken) =>
            {
                if (providerHangs)
                {
                    await Task.Delay(Timeout.Infinite, cancellationToken);
                }

                return ClickHouseCredentials.CreateBearer("token");
            }),
        };

        try
        {
            using var factory = new TcpConnectionFactory(options);

            var thrown = Assert.ThrowsAsync<ClickHouseTcpConnectionException>(async () => await factory.CreateAsync(None));

            Assert.Multiple(() =>
            {
                Assert.That(thrown.InnerException, Is.TypeOf<TimeoutException>());
                Assert.That(thrown.Message, Does.Contain("DialTimeout"));
                Assert.That(thrown.Message, providerHangs ? Does.StartWith("Getting credentials from the CredentialsProvider") : Does.StartWith("Connecting to").And.Not.Contain("CredentialsProvider"));
            });
        }
        finally
        {
            listener.Stop();
            if (accepted.IsCompletedSuccessfully)
            {
                (await accepted).Dispose();
            }
        }
    }

    [Test]
    public void CreateAsync_ProviderBlocksBeforeItsFirstAwaitBeyondDialTimeout_ThrowsATimeoutThatNamesTheProvider()
    {
        TimeSpan blockFor = TimeSpan.FromSeconds(10);
        using var release = new ManualResetEventSlim();
        ClickHouseTcpClientOptions options = new()
        {
            Host = "127.0.0.1",
            Port = 9,
            DialTimeout = TimeSpan.FromMilliseconds(250),
            CredentialsProvider = new FuncCredentialsProvider((_, _) =>
            {
                release.Wait(blockFor);
                return new ValueTask<ClickHouseCredentials>(ClickHouseCredentials.CreateBearer("token"));
            }),
        };

        try
        {
            using var factory = new TcpConnectionFactory(options);
            var stopwatch = System.Diagnostics.Stopwatch.StartNew();

            var thrown = Assert.ThrowsAsync<ClickHouseTcpConnectionException>(async () => await factory.CreateAsync(None));

            Assert.Multiple(() =>
            {
                Assert.That(stopwatch.Elapsed, Is.LessThan(blockFor / 2));
                Assert.That(thrown.InnerException, Is.TypeOf<TimeoutException>());
                Assert.That(thrown.Message, Does.StartWith("Getting credentials from the CredentialsProvider"));
            });
        }
        finally
        {
            release.Set();
        }
    }

    [Test]
    public async Task DisposeAsync_RentWaitsForTheProvider_ThrowsObjectDisposedAndCancelsTheProvider()
    {
        var providerCancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var providerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ClickHouseTcpClientOptions options = new()
        {
            Host = "127.0.0.1",
            Port = 9,
            PoolTimeout = TimeSpan.FromSeconds(5),
            CredentialsProvider = new FuncCredentialsProvider(async (_, cancellationToken) =>
            {
                providerStarted.TrySetResult();
                try
                {
                    await Task.Delay(Timeout.Infinite, cancellationToken);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    // Not a cancellationToken.Register callback: the cancelled delay can resume this method inside
                    // Cancel(), before a callback registered earlier runs, and leaving a using scope would then remove it.
                    providerCancelled.TrySetResult();
                    throw;
                }

                return null;
            }),
        };
        var pool = new ConnectionPool(options);
        ValueTask<IConnectionLease> rent = pool.RentAsync(None);
        await providerStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));

        await pool.DisposeAsync();

        Assert.ThrowsAsync<ObjectDisposedException>(async () => await rent);

        // Disposing the pool disposes the factory, which cancels the provider call.
        await providerCancelled.Task.WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Test]
    public void CreateAsync_ProviderThrows_ThrowsTheProvidersException()
    {
        var failure = new InvalidOperationException("the token service is down");
        ClickHouseTcpClientOptions options = new()
        {
            Host = "127.0.0.1",
            Port = 9,
            CredentialsProvider = new FuncCredentialsProvider((_, _) => throw failure),
        };
        using var factory = new TcpConnectionFactory(options);

        var thrown = Assert.ThrowsAsync<InvalidOperationException>(async () => await factory.CreateAsync(None));

        Assert.That(thrown, Is.SameAs(failure));
    }

    // Expiry at 60 s after the start: a connection is expired from 10 s before that.
    [TestCase(49, 1, TestName = "RentAsync_IdleConnectionWhoseCredentialsExpireInMoreThan10Seconds_ReusesIt")]
    [TestCase(50, 2, TestName = "RentAsync_IdleConnectionWhoseCredentialsExpireIn10Seconds_OpensANewOne")]
    public async Task RentAsync_IdleConnectionWithCredentialsExpiry(int secondsLater, int expectedConnections)
    {
        var time = new ControlledTimeProvider();
        var connections = new FakeConnectionFactory { CredentialsExpiry = () => ExpiresAfter(time, TimeSpan.FromSeconds(60)) };
        await using var pool = new ConnectionPool(new ClickHouseTcpClientOptions(), connections, time);
        await using (IConnectionLease first = await pool.RentAsync(None))
        {
        }

        time.Advance(TimeSpan.FromSeconds(secondsLater));
        await using IConnectionLease second = await pool.RentAsync(None);

        Assert.Multiple(() =>
        {
            Assert.That(connections.CreateCount, Is.EqualTo(expectedConnections));
            Assert.That(connections.Created[0].State, Is.EqualTo(expectedConnections == 1 ? TcpConnectionState.Ready : TcpConnectionState.Terminated));
        });
    }

    [Test]
    public async Task Sweep_IdleConnectionWhoseCredentialsExpired_ClosesIt()
    {
        var time = new ControlledTimeProvider();
        var connections = new FakeConnectionFactory { CredentialsExpiry = () => ExpiresAfter(time, TimeSpan.FromSeconds(60)) };
        await using var pool = new ConnectionPool(new ClickHouseTcpClientOptions(), connections, time);
        await using (IConnectionLease lease = await pool.RentAsync(None))
        {
        }

        time.Advance(TimeSpan.FromSeconds(50));
        pool.Sweep();

        Assert.Multiple(() =>
        {
            Assert.That(pool.IdleCount, Is.Zero);
            Assert.That(connections.Created[0].State, Is.EqualTo(TcpConnectionState.Terminated));
        });
    }

    // A connection without credentials from the provider is not affected by any expiry.
    [Test]
    public async Task Sweep_IdleConnectionWithStaticCredentials_KeepsIt()
    {
        var time = new ControlledTimeProvider();
        var connections = new FakeConnectionFactory();
        await using var pool = new ConnectionPool(new ClickHouseTcpClientOptions(), connections, time);
        await using (IConnectionLease lease = await pool.RentAsync(None))
        {
        }

        time.Advance(TimeSpan.FromSeconds(50));
        pool.Sweep();

        Assert.That(pool.IdleCount, Is.EqualTo(1));
    }

    // The pool opens one connection and reuses it until its token expires in 10 s, so no dial asks for a new token
    // before that. The token expires after an hour.
    [Test]
    public async Task RentAsync_ReusedConnectionWhoseTokenExpiresIn60Seconds_GetsOneNewTokenInTheBackground()
    {
        var time = new ControlledTimeProvider();
        var reasons = new ConcurrentQueue<ClickHouseCredentialsRefreshReason>();
        var refreshed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cache = new CredentialsCache(
            new FuncCredentialsProvider((request, _) =>
            {
                reasons.Enqueue(request.Reason);
                var token = ClickHouseCredentials.CreateBearer($"token-{reasons.Count}", time.GetUtcNow() + TimeSpan.FromHours(1));
                if (request.Reason == ClickHouseCredentialsRefreshReason.Expiring)
                {
                    refreshed.TrySetResult();
                }

                return new(token);
            }),
            utcNow: time.GetUtcNow);
        ClickHouseCredentials first = await cache.GetAsync(None);
        var connections = new FakeConnectionFactory { CredentialsExpiry = () => new CredentialsExpiry(cache, first.EffectiveExpiresAt.Value) };
        await using var pool = new ConnectionPool(new ClickHouseTcpClientOptions { IdleTimeout = TimeSpan.Zero, MaxConnectionLifetime = TimeSpan.Zero }, connections, time);
        await RentAndReturnAsync();

        time.Advance(TimeSpan.FromMinutes(59) - TimeSpan.FromSeconds(1));
        await RentAndReturnAsync();
        int callsBeforeTheWindow = reasons.Count;

        time.Advance(TimeSpan.FromSeconds(1));
        await RentAndReturnAsync();
        await refreshed.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await RentAndReturnAsync();

        // The provider has returned, but the cache can still be storing the token.
        Assert.That(async () => (await cache.GetAsync(None)).BearerToken, Is.EqualTo("token-2").After(10_000, 10));
        Assert.Multiple(() =>
        {
            Assert.That(callsBeforeTheWindow, Is.EqualTo(1));
            Assert.That(reasons, Is.EqualTo(new[] { ClickHouseCredentialsRefreshReason.Initial, ClickHouseCredentialsRefreshReason.Expiring }));
            Assert.That(connections.CreateCount, Is.EqualTo(1), "the pool kept the connection while the client got a new token");
        });

        async Task RentAndReturnAsync()
        {
            await using IConnectionLease lease = await pool.RentAsync(None);
        }
    }

    // The connection has authenticated, so error 516 or 194 in an operation is about another login of the query.
    [TestCase(AuthenticationFailed, TestName = "DisposeAsync_OperationFailedWith516_ClosesTheConnectionAndKeepsTheCachedToken")]
    [TestCase(RequiredPassword, TestName = "DisposeAsync_OperationFailedWith194_ClosesTheConnectionAndKeepsTheCachedToken")]
    public async Task DisposeAsync_OperationFailedWithALoginError_KeepsTheCachedToken(int code)
    {
        int calls = 0;
        using var cache = new CredentialsCache(new FuncCredentialsProvider((_, _) =>
        {
            Interlocked.Increment(ref calls);
            return new(ClickHouseCredentials.CreateBearer("token", DateTimeOffset.UtcNow.AddHours(1)));
        }));
        ClickHouseCredentials used = await cache.GetAsync(None);
        var connections = new FakeConnectionFactory
        {
            Trailing = await ExceptionPacketAsync(code),
            CredentialsExpiry = () => new CredentialsExpiry(cache, used.EffectiveExpiresAt.Value),
        };
        await using var pool = new ConnectionPool(new ClickHouseTcpClientOptions(), connections, TimeProvider.System);

        await using (IConnectionLease lease = await pool.RentAsync(None))
        {
            Assert.ThrowsAsync<ClickHouseTcpServerException>(async () =>
            {
                await foreach (Block block in lease.Connection.QueryAsync("SELECT 1", cancellationToken: None))
                {
                }
            });
        }

        ClickHouseCredentials next = await cache.GetAsync(None);

        Assert.Multiple(() =>
        {
            Assert.That(pool.IdleCount, Is.Zero);
            Assert.That(next, Is.SameAs(used));
            Assert.That(calls, Is.EqualTo(1));
        });
    }

    public enum ProviderResult
    {
        NoProvider,
        Null,
        Bearer,
    }

    private static ClickHouseTcpClientOptions Options(HandshakeServer server)
        => new() { Host = "127.0.0.1", Port = server.Port, DialTimeout = TimeSpan.FromSeconds(10) };

    // The expiry of credentials that expire `lifetime` after the current time of `time`.
    private static CredentialsExpiry ExpiresAfter(ControlledTimeProvider time, TimeSpan lifetime)
    {
        var cache = new CredentialsCache(new FuncCredentialsProvider((_, _) => default));
        return new CredentialsExpiry(cache, time.GetUtcNow() + lifetime);
    }

    private static async Task<byte[]> ExceptionPacketAsync(int code)
    {
        using var buffer = new MemoryStream();
        using (var writer = new ClickHouseBinaryWriter(buffer))
        {
            writer.WriteVarUInt((ulong)ServerPacketType.Exception);
            writer.WriteInt32(code);
            writer.WriteString("DB::Exception");
            writer.WriteString("scripted failure");
            writer.WriteString("stack trace");
            writer.WriteBool(false); // has_nested
            await writer.FlushAsync(None);
        }

        return buffer.ToArray();
    }

    /// <summary>
    /// A native server that does only the handshake. For each connection it reads the ClientHello, records the
    /// Username and Password fields, and sends the next reply of its script: a server Hello (<see cref="Hello"/>), or
    /// an Exception with that error code. It keeps each connection open until it is disposed.
    /// </summary>
    private sealed class HandshakeServer : IAsyncDisposable
    {
        private readonly TcpListener listener = new(IPAddress.Loopback, 0);
        private readonly ConcurrentQueue<(string Username, string Password)> hellos = new();
        private readonly ConcurrentQueue<TcpClient> accepted = new();
        private readonly Task loop;

        internal HandshakeServer(params int[] replies)
        {
            listener.Start();
            loop = RunAsync(replies);
        }

        internal int Port => ((IPEndPoint)listener.LocalEndpoint).Port;

        internal IReadOnlyList<(string Username, string Password)> Hellos => hellos.ToArray();

        // Whether the client closes connection `index` (0 for the first) within `timeout`. Reads and drops what the
        // client sends after the handshake, until the end of the stream.
        internal async Task<bool> ClosedByClientAsync(int index, TimeSpan timeout)
        {
            NetworkStream stream = accepted.ElementAt(index).GetStream();
            using var stop = new CancellationTokenSource(timeout);
            var buffer = new byte[256];
            try
            {
                while (await stream.ReadAsync(buffer, stop.Token) > 0)
                {
                }

                return true;
            }
            catch (OperationCanceledException)
            {
                return false;
            }
            catch (IOException)
            {
                return true; // reset by the client
            }
        }

        public async ValueTask DisposeAsync()
        {
            listener.Stop();
            await loop.ContinueWith(static _ => { }, TaskScheduler.Default);
            foreach (TcpClient client in accepted)
            {
                client.Dispose();
            }
        }

        private async Task RunAsync(int[] replies)
        {
            foreach (int reply in replies)
            {
                TcpClient client = await listener.AcceptTcpClientAsync();
                accepted.Enqueue(client);
                NetworkStream stream = client.GetStream();

                _ = await ReadVarUIntAsync(stream); // packet type
                _ = await ReadStringAsync(stream);  // client name
                _ = await ReadVarUIntAsync(stream); // version major
                _ = await ReadVarUIntAsync(stream); // version minor
                _ = await ReadVarUIntAsync(stream); // protocol revision
                _ = await ReadStringAsync(stream);  // database
                string username = await ReadStringAsync(stream);
                string password = await ReadStringAsync(stream);
                hellos.Enqueue((username, password));

                byte[] answer = reply == Hello
                    ? await FakeConnectionFactory.ServerHelloBytesAsync(None)
                    : await ExceptionPacketAsync(reply);
                await stream.WriteAsync(answer);
                await stream.FlushAsync();
            }
        }

        private static async Task<ulong> ReadVarUIntAsync(Stream stream)
        {
            ulong value = 0;
            var one = new byte[1];
            for (int shift = 0; ; shift += 7)
            {
                await stream.ReadExactlyAsync(one);
                value |= (ulong)(one[0] & 0x7F) << shift;
                if ((one[0] & 0x80) == 0)
                {
                    return value;
                }
            }
        }

        private static async Task<string> ReadStringAsync(Stream stream)
        {
            var bytes = new byte[(int)await ReadVarUIntAsync(stream)];
            await stream.ReadExactlyAsync(bytes);
            return Encoding.UTF8.GetString(bytes);
        }
    }
}
