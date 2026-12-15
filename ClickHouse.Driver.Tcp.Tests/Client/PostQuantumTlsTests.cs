using System;
using System.Collections.Generic;
using System.Linq;
using System.Security.Authentication;
using System.Threading;
using System.Threading.Tasks;
using ClickHouse.Driver.Tcp.Client;
using ClickHouse.Driver.Tcp.Protocol;
using ClickHouse.Driver.Tcp.Tests.Utilities;

namespace ClickHouse.Driver.Tcp.Tests.Client;

/// <summary>
/// The client takes its TLS key exchange from the system OpenSSL and sets no groups. These tests connect it to a server
/// that accepts only one group, and to a server that accepts classical groups and the hybrid post-quantum group. A
/// change in the client or in the platform that removes the hybrid group, or that prefers a classical group to it,
/// fails here. A table in <see cref="OpenSslTestServer"/> says on which runtime OpenSSL the client offers
/// X25519MLKEM768, and one test compares it with the ClientHello of the client. The tests read the ClientHellos from
/// the trace of the server, and one test checks that reader with the known ClientHellos of <c>openssl s_client</c>. The
/// hybrid cases need an <c>openssl</c> command of 3.5 or later, and skip where it is older (see
/// <see cref="OpenSslTestServer.RequiredVariable"/>). On a runtime that the table marks "no", they check that the
/// client does not negotiate the hybrid group. The options come from
/// <see cref="ClickHouseTcpConnectionStringBuilder.ToOptions"/>. Each case runs with each <see cref="Trust"/>:
/// <see cref="ClickHouseTcpConnectionStringBuilder.TlsCaCertificatePath"/>, no CA option (the trust of the machine, as
/// on ClickHouse Cloud) with a <see cref="ClickHouseTcpClientOptions.ConfigureTls"/> callback that trusts only the
/// certificate of the test server, and <see cref="ClickHouseTcpConnectionStringBuilder.TlsAllowInvalidCertificates"/>.
/// Two cases use <see cref="ClickHouseTcpClient"/> with no TLS option other than <c>UseTls</c>: it must refuse the
/// certificate of the test server after the key exchange, and also the certificate of a TLS 1.2 test server. Through
/// ClickHouseTcpClient, a <c>ConfigureTls</c> callback that allows only TLS 1.3 must reach a TLS 1.3 server and be
/// refused by a TLS 1.2 server. Two cases check that the CA option refuses the certificate of the test server when the
/// CA file has only the certificate of another authority, or when the client expects a server name that the certificate
/// does not have. Servers that accept only one other group of the default offer of the client, or only TLS 1.2, check
/// that the client connects to them. Against these servers, the client must do what a client of the runtime with the
/// default TLS options does on this machine (<see cref="OpenSslTestServer.RuntimeConnectsAsync"/>), so a TLS policy of
/// the machine without such a group or TLS 1.2 does not fail a correct client. After each failed handshake, the same
/// client connects again and must fail in the same way. The fixture runs once with the loopback address as the host and
/// once with a host name, as users of ClickHouse Cloud give it.
/// </summary>
[TestFixture("127.0.0.1")]
[TestFixture("localhost")]
[Category("PostQuantumTls")]
public class PostQuantumTlsTests
{
    // The number of connections of a case that must fail: a client can change its TLS options after a failed handshake,
    // and that shows only at its next connection.
    private const int FailedAttempts = 2;

    // How long an attempt of a case with no reply of the server may take. A correct client fails on the certificate at
    // once.
    private static readonly TimeSpan AttemptTimeout = TimeSpan.FromSeconds(5);

    private readonly string host;

    /// <summary>Initializes the fixture for a host form.</summary>
    /// <param name="host">The host that the client connects to: the loopback address, on which the test server listens,
    /// or a host name that resolves to it. A change of the client that applies to one form only fails in one
    /// fixture.</param>
    public PostQuantumTlsTests(string host) => this.host = host;

    [TestCase(Trust.CaFile)]
    [TestCase(Trust.MachineWithCallback)]
    [TestCase(Trust.AllowInvalidCertificates)]
    public async Task CreateAsync_DefaultSettings_OffersHybridAsTheSupportTableSays(Trust trust)
    {
        // Every runtime of the table offers X25519, so the handshake completes, and the first ClientHello is the
        // default offer of the client. The trace gives the code points, so an openssl command that is older than the
        // runtime can read the offer too.
        byte[] hello = await FakeConnectionFactory.ServerHelloBytesAsync(CancellationToken.None);
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519", hello, traceHandshakes: true);
        bool tableSaysHybrid = OpenSslTestServer.TableSaysHybrid(out string row);

        using var factory = CreateFactory(server, trust);
        using (ClickHouseTcpConnection connection = await ConnectAsync(factory, server))
        {
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
        }

        Assert.That(server.ClientHelloGroups, Is.Not.Empty, "The trace of openssl s_server has no ClientHello.");
        AssertOfferAgreesWithTheTable(server.ClientHelloGroups[0], tableSaysHybrid, row);
    }

    [Test]
    public async Task GetServerInfoAsync_NoTlsOption_OffersAsTheTableSaysAndRefusesTheTestCertificate()
    {
        // The client as a user makes it from a connection string with no TLS option other than UseTls, with its own
        // connection pool, and with no callback of the test. It checks the certificate with the trust of the machine,
        // as against ClickHouse Cloud. The machine does not trust the self-signed certificate of the test server, so
        // the connection fails after the key exchange, and the trace has the offer and the group of this path. So a
        // change of the TLS of this path alone (another TLS version, other groups, a callback that accepts every
        // certificate) fails here. The server sends no reply: the client fails before it reads one, and a reply that is
        // still in the input of s_server when the next attempt connects starts that handshake inside a write, which
        // prints no end of the handshake for WaitForHandshakesAsync.
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519", Array.Empty<byte>(), traceHandshakes: true);
        bool tableSaysHybrid = OpenSslTestServer.TableSaysHybrid(out string row);

        using var client = new ClickHouseTcpClient($"Host={host};Port={server.Port};UseTls=true");

        // .NET 6 to 10 check the certificate after their Finished, so the server ends the handshake. s_server writes its
        // output in blocks, and the end of the handshake sends the trace to the reader. .NET 11 checks the certificate
        // inside the handshake, so there this case fails at the wait.
        (Exception[] attempts, bool ended) = await FailEachAttemptAsync(server, async token => await client.GetServerInfoAsync(token));
        AssertRefusedTheCertificateAfterX25519(server, attempts, ended);
        AssertOfferAgreesWithTheTable(server.ClientHelloGroups[0], tableSaysHybrid, row);
    }

    [Test]
    public async Task GetServerInfoAsync_NoTlsOptionAndTls12Server_FailsOnTheCertificateIfTheRuntimeConnects()
    {
        // The case with no TLS option above uses a TLS 1.3 server. The TLS 1.2 cases below set a TLS option (a CA file, a
        // ConfigureTls callback or TlsAllowInvalidCertificates). So a change that removes TLS 1.2 only when the caller
        // sets no TLS option fails only here. Against a TLS 1.2 server, the client must get to the certificate, which
        // the machine does not trust. Without TLS 1.2, the client fails on the TLS version before it gets the certificate.
        // On a machine whose TLS policy has no TLS 1.2, a client of the runtime does not connect, and the client must
        // fail before the certificate too.
        bool runtimeConnects = await OpenSslTestServer.RuntimeConnectsAsync("X25519", tls12: true);
        byte[] hello = await FakeConnectionFactory.ServerHelloBytesAsync(CancellationToken.None);
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519", hello, tls12: true);

        using var client = new ClickHouseTcpClient($"Host={host};Port={server.Port};UseTls=true");
        for (int attempt = 1; attempt <= FailedAttempts; attempt++)
        {
            Exception exception = Assert.CatchAsync(async () => await client.GetServerInfoAsync(), $"Attempt {attempt}: the client accepted the certificate of the test server, which the machine does not trust.");
            await AssertTls12FailureAsTheRuntimeAsync(server, exception, runtimeConnects, attempt);
        }
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task GetServerInfoAsync_ConfigureTlsAllowsOnlyTls13_ReachesOnlyATls13Server(bool tls12Server)
    {
        // ConfigureTls runs last, so the TLS versions that it sets are the ones that the client offers. A caller can allow
        // only TLS 1.3, for example because TLS 1.2 has no hybrid group. Then the client must reach a TLS 1.3 server and
        // be refused by a TLS 1.2 server. A client that changes the TLS versions after the hook connects to the TLS 1.2
        // server, and a client that fails every connection with the hook does not reach the TLS 1.3 server. The case
        // uses ClickHouseTcpClient, as a caller does, so a connection pool that loses the hook fails here too.
        byte[] hello = await FakeConnectionFactory.ServerHelloBytesAsync(CancellationToken.None);
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519", hello, tls12: tls12Server);

        ClickHouseTcpClientOptions options = new ClickHouseTcpConnectionStringBuilder
        {
            Host = host,
            Port = server.Port,
            UseTls = true,
            TlsServerName = OpenSslTestServer.ServerName,
            TlsCaCertificatePath = server.CertificatePath,
            DialTimeout = TimeSpan.FromSeconds(30),
        }.ToOptions();
        var configure = options.ConfigureTls;
        using var client = new ClickHouseTcpClient(options with
        {
            ConfigureTls = tls =>
            {
                configure?.Invoke(tls);
                tls.EnabledSslProtocols = SslProtocols.Tls13;
            },
        });

        if (tls12Server)
        {
            for (int attempt = 1; attempt <= FailedAttempts; attempt++)
            {
                Exception exception = Assert.CatchAsync(async () => await client.GetServerInfoAsync(), $"Attempt {attempt}: the client connected with TLS 1.2, although ConfigureTls allows only TLS 1.3.");
                Assert.That(FailedInTheHandshake(exception), Is.True, $"Attempt {attempt}: the client did not fail in the TLS handshake: {exception}");

                // OpenSSL gives this reason when the client offers no TLS version that the server accepts. Each attempt
                // must reach the server, so the server must give it once for each attempt.
                Assert.That(await server.WaitForErrorCountAsync("unsupported protocol", attempt), Is.True, $"Attempt {attempt} did not reach the server with a TLS version that it refuses. openssl s_server stderr:{Environment.NewLine}{server.Errors}");
            }
        }
        else
        {
            ClickHouseTcpServerInfo info = await client.GetServerInfoAsync();
            Assert.That(info.Name, Is.EqualTo("ClickHouse"), $"openssl s_server stderr:{Environment.NewLine}{server.Errors}");
        }
    }

    [TestCase(CaFileMismatch.AnotherAuthority)]
    [TestCase(CaFileMismatch.AnotherServerName)]
    public async Task CreateAsync_CaFileAndAServerThatDoesNotMatch_RefusesTheCertificate(CaFileMismatch mismatch)
    {
        // The Trust.CaFile cases only connect, so they do not show that the CA option checks anything. These cases use
        // the same option, and each differs from them in one thing: the CA file has a certificate of another authority
        // with the subject and the names of the server certificate, or the client expects a name that the certificate
        // does not have. TlsParametersTests checks the CA option on TlsParameters. These cases also catch what it does
        // not reach: a CA path that the connection factory maps to no certificate check, a trust anchor that the client
        // matches by its subject, and a name check that accepts the address or the name in Host (the certificate names
        // both 127.0.0.1 and localhost). The key of the other authority is not written to disk, so nothing can sign a
        // certificate that the client then trusts. The offer of this TLS path is checked in the Trust.CaFile cases, so
        // these cases read no trace.
        byte[] hello = await FakeConnectionFactory.ServerHelloBytesAsync(CancellationToken.None);
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519", hello);

        using var factory = new TcpConnectionFactory(new ClickHouseTcpConnectionStringBuilder
        {
            Host = host,
            Port = server.Port,
            UseTls = true,
            TlsServerName = mismatch == CaFileMismatch.AnotherServerName ? "another-server.invalid" : OpenSslTestServer.ServerName,
            TlsCaCertificatePath = mismatch == CaFileMismatch.AnotherAuthority ? server.WriteCertificateOfAnotherAuthority() : server.CertificatePath,
            DialTimeout = TimeSpan.FromSeconds(30),
        }.ToOptions());
        string accepted = mismatch == CaFileMismatch.AnotherAuthority
            ? "the client accepted the certificate of the test server, although its CA file has only the certificate of another authority."
            : "the client accepted the certificate of the test server, which does not have the server name that the client expects.";
        for (int attempt = 1; attempt <= FailedAttempts; attempt++)
        {
            Exception exception = Assert.CatchAsync(async () => (await factory.CreateAsync(CancellationToken.None)).Dispose(), $"Attempt {attempt}: {accepted}");
            AssertFailedOnTheCertificate(server, exception);
        }
    }

    [TestCase(Trust.CaFile)]
    [TestCase(Trust.MachineWithCallback)]
    [TestCase(Trust.AllowInvalidCertificates)]
    public async Task CreateAsync_ServerAcceptsOnlyX25519_ReachesReady(Trust trust)
    {
        // The server answers the native Hello inside the tunnel, so the connection completes as against ClickHouse.
        // Every runtime of the table sends an X25519 key share in its first ClientHello, so the server needs no
        // HelloRetryRequest, which costs a round trip on each new connection.
        byte[] hello = await FakeConnectionFactory.ServerHelloBytesAsync(CancellationToken.None);
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519", hello, traceHandshakes: true);

        using var factory = CreateFactory(server, trust);
        using ClickHouseTcpConnection connection = await ConnectAsync(factory, server);

        Assert.Multiple(() =>
        {
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
            Assert.That(connection.Server.ServerName, Is.EqualTo("ClickHouse"));
            Assert.That(server.ClientHelloGroups, Has.Count.EqualTo(1), "The server got a ClientHello count other than one. Two mean a HelloRetryRequest: the first ClientHello of the client has no X25519 key share (also check a Groups line or a crypto policy in the OpenSSL configuration of the machine). None means that the trace has no ClientHello.");
        });
    }

    [TestCase(Trust.CaFile)]
    [TestCase(Trust.MachineWithCallback)]
    [TestCase(Trust.AllowInvalidCertificates)]
    public async Task CreateAsync_ServerAcceptsOnlyP256_ReachesReadyIfTheRuntimeConnects(Trust trust)
    {
        // A server that accepts only NIST groups (for example in FIPS mode) needs P-256 in the offer of the client. As
        // the cases with the other groups below, it expects what a client of the runtime does on this machine.
        bool runtimeConnects = await OpenSslTestServer.RuntimeConnectsAsync("P-256");
        byte[] hello = await FakeConnectionFactory.ServerHelloBytesAsync(CancellationToken.None);
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("P-256", hello);

        using var factory = CreateFactory(server, trust);
        await AssertConnectsAsTheRuntimeAsync(factory, server, runtimeConnects);
    }

    // The other groups that the default offers of OpenSSL 3.0 and 3.5 share (3.0 also offers ffdhe4096, ffdhe6144 and
    // ffdhe8192). The client sends no key share for them, so the server asks for one in a HelloRetryRequest, and the
    // client must go on. A TLS policy of the machine can remove a classical group (a Groups line, a crypto policy), and
    // then a client of the runtime does not connect, so the client must not connect either.
    [Test]
    public async Task CreateAsync_ServerAcceptsOnlyAnotherDefaultGroup_ReachesReadyIfTheRuntimeConnects(
        [Values("X448", "P-384", "P-521", "ffdhe2048", "ffdhe3072")] string group,
        [Values] Trust trust)
    {
        bool runtimeConnects = await OpenSslTestServer.RuntimeConnectsAsync(group);
        byte[] hello = await FakeConnectionFactory.ServerHelloBytesAsync(CancellationToken.None);
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync(group, hello);

        using var factory = CreateFactory(server, trust);
        await AssertConnectsAsTheRuntimeAsync(factory, server, runtimeConnects);
    }

    // A server that has no TLS 1.3 (TLS 1.2 has no hybrid group): the client must connect with each classical EC
    // group of its default offer. The certificate of the test server is ECDSA P-256, and in TLS 1.2 a server can use it
    // only when the client offers P-256, so a client that drops P-256 fails each of these cases. On a machine whose TLS
    // policy has no TLS 1.2 (for example MinProtocol = TLSv1.3), a client of the runtime with the default TLS options
    // does not connect, and then the client must not connect either.
    [Test]
    public async Task CreateAsync_Tls12ServerWithOneClassicalGroup_ReachesReadyIfTheRuntimeConnects(
        [Values("X25519", "P-256", "X448", "P-384", "P-521")] string group,
        [Values] Trust trust)
    {
        bool runtimeConnects = await OpenSslTestServer.RuntimeConnectsAsync(group, tls12: true);
        byte[] hello = await FakeConnectionFactory.ServerHelloBytesAsync(CancellationToken.None);
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync(group, hello, tls12: true);

        using var factory = CreateFactory(server, trust);
        await AssertConnectsAsTheRuntimeAsync(factory, server, runtimeConnects);
    }

    [TestCase(Trust.CaFile)]
    [TestCase(Trust.MachineWithCallback)]
    [TestCase(Trust.AllowInvalidCertificates)]
    public async Task CreateAsync_ServerAcceptsOnlyHybrid_ReachesReadyIfTheRuntimeOffersHybrid(Trust trust)
    {
        byte[] hello = await FakeConnectionFactory.ServerHelloBytesAsync(CancellationToken.None);
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519MLKEM768", hello);
        bool tableSaysHybrid = OpenSslTestServer.TableSaysHybrid(out string row);
        if (!tableSaysHybrid)
            OpenSslTestServer.FailIfHybridIsRequired(row);

        using var factory = CreateFactory(server, trust);
        if (tableSaysHybrid)
        {
            using ClickHouseTcpConnection connection = await ConnectAsync(factory, server);
            Assert.Multiple(() =>
            {
                Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
                Assert.That(connection.Server.ServerName, Is.EqualTo("ClickHouse"));
            });
        }
        else
        {
            for (int attempt = 1; attempt <= FailedAttempts; attempt++)
            {
                ClickHouseTcpConnection connection = null;
                try
                {
                    connection = await factory.CreateAsync(CancellationToken.None);
                }
                catch (ClickHouseTcpConnectionException)
                {
                    // The expected result.
                }

                using (connection)
                {
                    Assert.That(connection, Is.Null, $"Attempt {attempt}: the hybrid support table in OpenSslTestServer says \"{row}\", but the client connected to a server that accepts only X25519MLKEM768. The runtime has hybrid support now: update the table.");
                }

                // The server refuses a ClientHello that has no group in common with it, with this OpenSSL reason. Each
                // attempt must reach the server, so the server must give it once for each attempt.
                Assert.That(await server.WaitForErrorCountAsync("no suitable key share", attempt), Is.True, $"Attempt {attempt} did not reach the server with a ClientHello that it refuses. openssl s_server stderr:\n{server.Errors}");
            }
        }
    }

    [TestCase(Trust.CaFile)]
    [TestCase(Trust.MachineWithCallback)]
    [TestCase(Trust.AllowInvalidCertificates)]
    public async Task CreateAsync_ServerAcceptsClassicalAndHybrid_NegotiatesHybridIfTheRuntimeOffersIt(Trust trust)
    {
        // The server lists X25519 and P-256 first and selects the group of the first key share of the client that it
        // accepts. So it selects X25519MLKEM768 only if the client sends that key share first. A client that prefers a
        // classical group gets it, and a client that sends no X25519MLKEM768 key share gets a HelloRetryRequest (a
        // second ServerHello). A client can also rank a classical group first and send only the hybrid key share; a
        // server that follows the ranking of the client then selects the classical group, so the ranking is checked
        // too. A runtime that the table marks "no" must get X25519 in one ServerHello.
        byte[] hello = await FakeConnectionFactory.ServerHelloBytesAsync(CancellationToken.None);
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519:P-256:X25519MLKEM768", hello, traceHandshakes: true);
        bool tableSaysHybrid = OpenSslTestServer.TableSaysHybrid(out string row);
        if (!tableSaysHybrid)
            OpenSslTestServer.FailIfHybridIsRequired(row);

        using var factory = CreateFactory(server, trust);
        using (ClickHouseTcpConnection connection = await ConnectAsync(factory, server))
        {
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
        }

        Assert.That(server.ClientHelloGroups, Has.Count.EqualTo(1));
        int[] offered = server.ClientHelloGroups[0];
        string groups = string.Join(", ", offered);
        if (tableSaysHybrid)
        {
            int hybrid = Array.IndexOf(offered, OpenSslTestServer.X25519MLKEM768);
            Assert.Multiple(() =>
            {
                Assert.That(server.ServerHelloGroups, Is.EqualTo(new[] { OpenSslTestServer.X25519MLKEM768 }), $"groups of the client: {groups}");
                Assert.That(hybrid, Is.GreaterThanOrEqualTo(0), $"groups of the client: {groups}");
                Assert.That(offered.Take(hybrid).Except(OpenSslTestServer.PostQuantumGroups), Is.Empty, $"A classical group ranks ahead of X25519MLKEM768. Groups of the client: {groups}");
            });
        }
        else
        {
            Assert.That(server.ServerHelloGroups, Is.EqualTo(new[] { OpenSslTestServer.X25519 }), $"The hybrid support table in OpenSslTestServer says \"{row}\", but the server did not select X25519 in one ServerHello. A Groups line or a crypto policy in the OpenSSL configuration of the machine also changes the group. Groups of the client: {groups}");
        }
    }

    // The groups of a ClientHello of the client agree with the table: on "yes", X25519MLKEM768 ranks ahead of every
    // classical group; on "no", there is no post-quantum group. X25519 is in every offer of the table's runtimes.
    private static void AssertOfferAgreesWithTheTable(int[] offered, bool tableSaysHybrid, string row)
    {
        string groups = string.Join(", ", offered);

        // The handshake used X25519, so a list without it was not read correctly from the trace.
        Assert.That(offered, Does.Contain(OpenSslTestServer.X25519), $"groups of the client: {groups}");
        if (tableSaysHybrid)
        {
            int hybrid = Array.IndexOf(offered, OpenSslTestServer.X25519MLKEM768);
            Assert.That(hybrid, Is.GreaterThanOrEqualTo(0), $"The hybrid support table in OpenSslTestServer says \"{row}\", but the client does not offer X25519MLKEM768 (groups: {groups}). Update the table if the runtime changed. A Groups line or a crypto policy in the OpenSSL configuration of the machine also removes the group.");
            Assert.That(offered.Take(hybrid).Except(OpenSslTestServer.PostQuantumGroups), Is.Empty, $"A classical group ranks ahead of X25519MLKEM768. Groups of the client: {groups}");
        }
        else
        {
            Assert.That(offered.Intersect(OpenSslTestServer.PostQuantumGroups), Is.Empty, $"The hybrid support table in OpenSslTestServer says \"{row}\", but the client offers a post-quantum group (groups: {groups}). If the runtime now offers X25519MLKEM768 (for example a backport), update the table. A Groups line or a provider in the OpenSSL configuration of the machine can also add a group.");
        }
    }

    // Runs a call that must fail FailedAttempts times with the same client, and after each one waits until the reader of
    // the trace has the end of that many handshakes. Gets the exceptions, and whether each wait ended in time. The server
    // sends no reply, so a client that accepts the certificate waits for one: each attempt is cancelled after
    // AttemptTimeout.
    private static async Task<(Exception[] Attempts, bool Ended)> FailEachAttemptAsync(OpenSslTestServer server, Func<CancellationToken, Task> call)
    {
        var attempts = new Exception[FailedAttempts];
        bool ended = true;
        for (int i = 0; i < attempts.Length; i++)
        {
            using var timeout = new CancellationTokenSource(AttemptTimeout);
            attempts[i] = Assert.CatchAsync(async () => await call(timeout.Token), $"Attempt {i + 1}: the client accepted the certificate of the test server, which the machine does not trust.");
            ended &= await server.WaitForHandshakesAsync(i + 1);
        }

        return (attempts, ended);
    }

    // A case that expects what a client of the runtime with the default TLS options does on this machine: where it
    // connects, the client must reach Ready; where it does not (a TLS policy of the machine without the TLS version or
    // the group of the server), each of FailedAttempts connections must fail in the TLS handshake, before the
    // certificate, and the server must log a connection that it ended with an error for each of them.
    private static async Task AssertConnectsAsTheRuntimeAsync(TcpConnectionFactory factory, OpenSslTestServer server, bool runtimeConnects)
    {
        if (runtimeConnects)
        {
            using ClickHouseTcpConnection connection = await ConnectAsync(factory, server);
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
            return;
        }

        for (int attempt = 1; attempt <= FailedAttempts; attempt++)
        {
            Exception exception = Assert.CatchAsync(async () => (await factory.CreateAsync(CancellationToken.None)).Dispose(), $"Attempt {attempt}: a client of the runtime with the default TLS options does not connect to this server on this machine, but the client did: it allows a TLS version or a group that the TLS policy of the machine does not allow.");
            Assert.That(FailedInTheHandshake(exception) && !FailedOnTheCertificate(exception), Is.True, $"Attempt {attempt}: a client of the runtime with the default TLS options does not connect to this server on this machine, so the client must fail in the TLS handshake before the certificate. {exception}{Environment.NewLine}openssl s_server stderr:{Environment.NewLine}{server.Errors}");
            Assert.That(await server.WaitForErrorCountAsync(OpenSslTestServer.RefusedHandshake, attempt), Is.True, $"After attempt {attempt}, the server has logged fewer connections that it ended with an error than attempts: an attempt did not reach it. openssl s_server stderr:{Environment.NewLine}{server.Errors}");
        }
    }

    // Each attempt of the client failed on the certificate, after one ClientHello and the key exchange with X25519, and
    // each attempt offered the same groups as the first.
    private static void AssertRefusedTheCertificateAfterX25519(OpenSslTestServer server, Exception[] attempts, bool handshakesEnded)
    {
        IReadOnlyList<int[]> offers = server.ClientHelloGroups;
        Assert.Multiple(() =>
        {
            Assert.That(handshakesEnded, Is.True, $"openssl s_server printed no end of a TLS handshake in 10 s for each attempt: the client sent no Finished. The cause can be a TLS version or a group that the server refuses, or a .NET that checks the certificate inside the handshake (.NET 11 does). {attempts[0]}{Environment.NewLine}openssl s_server stderr:{Environment.NewLine}{server.Errors}");
            for (int i = 0; i < attempts.Length; i++)
            {
                Assert.That(FailedOnTheCertificate(attempts[i]), Is.True, $"Attempt {i + 1} did not fail on the certificate. A timeout or a cancellation means that the client accepted the certificate and waited for a reply, which the server does not send. {attempts[i]}{Environment.NewLine}openssl s_server stderr:{Environment.NewLine}{server.Errors}");
            }

            Assert.That(offers, Has.Count.EqualTo(attempts.Length), "The server did not get one ClientHello for each attempt: one connection each, with an X25519 key share in its first ClientHello.");
            Assert.That(server.ServerHelloGroups, Is.EqualTo(Enumerable.Repeat(OpenSslTestServer.X25519, attempts.Length)), "The key exchange with X25519 did not take place before the certificate in each attempt.");
            Assert.That(offers.Skip(1), Has.All.EqualTo(offers.FirstOrDefault()), $"After a failed handshake, the client offers other groups. ClientHellos: {string.Join(" | ", offers.Select(offer => string.Join(", ", offer)))}");
        });
    }

    private static void AssertFailedOnTheCertificate(OpenSslTestServer server, Exception exception)
        => Assert.That(FailedOnTheCertificate(exception), Is.True, $"The connection did not fail on the certificate. A MinProtocol, MaxProtocol or Groups line or a crypto policy in the OpenSSL configuration of the machine can also stop the handshake before it. {exception}{Environment.NewLine}openssl s_server stderr:{Environment.NewLine}{server.Errors}");

    // The attempt of a client with no TLS option against a TLS 1.2 server: where a client of the runtime with the default
    // TLS options connects, it must fail on the certificate, which the machine does not trust. Where the runtime does not
    // connect (a TLS policy of the machine with no TLS 1.2), it must fail in the handshake before the certificate, and
    // the server must log a connection that it ended with an error for it.
    private static async Task AssertTls12FailureAsTheRuntimeAsync(OpenSslTestServer server, Exception exception, bool runtimeConnects, int attempt)
    {
        if (runtimeConnects)
        {
            Assert.That(FailedOnTheCertificate(exception), Is.True, $"Attempt {attempt}: the connection did not fail on the certificate, but a client of the runtime with the default TLS options connects to this TLS 1.2 server. {exception}{Environment.NewLine}openssl s_server stderr:{Environment.NewLine}{server.Errors}");
        }
        else
        {
            Assert.That(FailedInTheHandshake(exception) && !FailedOnTheCertificate(exception), Is.True, $"Attempt {attempt}: a client of the runtime with the default TLS options does not connect to this TLS 1.2 server on this machine, so the client must fail in the handshake before the certificate: it got to the certificate or failed in another way. {exception}{Environment.NewLine}openssl s_server stderr:{Environment.NewLine}{server.Errors}");
            Assert.That(await server.WaitForErrorCountAsync(OpenSslTestServer.RefusedHandshake, attempt), Is.True, $"After attempt {attempt}, the server has logged fewer connections that it ended with an error than attempts: an attempt did not reach it. openssl s_server stderr:{Environment.NewLine}{server.Errors}");
        }
    }

    // An AuthenticationException (a failed TLS handshake) in the exception or one of its inner exceptions.
    private static bool FailedInTheHandshake(Exception exception)
    {
        for (Exception inner = exception; inner is not null; inner = inner.InnerException)
        {
            if (inner is AuthenticationException)
                return true;
        }

        return false;
    }

    // An AuthenticationException about the certificate, in the exception or one of its inner exceptions. .NET gives its
    // messages in English only.
    private static bool FailedOnTheCertificate(Exception exception)
    {
        for (Exception inner = exception; inner is not null; inner = inner.InnerException)
        {
            if (inner is AuthenticationException && inner.Message.Contains("certificate", StringComparison.OrdinalIgnoreCase))
                return true;
        }

        return false;
    }

    /// <summary>The three ways in which the TLS options of the client check the certificate of the server.</summary>
    public enum Trust
    {
        /// <summary><c>TlsCaCertificatePath</c> pins the certificate of the test server.</summary>
        CaFile,

        /// <summary>
        /// No CA option, so the client takes the trust of the machine, as on ClickHouse Cloud. A <c>ConfigureTls</c>
        /// callback adds only a check that trusts the certificate of the test server.
        /// </summary>
        MachineWithCallback,

        /// <summary><c>TlsAllowInvalidCertificates</c>: the client does not check the certificate.</summary>
        AllowInvalidCertificates,
    }

    /// <summary>What does not match when the client checks the test server with a CA file.</summary>
    public enum CaFileMismatch
    {
        /// <summary>The CA file has a certificate of another authority, with the subject and the names of the server certificate.</summary>
        AnotherAuthority,

        /// <summary>The CA file has the server certificate, but the client expects a server name that the certificate does not have.</summary>
        AnotherServerName,
    }

    // The options come from the connection-string builder, as for a user of the client. The connection pool of
    // ClickHouseTcpClient is not used.
    private TcpConnectionFactory CreateFactory(OpenSslTestServer server, Trust trust)
    {
        ClickHouseTcpClientOptions options = new ClickHouseTcpConnectionStringBuilder
        {
            Host = host,
            Port = server.Port,
            UseTls = true,
            TlsServerName = OpenSslTestServer.ServerName,
            TlsCaCertificatePath = trust == Trust.CaFile ? server.CertificatePath : null,
            TlsAllowInvalidCertificates = trust == Trust.AllowInvalidCertificates,
            DialTimeout = TimeSpan.FromSeconds(30),
        }.ToOptions();
        if (trust == Trust.MachineWithCallback)
        {
            byte[] trusted = server.CertificateData;
            var configure = options.ConfigureTls;
            options = options with
            {
                ConfigureTls = tls =>
                {
                    configure?.Invoke(tls);

                    // A callback of the client would be lost under the one of the test, so the test checks that there
                    // is none. The client sets none when it takes the trust of the machine.
                    if (tls.RemoteCertificateValidationCallback is not null)
                        throw new AssertionException("The TLS options of the client have a certificate validation callback with no CA option, which the test would replace.");
                    tls.RemoteCertificateValidationCallback = (_, certificate, _, _) =>
                        certificate is not null && certificate.GetRawCertData().AsSpan().SequenceEqual(trusted);
                },
            };
        }

        return new TcpConnectionFactory(options);
    }

    private static async Task<ClickHouseTcpConnection> ConnectAsync(TcpConnectionFactory factory, OpenSslTestServer server)
    {
        try
        {
            return await factory.CreateAsync(CancellationToken.None);
        }
        catch (ClickHouseTcpConnectionException e)
        {
            // The client sees only the TLS alert; the server's log says why the handshake failed. The server reads no
            // OpenSSL configuration of the machine, but the client does.
            Assert.Fail($"{e.Message} {e.InnerException?.Message}\nA MinProtocol, MaxProtocol or Groups line or a crypto policy in the OpenSSL configuration of the machine can also stop the client from connecting.\nopenssl s_server stderr:\n{server.Errors}");
            throw;
        }
    }
}

/// <summary>
/// The tests of the hybrid support table and of the reader of the handshake trace in <see cref="OpenSslTestServer"/>.
/// They connect no client, so they run once, not for each host of <see cref="PostQuantumTlsTests"/>.
/// </summary>
[TestFixture]
[Category("PostQuantumTls")]
public class PostQuantumTlsTableAndTraceTests
{
    [Test]
    public async Task Trace_OpenSslClientsWithKnownGroups_RecordsEachHelloInOrder()
    {
        // The other tests read the groups of the client from the trace, so this test checks the reader of the trace
        // with openssl s_client, which offers exactly the groups that it gets, in that order, with a key share for the
        // first one. The lists differ, have more than three groups, and have groups that no other test names. So a
        // reader that mixes the ClientHellos of two connections, keeps only the groups that the tests name, or keeps
        // only the first groups fails. The server selects the group of the first key share that it accepts, so the
        // ServerHellos have groups other than X25519 too. The last client sends its key share for P-521, which the
        // server does not accept, so the server sends a HelloRetryRequest for X448, the one group that they share,
        // and gets a second ClientHello with the same groups.
        // The server gets no reply to send. s_client does not wait for one, and a reply that is still in the input of
        // s_server when the next client connects starts that handshake inside a write, which prints no end of the
        // handshake for WaitForHandshakesAsync.
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519:X448:P-384", Array.Empty<byte>(), traceHandshakes: true);

        await server.ConnectOpenSslClientAsync("X448:P-521:ffdhe8192:X25519");
        await server.ConnectOpenSslClientAsync("P-384:ffdhe3072:X25519:P-256");
        await server.ConnectOpenSslClientAsync("P-521:ffdhe2048:X448:P-256");

        bool ended = await server.WaitForHandshakesAsync(3);
        string recorded = string.Join(" | ", server.ClientHelloGroups.Select(offer => string.Join(", ", offer)));
        Assert.That(ended, Is.True, $"The reader of the trace did not see the end of three handshakes. ClientHellos: {recorded}. ServerHello groups: {string.Join(", ", server.ServerHelloGroups)}. openssl s_server stderr:\n{server.Errors}");

        // The code points: X25519 29, X448 30, P-256 23, P-384 24, P-521 25, ffdhe2048 256, ffdhe3072 257, ffdhe8192 260.
        Assert.Multiple(() =>
        {
            Assert.That(server.ClientHelloGroups, Is.EqualTo(new[]
            {
                new[] { 30, 25, 260, 29 },
                new[] { 24, 257, 29, 23 },
                new[] { 25, 256, 30, 23 },
                new[] { 25, 256, 30, 23 },
            }));
            Assert.That(server.ServerHelloGroups, Is.EqualTo(new[] { 30, 24, 30, 30 }));
        });
    }

    [Test]
    public void HandshakeTrace_OpenSsl30TraceOfAHybridOffer_ReadsTheCodePointOfTheUnknownGroup()
    {
        // An openssl command that is older than the runtime names a group that it does not know "UNKNOWN", and the
        // reader must still read its code point: else a runtime that the table marks "no" and that offers the hybrid
        // group (a backport) passes the table check. No CI runner has such an older command, so this is an excerpt of a
        // real trace: openssl 3.0.2 s_server -groups X25519 -trace, for openssl 3.5.5 s_client -groups
        // X25519MLKEM768:X25519:P-256, up to the second ServerHello. It keeps each record and its header (also the
        // ChangeCipherSpec record of the client, which has no message), the ClientHello extensions with entries that
        // end with a number in parentheses (of signature_algorithms, only two entries), and the key_share of each
        // ServerHello; other lines of the messages are left out, and the long hex values are cut. The client sends its
        // key share for X25519MLKEM768, so the server sends a HelloRetryRequest for X25519.
        var trace = new OpenSslTestServer.HandshakeTrace();
        foreach (string line in OpenSsl30TraceOfAHybridOffer.ReplaceLineEndings("\n").Split('\n'))
        {
            trace.Read(line);
        }

        Assert.Multiple(() =>
        {
            Assert.That(trace.ClientHelloGroups, Is.EqualTo(new[]
            {
                new[] { OpenSslTestServer.X25519MLKEM768, OpenSslTestServer.X25519, 23 },
                new[] { OpenSslTestServer.X25519MLKEM768, OpenSslTestServer.X25519, 23 },
            }));
            Assert.That(trace.ServerHelloGroups, Is.EqualTo(new[] { OpenSslTestServer.X25519, OpenSslTestServer.X25519 }));
        });
    }

    // A number that is not an OpenSSL release that the table knows fails every test that reads the table. A "no" for
    // it would let a runtime with the hybrid group turned off pass the hybrid cases with a classical group.
    [TestCase(0L)]
    [TestCase(-1L)]
    [TestCase(0x0FFFFFFFL)]
    [TestCase(0x10102000L)]
    [TestCase(0x1FFFFFFFL)]
    [TestCase(0x20000000L)]
    [TestCase(0x30000001L)]
    [TestCase(0x30001000L)]
    [TestCase(0x100000000L)]
    public void TableSaysHybrid_NumberThatIsNoRelease_FailsAndSaysToUpdateTheTable(long version)
    {
        var exception = Assert.Throws<AssertionException>(() => OpenSslTestServer.TableSaysHybrid(version, null, out _));
        Assert.That(exception.Message, Does.Contain("Update the table"));
    }

    [Test]
    public void TableSaysHybrid_OpenSsl111_IsTheOldestRow()
    {
        bool tableSaysHybrid = OpenSslTestServer.TableSaysHybrid(0x1010100FL, null, out string row);

        Assert.That(tableSaysHybrid, Is.False, row);
        Assert.That(row, Does.StartWith("runtime OpenSSL 1.1.1 (0x1010100F): no"));
    }

    // 1.1.1w, 3.0.2, 3.4.1, 3.5.5 and 4.0.0.
    [TestCase(0x1010117FL, false)]
    [TestCase(0x30000020L, false)]
    [TestCase(0x30400010L, false)]
    [TestCase(0x30500050L, true)]
    [TestCase(0x40000000L, true)]
    public void TableSaysHybrid_Release_HasARow(long version, bool expected)
    {
        Assert.That(OpenSslTestServer.TableSaysHybrid(version, null, out string row), Is.EqualTo(expected), row);
    }

    // The table check and most test servers need TLS 1.3, so the tests skip on OpenSSL 1.0 and 1.1.0. A version below 1.0 is not a
    // release, so the tests run and the table check fails on it.
    [TestCase(0x1000214FL, true)]
    [TestCase(0x1010007FL, true)]
    [TestCase(0x1010100FL, false)]
    [TestCase(0x30000020L, false)]
    [TestCase(0L, false)]
    public void HasNoTls13_OpenSslVersion_IsTrueOnlyForReleasesBefore111(long version, bool expected)
    {
        Assert.That(OpenSslTestServer.HasNoTls13(version), Is.EqualTo(expected));
    }

    // A CI lane that sets the variable to classical checks the "no" row. On a runtime with the "yes" row, the tests that
    // read the table fail there, so a new runner of the lane does not leave the "no" row unchecked with no failure.
    // OpenSSL 3.5.5 and 4.0.0.
    [TestCase(0x30500050L, "classical")]
    [TestCase(0x30500050L, "Classical")]
    [TestCase(0x40000000L, "classical")]
    public void TableSaysHybrid_YesRowInAClassicalLane_Fails(long version, string requirement)
    {
        var exception = Assert.Throws<AssertionException>(() => OpenSslTestServer.TableSaysHybrid(version, requirement, out _));
        Assert.That(exception.Message, Does.Contain("must check the \"no\" row").And.Contain($"(0x{version:X}): yes"));
    }

    // OpenSSL 3.0.2 (0x30000020) and 3.5.5 (0x30500050).
    [TestCase(0x30000020L, "classical", false)]
    [TestCase(0x30500050L, "true", true)]
    [TestCase(0x30000020L, "true", false)]
    [TestCase(0x30500050L, null, true)]
    [TestCase(0x30500050L, "", true)]
    public void TableSaysHybrid_OtherLanes_GivesTheRow(long version, string requirement, bool expected)
    {
        Assert.That(OpenSslTestServer.TableSaysHybrid(version, requirement, out string row), Is.EqualTo(expected), row);
    }

    // The trace excerpt of HandshakeTrace_OpenSsl30TraceOfAHybridOffer_ReadsTheCodePointOfTheUnknownGroup.
    private const string OpenSsl30TraceOfAHybridOffer = """
        Using default temp DH parameters
        ACCEPT
        Received Record
        Header:
          Version = TLS 1.0 (0x301)
          Content Type = Handshake (22)
          Length = 1427
            ClientHello, Length=1423
              client_version=0x303 (TLS 1.2)
              compression_methods (len=1)
                No Compression (0x00)
              extensions, length = 1344
                extension_type=server_name(0), length=14
                  0000 - 00 0c 00 00 09 6c 6f 63-61 6c 68 6f 73 74      .....localhost
                extension_type=ec_point_formats(11), length=4
                  uncompressed (0)
                  ansiX962_compressed_prime (1)
                  ansiX962_compressed_char2 (2)
                extension_type=supported_groups(10), length=8
                  UNKNOWN (4588)
                  ecdh_x25519 (29)
                  secp256r1 (P-256) (23)
                extension_type=signature_algorithms(13), length=42
                  UNKNOWN (0x0905)
                  ecdsa_secp256r1_sha256 (0x0403)
                extension_type=supported_versions(43), length=3
                  TLS 1.3 (772)
                extension_type=psk_key_exchange_modes(45), length=2
                  psk_dhe_ke (1)
                extension_type=key_share(51), length=1222
                    NamedGroup: UNKNOWN (4588)
                    key_exchange:  (len=1216): B3A5AC0FF0A6A74BAD6E3CC97049A097
                extension_type=UNKNOWN(27), length=5
                  0000 - 04 00 01 00 03                                 .....

        Sent Record
        Header:
          Version = TLS 1.2 (0x303)
          Content Type = Handshake (22)
          Length = 88
            ServerHello, Length=84
              server_version=0x303 (TLS 1.2)
              extensions, length = 12
                extension_type=supported_versions(43), length=2
                    TLS 1.3 (772)
                extension_type=key_share(51), length=2
                    NamedGroup: ecdh_x25519 (29)

        Sent Record
        Header:
          Version = TLS 1.2 (0x303)
          Content Type = ChangeCipherSpec (20)
          Length = 1
            change_cipher_spec (1)

        Received Record
        Header:
          Version = TLS 1.2 (0x303)
          Content Type = ChangeCipherSpec (20)
          Length = 1
        Received Record
        Header:
          Version = TLS 1.2 (0x303)
          Content Type = Handshake (22)
          Length = 243
            ClientHello, Length=239
              client_version=0x303 (TLS 1.2)
              extensions, length = 160
                extension_type=server_name(0), length=14
                  0000 - 00 0c 00 00 09 6c 6f 63-61 6c 68 6f 73 74      .....localhost
                extension_type=ec_point_formats(11), length=4
                  uncompressed (0)
                  ansiX962_compressed_prime (1)
                  ansiX962_compressed_char2 (2)
                extension_type=supported_groups(10), length=8
                  UNKNOWN (4588)
                  ecdh_x25519 (29)
                  secp256r1 (P-256) (23)
                extension_type=supported_versions(43), length=3
                  TLS 1.3 (772)
                extension_type=key_share(51), length=38
                    NamedGroup: ecdh_x25519 (29)
                    key_exchange:  (len=32): 3D75B811A63F55F8CAB309DBE8E5BAA8

        Sent Record
        Header:
          Version = TLS 1.2 (0x303)
          Content Type = Handshake (22)
          Length = 122
            ServerHello, Length=118
              server_version=0x303 (TLS 1.2)
              extensions, length = 46
                extension_type=supported_versions(43), length=2
                    TLS 1.3 (772)
                extension_type=key_share(51), length=36
                    NamedGroup: ecdh_x25519 (29)
                    key_exchange:  (len=32): 5067FA23C7A030E9820884C4A9CBF25C

        """;
}
