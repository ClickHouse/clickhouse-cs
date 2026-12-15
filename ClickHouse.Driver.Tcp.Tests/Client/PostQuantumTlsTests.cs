using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using ClickHouse.Driver.Tcp.Client;
using ClickHouse.Driver.Tcp.Protocol;
using ClickHouse.Driver.Tcp.Tests.Utilities;

namespace ClickHouse.Driver.Tcp.Tests.Client;

/// <summary>
/// The client takes its TLS key exchange from the system OpenSSL and sets no groups. These tests connect it to a
/// server that accepts only one group, and to a server that accepts classical groups and the hybrid post-quantum group.
/// A change in the client or in the platform that removes the hybrid group, or that prefers a classical group to it,
/// fails here. A table in <see cref="OpenSslTestServer"/> says on which runtime OpenSSL the client offers
/// X25519MLKEM768, and one test compares it with the ClientHello of the client. The tests read the ClientHellos from
/// the trace of the server, and one test checks that reader with the known ClientHellos of <c>openssl s_client</c>.
/// The hybrid cases need an <c>openssl</c> command of 3.5 or later, and skip where it is older (see
/// <see cref="OpenSslTestServer.RequiredVariable"/>). On a runtime that the table marks "no", they check that the client
/// does not negotiate the hybrid group. The options come from <see cref="ClickHouseTcpConnectionStringBuilder.ToOptions"/>.
/// Each case runs with each <see cref="Trust"/>: <see cref="ClickHouseTcpConnectionStringBuilder.TlsCaCertificatePath"/>,
/// no CA option (the trust of the machine, as on ClickHouse Cloud) with a
/// <see cref="ClickHouseTcpClientOptions.ConfigureTls"/> callback that trusts only the certificate of the test server, and
/// <see cref="ClickHouseTcpConnectionStringBuilder.TlsAllowInvalidCertificates"/>.
/// </summary>
[TestFixture]
[Category("PostQuantumTls")]
public class PostQuantumTlsTests
{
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
        int[] offered = server.ClientHelloGroups[0];
        string groups = string.Join(", ", offered);

        // The handshake used X25519, so a list without it was not read correctly from the trace.
        Assert.That(offered, Does.Contain(OpenSslTestServer.X25519), $"groups of the client: {groups}");
        if (tableSaysHybrid)
        {
            Assert.That(offered, Does.Contain(OpenSslTestServer.X25519MLKEM768), $"The hybrid support table in OpenSslTestServer says \"{row}\", but the client does not offer X25519MLKEM768 (groups: {groups}). Update the table if the runtime changed. A Groups line or a crypto policy in the OpenSSL configuration of the machine also removes the group.");
        }
        else
        {
            Assert.That(offered.Intersect(OpenSslTestServer.PostQuantumGroups), Is.Empty, $"The hybrid support table in OpenSslTestServer says \"{row}\", but the client offers a post-quantum group (groups: {groups}). If the runtime now offers X25519MLKEM768 (for example a backport), update the table. A Groups line or a provider in the OpenSSL configuration of the machine can also add a group.");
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
    public async Task CreateAsync_ServerAcceptsOnlyP256_ReachesReady(Trust trust)
    {
        // A server that accepts only NIST groups (for example in FIPS mode) needs P-256 in the offer of the client.
        byte[] hello = await FakeConnectionFactory.ServerHelloBytesAsync(CancellationToken.None);
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("P-256", hello);

        using var factory = CreateFactory(server, trust);
        using ClickHouseTcpConnection connection = await ConnectAsync(factory, server);

        Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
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
                Assert.That(connection, Is.Null, $"The hybrid support table in OpenSslTestServer says \"{row}\", but the client connected to a server that accepts only X25519MLKEM768. The runtime has hybrid support now: update the table.");
            }

            // The server refuses a ClientHello that has no group in common with it, with this OpenSSL reason.
            Assert.That(await server.WaitForErrorAsync("no suitable key share"), Is.True, $"openssl s_server stderr:\n{server.Errors}");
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
            Assert.That(server.ServerHelloGroups, Is.EqualTo(new[] { OpenSslTestServer.X25519 }), $"The hybrid support table in OpenSslTestServer says \"{row}\". Groups of the client: {groups}");
        }
    }

    [Test]
    public async Task Trace_OpenSslClientsWithKnownGroups_RecordsEachHelloInOrder()
    {
        // The other tests read the groups of the client from the trace, so this test checks the reader of the trace
        // with openssl s_client, which offers exactly the groups that it gets, in that order. The lists differ, have
        // more than three groups, and have groups that no other test names. So a reader that mixes the ClientHellos of
        // two connections, keeps only the groups that the tests name, or keeps only the first groups fails. The last
        // client sends its key share for X448, which the server does not accept, so the server sends a
        // HelloRetryRequest and gets a second ClientHello with the same groups.
        // The server gets no reply to send. s_client does not wait for one, and a reply that is still in the input of
        // s_server when the next client connects starts that handshake inside a write, which prints no end of the
        // handshake for WaitForHandshakesAsync.
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519", Array.Empty<byte>(), traceHandshakes: true);

        await server.ConnectOpenSslClientAsync("X25519:X448:P-521:ffdhe8192");
        await server.ConnectOpenSslClientAsync("X25519:ffdhe3072:P-384:P-256:X448");
        await server.ConnectOpenSslClientAsync("X448:P-384:X25519:ffdhe2048");

        string recorded = string.Join(" | ", server.ClientHelloGroups.Select(offer => string.Join(", ", offer)));
        Assert.That(await server.WaitForHandshakesAsync(3), Is.True, $"The reader of the trace did not see the end of three handshakes. ClientHellos: {recorded}. ServerHello groups: {string.Join(", ", server.ServerHelloGroups)}. openssl s_server stderr:\n{server.Errors}");

        // The code points: X25519 29, X448 30, P-256 23, P-384 24, P-521 25, ffdhe2048 256, ffdhe3072 257, ffdhe8192 260.
        Assert.Multiple(() =>
        {
            Assert.That(server.ClientHelloGroups, Is.EqualTo(new[]
            {
                new[] { 29, 30, 25, 260 },
                new[] { 29, 257, 24, 23, 30 },
                new[] { 30, 24, 29, 256 },
                new[] { 30, 24, 29, 256 },
            }));
            Assert.That(server.ServerHelloGroups, Is.EqualTo(new[] { 29, 29, 29, 29 }));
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
        var exception = Assert.Throws<AssertionException>(() => OpenSslTestServer.TableSaysHybrid(version, out _));
        Assert.That(exception.Message, Does.Contain("Update the table"));
    }

    [Test]
    public void TableSaysHybrid_OpenSsl111_IsTheOldestRow()
    {
        bool tableSaysHybrid = OpenSslTestServer.TableSaysHybrid(0x1010100FL, out string row);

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
        Assert.That(OpenSslTestServer.TableSaysHybrid(version, out string row), Is.EqualTo(expected), row);
    }

    // The test server accepts only TLS 1.3, so the tests skip on OpenSSL 1.0 and 1.1.0. A version below 1.0 is not a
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

    // The options come from the connection-string builder, as for a user of the client. The connection pool of
    // ClickHouseTcpClient is not used.
    private static TcpConnectionFactory CreateFactory(OpenSslTestServer server, Trust trust)
    {
        ClickHouseTcpClientOptions options = new ClickHouseTcpConnectionStringBuilder
        {
            Host = "127.0.0.1",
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
            // The client sees only the TLS alert; the server's log says why the handshake failed.
            Assert.Fail($"{e.Message} {e.InnerException?.Message}\nopenssl s_server stderr:\n{server.Errors}");
            throw;
        }
    }
}
