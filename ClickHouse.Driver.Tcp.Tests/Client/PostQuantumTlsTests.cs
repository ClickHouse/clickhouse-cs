using System;
using System.Threading;
using System.Threading.Tasks;
using ClickHouse.Driver.Tcp.Client;
using ClickHouse.Driver.Tcp.Protocol;
using ClickHouse.Driver.Tcp.Tests.Utilities;

namespace ClickHouse.Driver.Tcp.Tests.Client;

/// <summary>
/// The client takes its TLS key exchange from the system OpenSSL and sets no groups. These tests connect it to a
/// server that accepts only one group, and to a server that accepts X25519 and the hybrid post-quantum group. A change
/// in the client or in the platform that removes the hybrid group, or that prefers X25519 to it, fails here. With
/// OpenSSL 3.0 the client cannot offer X25519MLKEM768, so those cases are skipped there (see
/// <see cref="OpenSslTestServer.RequiredVariable"/>).
/// </summary>
[TestFixture]
[Category("PostQuantumTls")]
public class PostQuantumTlsTests
{
    [TestCase("X25519MLKEM768")]
    [TestCase("X25519")]
    public async Task CreateAsync_ServerAcceptsOneKeyExchangeGroup_ReachesReady(string group)
    {
        // The server answers the native Hello inside the tunnel, so the connection completes as against ClickHouse.
        byte[] hello = await FakeConnectionFactory.ServerHelloBytesAsync(CancellationToken.None);
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync(group, hello);

        using var factory = new TcpConnectionFactory(new ClickHouseTcpClientOptions
        {
            Host = "127.0.0.1",
            Port = server.Port,
            UseTls = true,
            TlsServerName = OpenSslTestServer.ServerName,
            TlsCaCertificatePath = server.CertificatePath,
            DialTimeout = TimeSpan.FromSeconds(30),
        });

        ClickHouseTcpConnection connection = null;
        try
        {
            connection = await factory.CreateAsync(CancellationToken.None);
        }
        catch (ClickHouseTcpConnectionException e)
        {
            // The client sees only the TLS alert; the server's log says why the handshake failed.
            Assert.Fail($"{e.Message} {e.InnerException?.Message}\nopenssl s_server stderr:\n{server.Errors}");
        }

        using (connection)
        {
            Assert.Multiple(() =>
            {
                Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
                Assert.That(connection.Server.ServerName, Is.EqualTo("ClickHouse"));
            });
        }
    }

    [Test]
    public async Task CreateAsync_ServerAcceptsX25519AndHybrid_NegotiatesHybridInOneServerHello()
    {
        // The server lists X25519 first and selects the group of the first key share of the client that it accepts.
        // So it selects X25519MLKEM768 only if the client sends that key share first. A client that prefers X25519
        // gets X25519, and a client that sends no X25519MLKEM768 key share gets a HelloRetryRequest (a second
        // ServerHello). A client can also rank X25519 first and send only the hybrid key share; a server that follows
        // the ranking of the client then selects X25519, so the ranking is checked too.
        byte[] hello = await FakeConnectionFactory.ServerHelloBytesAsync(CancellationToken.None);
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519:X25519MLKEM768", hello, traceHandshakes: true);

        using var factory = new TcpConnectionFactory(new ClickHouseTcpClientOptions
        {
            Host = "127.0.0.1",
            Port = server.Port,
            UseTls = true,
            TlsServerName = OpenSslTestServer.ServerName,
            TlsCaCertificatePath = server.CertificatePath,
            DialTimeout = TimeSpan.FromSeconds(30),
        });

        ClickHouseTcpConnection connection = null;
        try
        {
            connection = await factory.CreateAsync(CancellationToken.None);
        }
        catch (ClickHouseTcpConnectionException e)
        {
            Assert.Fail($"{e.Message} {e.InnerException?.Message}\nopenssl s_server stderr:\n{server.Errors}");
        }

        using (connection)
        {
            Assert.Multiple(() =>
            {
                Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
                Assert.That(server.ServerHelloGroups, Is.EqualTo(new[] { "X25519MLKEM768" }));
                Assert.That(server.ClientGroups, Has.Count.EqualTo(1));
                string offered = string.Join(" | ", server.ClientGroups);
                Assert.That(RankOf(offered, "X25519MLKEM768"), Is.LessThan(int.MaxValue), $"groups of the client: {offered}");
                Assert.That(RankOf(offered, "X25519MLKEM768"), Is.LessThan(RankOf(offered, "X25519")), $"groups of the client: {offered}");
            });
        }
    }

    // The position of the group in a colon-separated list of OpenSSL group names. A group that is not in the list
    // ranks last (int.MaxValue). OpenSSL prints X25519 as "x25519", so the comparison ignores case.
    private static int RankOf(string groups, string group)
    {
        int rank = Array.FindIndex(groups.Split(':'), name => string.Equals(name, group, StringComparison.OrdinalIgnoreCase));
        return rank < 0 ? int.MaxValue : rank;
    }
}
