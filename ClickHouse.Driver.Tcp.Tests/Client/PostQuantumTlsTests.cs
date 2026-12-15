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
/// server that accepts only one group, and to a server that accepts X25519 and the hybrid post-quantum group. A change
/// in the client or in the platform that removes the hybrid group, or that prefers X25519 to it, fails here. A table in
/// <see cref="OpenSslTestServer"/> says on which runtime OpenSSL the client offers X25519MLKEM768. One test compares it
/// with the ClientHello of the client. On a runtime that the table marks "no", the hybrid cases check that the client
/// does not negotiate the hybrid group; they need an <c>openssl</c> command of 3.5 or later, so they skip where the
/// command is older (see <see cref="OpenSslTestServer.RequiredVariable"/>).
/// </summary>
[TestFixture]
[Category("PostQuantumTls")]
public class PostQuantumTlsTests
{
    [Test]
    public async Task CreateAsync_DefaultSettings_OffersHybridAsTheSupportTableSays()
    {
        // Every runtime of the table offers X25519, so the handshake completes, and the first ClientHello is the
        // default offer of the client. The trace gives the code points, so an openssl command that is older than the
        // runtime can read the offer too.
        byte[] hello = await FakeConnectionFactory.ServerHelloBytesAsync(CancellationToken.None);
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519", hello, traceHandshakes: true);
        bool tableSaysHybrid = OpenSslTestServer.TableSaysHybrid(out string row);

        using var factory = CreateFactory(server);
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
            Assert.That(offered.Intersect(OpenSslTestServer.PostQuantumGroups), Is.Empty, $"The hybrid support table in OpenSslTestServer says \"{row}\", but the client offers a post-quantum group (groups: {groups}). The runtime has hybrid support now: update the table.");
        }
    }

    [Test]
    public async Task CreateAsync_ServerAcceptsOnlyX25519_ReachesReady()
    {
        // The server answers the native Hello inside the tunnel, so the connection completes as against ClickHouse.
        byte[] hello = await FakeConnectionFactory.ServerHelloBytesAsync(CancellationToken.None);
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519", hello);

        using var factory = CreateFactory(server);
        using ClickHouseTcpConnection connection = await ConnectAsync(factory, server);

        Assert.Multiple(() =>
        {
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
            Assert.That(connection.Server.ServerName, Is.EqualTo("ClickHouse"));
        });
    }

    [Test]
    public async Task CreateAsync_ServerAcceptsOnlyHybrid_ReachesReadyIfTheRuntimeOffersHybrid()
    {
        byte[] hello = await FakeConnectionFactory.ServerHelloBytesAsync(CancellationToken.None);
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519MLKEM768", hello);
        bool tableSaysHybrid = OpenSslTestServer.TableSaysHybrid(out string row);
        if (!tableSaysHybrid)
            OpenSslTestServer.FailIfHybridIsRequired(row);

        using var factory = CreateFactory(server);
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

    [Test]
    public async Task CreateAsync_ServerAcceptsX25519AndHybrid_NegotiatesHybridIfTheRuntimeOffersIt()
    {
        // The server lists X25519 first and selects the group of the first key share of the client that it accepts.
        // So it selects X25519MLKEM768 only if the client sends that key share first. A client that prefers X25519
        // gets X25519, and a client that sends no X25519MLKEM768 key share gets a HelloRetryRequest (a second
        // ServerHello). A client can also rank X25519 first and send only the hybrid key share; a server that follows
        // the ranking of the client then selects X25519, so the ranking is checked too. A runtime that the table marks
        // "no" must get X25519 in one ServerHello.
        byte[] hello = await FakeConnectionFactory.ServerHelloBytesAsync(CancellationToken.None);
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519:X25519MLKEM768", hello, traceHandshakes: true);
        bool tableSaysHybrid = OpenSslTestServer.TableSaysHybrid(out string row);
        if (!tableSaysHybrid)
            OpenSslTestServer.FailIfHybridIsRequired(row);

        using var factory = CreateFactory(server);
        using ClickHouseTcpConnection connection = await ConnectAsync(factory, server);

        Assert.Multiple(() =>
        {
            Assert.That(connection.State, Is.EqualTo(TcpConnectionState.Ready));
            Assert.That(server.ClientGroups, Has.Count.EqualTo(1));
            string offered = string.Join(" | ", server.ClientGroups);
            if (tableSaysHybrid)
            {
                Assert.That(server.ServerHelloGroups, Is.EqualTo(new[] { OpenSslTestServer.X25519MLKEM768 }));
                Assert.That(RankOf(offered, "X25519MLKEM768"), Is.LessThan(int.MaxValue), $"groups of the client: {offered}");
                Assert.That(RankOf(offered, "X25519MLKEM768"), Is.LessThan(RankOf(offered, "X25519")), $"groups of the client: {offered}");
            }
            else
            {
                Assert.That(server.ServerHelloGroups, Is.EqualTo(new[] { OpenSslTestServer.X25519 }), $"The hybrid support table in OpenSslTestServer says \"{row}\". Groups of the client: {offered}");
            }
        });
    }

    private static TcpConnectionFactory CreateFactory(OpenSslTestServer server) => new(new ClickHouseTcpClientOptions
    {
        Host = "127.0.0.1",
        Port = server.Port,
        UseTls = true,
        TlsServerName = OpenSslTestServer.ServerName,
        TlsCaCertificatePath = server.CertificatePath,
        DialTimeout = TimeSpan.FromSeconds(30),
    });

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

    // The position of the group in a colon-separated list of OpenSSL group names. A group that is not in the list
    // ranks last (int.MaxValue). OpenSSL prints X25519 as "x25519", so the comparison ignores case.
    private static int RankOf(string groups, string group)
    {
        int rank = Array.FindIndex(groups.Split(':'), name => string.Equals(name, group, StringComparison.OrdinalIgnoreCase));
        return rank < 0 ? int.MaxValue : rank;
    }
}
