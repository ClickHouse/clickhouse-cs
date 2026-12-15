using System;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.Tests.Utilities;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Http;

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
    private static readonly byte[] PingReply = Encoding.ASCII.GetBytes(
        "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nOk.\n");

    [Test]
    public async Task PingAsync_DefaultSettings_OffersHybridAsTheSupportTableSays()
    {
        // Every runtime of the table offers X25519, so the handshake completes, and the first ClientHello is the
        // default offer of the client. The trace gives the code points, so an openssl command that is older than the
        // runtime can read the offer too.
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519", PingReply, traceHandshakes: true);
        bool tableSaysHybrid = OpenSslTestServer.TableSaysHybrid(out string row);

        using var client = CreateClient(server);
        bool connected = await client.PingAsync();

        Assert.That(connected, Is.True, $"openssl s_server stderr:\n{server.Errors}");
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
    public async Task PingAsync_ServerAcceptsOnlyX25519_Connects()
    {
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519", PingReply);

        using var client = CreateClient(server);
        bool connected = await client.PingAsync();

        Assert.That(connected, Is.True, $"openssl s_server stderr:\n{server.Errors}");
    }

    [Test]
    public async Task PingAsync_ServerAcceptsOnlyHybrid_ConnectsIfTheRuntimeOffersHybrid()
    {
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519MLKEM768", PingReply);
        bool tableSaysHybrid = OpenSslTestServer.TableSaysHybrid(out string row);
        if (!tableSaysHybrid)
            OpenSslTestServer.FailIfHybridIsRequired(row);

        using var client = CreateClient(server);
        bool connected = await client.PingAsync();

        if (tableSaysHybrid)
        {
            Assert.That(connected, Is.True, $"openssl s_server stderr:\n{server.Errors}");
        }
        else
        {
            // The server refuses a ClientHello that has no group in common with it, with this OpenSSL reason.
            Assert.That(connected, Is.False, $"The hybrid support table in OpenSslTestServer says \"{row}\", but the client connected to a server that accepts only X25519MLKEM768. The runtime has hybrid support now: update the table.");
            Assert.That(await server.WaitForErrorAsync("no suitable key share"), Is.True, $"openssl s_server stderr:\n{server.Errors}");
        }
    }

    [Test]
    public async Task PingAsync_ServerAcceptsX25519AndHybrid_NegotiatesHybridIfTheRuntimeOffersIt()
    {
        // The server lists X25519 first and selects the group of the first key share of the client that it accepts.
        // So it selects X25519MLKEM768 only if the client sends that key share first. A client that prefers X25519
        // gets X25519, and a client that sends no X25519MLKEM768 key share gets a HelloRetryRequest (a second
        // ServerHello). A client can also rank X25519 first and send only the hybrid key share; a server that follows
        // the ranking of the client then selects X25519, so the ranking is checked too. A runtime that the table marks
        // "no" must get X25519 in one ServerHello.
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519:X25519MLKEM768", PingReply, traceHandshakes: true);
        bool tableSaysHybrid = OpenSslTestServer.TableSaysHybrid(out string row);
        if (!tableSaysHybrid)
            OpenSslTestServer.FailIfHybridIsRequired(row);

        using var client = CreateClient(server);
        bool connected = await client.PingAsync();

        Assert.Multiple(() =>
        {
            Assert.That(connected, Is.True, $"openssl s_server stderr:\n{server.Errors}");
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

    // The HTTP client has no option for a private CA, so the tests turn validation off. The validation callback does
    // not change the key exchange.
    private static ClickHouseClient CreateClient(OpenSslTestServer server) => new(new ClickHouseClientSettings
    {
        Host = "127.0.0.1",
        Port = (ushort)server.Port,
        Protocol = "https",
        SkipServerCertificateValidation = true,
    });

    // The position of the group in a colon-separated list of OpenSSL group names. A group that is not in the list
    // ranks last (int.MaxValue). OpenSSL prints X25519 as "x25519", so the comparison ignores case.
    private static int RankOf(string groups, string group)
    {
        int rank = Array.FindIndex(groups.Split(':'), name => string.Equals(name, group, StringComparison.OrdinalIgnoreCase));
        return rank < 0 ? int.MaxValue : rank;
    }
}
