using System.Text;
using System.Threading.Tasks;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.Tests.Utilities;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Http;

/// <summary>
/// The client takes its TLS key exchange from the system OpenSSL and sets no groups. These tests connect it to a
/// server that accepts only one group, so a change in the client or in the platform that removes the hybrid
/// post-quantum group fails here. With OpenSSL 3.0 the client cannot connect to the X25519MLKEM768 server, so that
/// case is skipped there (see <see cref="OpenSslTestServer.RequiredVariable"/>).
/// </summary>
[TestFixture]
[Category("PostQuantumTls")]
public class PostQuantumTlsTests
{
    private static readonly byte[] PingReply = Encoding.ASCII.GetBytes(
        "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nOk.\n");

    [TestCase("X25519MLKEM768")]
    [TestCase("X25519")]
    public async Task PingAsync_ServerAcceptsOneKeyExchangeGroup_Connects(string group)
    {
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync(group, PingReply);

        // The HTTP client has no option for a private CA, so the test turns validation off. The validation callback
        // does not change the key exchange.
        using var client = new ClickHouseClient(new ClickHouseClientSettings
        {
            Host = "127.0.0.1",
            Port = (ushort)server.Port,
            Protocol = "https",
            SkipServerCertificateValidation = true,
        });

        bool connected = await client.PingAsync();

        Assert.That(connected, Is.True, $"openssl s_server stderr:\n{server.Errors}");
    }
}
