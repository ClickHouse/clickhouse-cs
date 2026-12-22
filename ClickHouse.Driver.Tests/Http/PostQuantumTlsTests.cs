using System.Text;
using System.Threading.Tasks;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.Tests.Utilities;

namespace ClickHouse.Driver.Tests.Http;

/// <summary>
/// The client sets no TLS key-exchange groups, so it uses the groups of the runtime. With OpenSSL 3.5 or later, these
/// include the hybrid post-quantum group X25519MLKEM768.
/// </summary>
[TestFixture]
[Category("PostQuantumTls")]
public class PostQuantumTlsTests
{
    private static readonly byte[] PingReply = Encoding.ASCII.GetBytes("HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nOk.\n");

    [Test]
    public async Task PingAsync_ServerAcceptsOnlyX25519MLKEM768_Connects()
    {
        await using OpenSslTestServer server = await OpenSslTestServer.StartAsync(PingReply);

        // The certificate of the test server is self-signed. The check of the certificate does not change the key
        // exchange.
        using var client = new ClickHouseClient(new ClickHouseClientSettings
        {
            Host = "127.0.0.1",
            Port = (ushort)server.Port,
            Protocol = "https",
            SkipServerCertificateValidation = true,
        });

        bool connected = await client.PingAsync();

        Assert.That(connected, Is.True, $"The client did not complete a TLS 1.3 handshake with X25519MLKEM768. openssl s_server stderr:\n{server.Errors}");
    }
}
