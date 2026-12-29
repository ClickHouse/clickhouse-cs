using System.Threading;
using System.Threading.Tasks;
using ClickHouse.Driver.Tcp.Client;
using ClickHouse.Driver.Tcp.Tests.Utilities;

namespace ClickHouse.Driver.Tcp.Tests.Client;

/// <summary>
/// The client sets no TLS key-exchange groups, so it uses the groups of the runtime. With OpenSSL 3.5 or later, these
/// include the hybrid post-quantum group X25519MLKEM768.
/// </summary>
[TestFixture]
[Category("PostQuantumTls")]
public class PostQuantumTlsTests
{
    [Test]
    public async Task GetServerInfoAsync_ServerAcceptsOnlyX25519MLKEM768_ReturnsTheServerHello()
    {
        // The server sends the native Hello of a ClickHouse server, so the connection completes.
        byte[] hello = await FakeConnectionFactory.ServerHelloBytesAsync(CancellationToken.None);
        await using OpenSslTestServer server = await OpenSslTestServer.StartAsync(hello);

        // The certificate of the test server is self-signed. The check of the certificate does not change the key
        // exchange.
        await using var client = new ClickHouseTcpClient($"Host=127.0.0.1;Port={server.Port};UseTls=true;TlsAllowInvalidCertificates=true");

        ClickHouseTcpServerInfo info = await client.GetServerInfoAsync();

        Assert.That(info.Name, Is.EqualTo("ClickHouse"), $"openssl s_server stderr:\n{server.Errors}");
    }
}
