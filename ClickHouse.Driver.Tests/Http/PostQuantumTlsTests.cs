using System;
using System.Linq;
using System.Net.Http;
using System.Reflection;
using System.Security.Authentication;
using System.Text;
using System.Threading.Tasks;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.Http;
using ClickHouse.Driver.Tests.Utilities;
using Microsoft.Extensions.DependencyInjection;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Http;

/// <summary>
/// The client takes its TLS key exchange from the system OpenSSL and sets no groups. These tests connect it to a
/// server that accepts only one group, and to a server that accepts classical groups and the hybrid post-quantum group.
/// A change in the client or in the platform that removes the hybrid group, or that prefers a classical group to it,
/// fails here. A table in <see cref="OpenSslTestServer"/> says on which runtime OpenSSL the client offers
/// X25519MLKEM768, and one test compares it with the ClientHello of the client. The tests read the ClientHellos from
/// the trace of the server, and one test checks that reader with the known ClientHellos of <c>openssl s_client</c>.
/// The hybrid cases need an <c>openssl</c> command of 3.5 or later, and skip where it is older (see
/// <see cref="OpenSslTestServer.RequiredVariable"/>). On a runtime that the table marks "no", they check that the client
/// does not negotiate the hybrid group. Each case runs on the HTTP client factory that the client makes for itself, with
/// certificate validation and with <see cref="ClickHouseClientSettings.SkipServerCertificateValidation"/>. One case uses
/// the client with no TLS option, which must refuse the certificate of the test server after the key exchange, and one
/// the data source of <c>AddClickHouseDataSource</c>, which makes its own <c>HttpClientHandler</c>. Both also run against
/// a TLS 1.2 server. Servers that accept only one other group of the default offer of the client, or only TLS 1.2, check
/// that the client connects to them.
/// </summary>
[TestFixture]
[Category("PostQuantumTls")]
public class PostQuantumTlsTests
{
    private static readonly byte[] PingReply = Encoding.ASCII.GetBytes(
        "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nOk.\n");

    [TestCase(false)]
    [TestCase(true)]
    public async Task PingAsync_DefaultSettings_OffersHybridAsTheSupportTableSays(bool skipServerCertificateValidation)
    {
        // Every runtime of the table offers X25519, so the handshake completes, and the first ClientHello is the
        // default offer of the client. The trace gives the code points, so an openssl command that is older than the
        // runtime can read the offer too.
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519", PingReply, traceHandshakes: true);
        bool tableSaysHybrid = OpenSslTestServer.TableSaysHybrid(out string row);

        using var client = CreateClient(server, skipServerCertificateValidation);
        bool connected = await client.PingAsync();

        Assert.That(connected, Is.True, $"openssl s_server stderr:\n{server.Errors}");
        Assert.That(server.ClientHelloGroups, Is.Not.Empty, "The trace of openssl s_server has no ClientHello.");
        AssertOfferAgreesWithTheTable(server.ClientHelloGroups[0], tableSaysHybrid, row);
    }

    [Test]
    public async Task ExecuteScalarAsync_NoTlsOption_OffersAsTheTableSaysAndRefusesTheTestCertificate()
    {
        // The client as a user makes it from a connection string with no TLS option, and with no callback of the test.
        // It checks the certificate with the trust of the machine, as against ClickHouse Cloud. The machine does not
        // trust the self-signed certificate of the test server, so the request fails after the key exchange, and the
        // trace has the offer and the group of this path. So a change of the TLS of this path alone (another TLS
        // version, other groups, a callback that accepts every certificate) fails here.
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519", PingReply, traceHandshakes: true);
        bool tableSaysHybrid = OpenSslTestServer.TableSaysHybrid(out string row);

        using var client = new ClickHouseClient($"Host=127.0.0.1;Port={server.Port};Protocol=https");
        Exception exception = Assert.CatchAsync(async () => await client.ExecuteScalarAsync("SELECT 1"), "The client accepted the certificate of the test server, which the machine does not trust.");

        // .NET 6 to 10 check the certificate after their Finished, so the server ends the handshake. s_server writes its
        // output in blocks, and the end of the handshake sends the trace to the reader. .NET 11 checks the certificate
        // inside the handshake, so there this case fails at the wait.
        bool ended = await server.WaitForHandshakesAsync(1);
        AssertRefusedTheCertificateAfterX25519(server, exception, ended);
        AssertOfferAgreesWithTheTable(server.ClientHelloGroups[0], tableSaysHybrid, row);
    }

#if NET7_0_OR_GREATER
    // ClickHouseDataSource and AddClickHouseDataSource need .NET 7 or later.
    [Test]
    public async Task ExecuteScalarAsync_DataSourceFromServiceCollection_OffersAsTheTableSaysAndRefusesTheTestCertificate()
    {
        // AddClickHouseDataSource with a connection string makes its own HttpClientHandler, not the HTTP client factory
        // of the client, so this is another TLS path. As in the case with no TLS option, the machine does not trust
        // the certificate of the test server, so the request fails after the key exchange, which the trace shows.
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519", PingReply, traceHandshakes: true);
        bool tableSaysHybrid = OpenSslTestServer.TableSaysHybrid(out string row);

        using ServiceProvider provider = new ServiceCollection()
            .AddClickHouseDataSource($"Host=127.0.0.1;Port={server.Port};Protocol=https")
            .BuildServiceProvider();
        IClickHouseClient client = provider.GetRequiredService<ClickHouseDataSource>().GetClient();
        Exception exception = Assert.CatchAsync(async () => await client.ExecuteScalarAsync("SELECT 1"), "The client accepted the certificate of the test server, which the machine does not trust.");

        // See ExecuteScalarAsync_NoTlsOption_OffersAsTheTableSaysAndRefusesTheTestCertificate for the wait.
        bool ended = await server.WaitForHandshakesAsync(1);
        AssertRefusedTheCertificateAfterX25519(server, exception, ended);
        AssertOfferAgreesWithTheTable(server.ClientHelloGroups[0], tableSaysHybrid, row);
    }
#endif

    // The two cases above use a TLS 1.3 server. The TLS 1.2 cases below set a TLS option (a callback of the test, or
    // SkipServerCertificateValidation). So a change that removes TLS 1.2 only when the caller sets no TLS option fails
    // only here, and only here does the data source, which makes its own HttpClientHandler, meet a TLS 1.2 server.
    // Against a TLS 1.2 server, the client must get to the certificate, which the machine does not trust. Without TLS
    // 1.2, the client fails on the TLS version before it gets the certificate.
    [Test]
    public async Task ExecuteScalarAsync_NoTlsOptionAndTls12Server_RefusesTheTestCertificate()
    {
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519", PingReply, tls12: true);

        using var client = new ClickHouseClient($"Host=127.0.0.1;Port={server.Port};Protocol=https");
        Exception exception = Assert.CatchAsync(async () => await client.ExecuteScalarAsync("SELECT 1"), "The client accepted the certificate of the test server, which the machine does not trust.");

        AssertFailedOnTheCertificate(server, exception);
    }

#if NET7_0_OR_GREATER
    [Test]
    public async Task ExecuteScalarAsync_DataSourceFromServiceCollectionAndTls12Server_RefusesTheTestCertificate()
    {
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519", PingReply, tls12: true);

        using ServiceProvider provider = new ServiceCollection()
            .AddClickHouseDataSource($"Host=127.0.0.1;Port={server.Port};Protocol=https")
            .BuildServiceProvider();
        IClickHouseClient client = provider.GetRequiredService<ClickHouseDataSource>().GetClient();
        Exception exception = Assert.CatchAsync(async () => await client.ExecuteScalarAsync("SELECT 1"), "The client accepted the certificate of the test server, which the machine does not trust.");

        AssertFailedOnTheCertificate(server, exception);
    }
#endif

    [TestCase(false)]
    [TestCase(true)]
    public async Task PingAsync_ServerAcceptsOnlyX25519_Connects(bool skipServerCertificateValidation)
    {
        // Every runtime of the table sends an X25519 key share in its first ClientHello, so the server needs no
        // HelloRetryRequest, which costs a round trip on each new connection.
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519", PingReply, traceHandshakes: true);

        using var client = CreateClient(server, skipServerCertificateValidation);
        bool connected = await client.PingAsync();

        Assert.That(connected, Is.True, $"openssl s_server stderr:\n{server.Errors}");
        Assert.That(server.ClientHelloGroups, Has.Count.EqualTo(1), "The server got a ClientHello count other than one. Two mean a HelloRetryRequest: the first ClientHello of the client has no X25519 key share (also check a Groups line or a crypto policy in the OpenSSL configuration of the machine). None means that the trace has no ClientHello.");
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task PingAsync_ServerAcceptsOnlyP256_Connects(bool skipServerCertificateValidation)
    {
        // A server that accepts only NIST groups (for example in FIPS mode) needs P-256 in the offer of the client.
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("P-256", PingReply);

        using var client = CreateClient(server, skipServerCertificateValidation);
        bool connected = await client.PingAsync();

        Assert.That(connected, Is.True, $"openssl s_server stderr:\n{server.Errors}");
    }

    // The other groups that the default offers of OpenSSL 3.0 and 3.5 share (3.0 also offers ffdhe4096, ffdhe6144 and
    // ffdhe8192). The client sends no key share for them, so the server asks for one in a HelloRetryRequest, and the
    // client must go on.
    [Test]
    public async Task PingAsync_ServerAcceptsOnlyAnotherDefaultGroup_Connects(
        [Values("X448", "P-384", "P-521", "ffdhe2048", "ffdhe3072")] string group,
        [Values] bool skipServerCertificateValidation)
    {
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync(group, PingReply);

        using var client = CreateClient(server, skipServerCertificateValidation);
        bool connected = await client.PingAsync();

        Assert.That(connected, Is.True, $"openssl s_server stderr:\n{server.Errors}");
    }

    // A server that has no TLS 1.3 (TLS 1.2 has no hybrid group): the client must connect with each classical EC
    // group of its default offer. The certificate of the test server is ECDSA P-256, and in TLS 1.2 a server can use it
    // only when the client offers P-256, so a client that drops P-256 fails each of these cases.
    [Test]
    public async Task PingAsync_Tls12ServerWithOneClassicalGroup_Connects(
        [Values("X25519", "P-256", "X448", "P-384", "P-521")] string group,
        [Values] bool skipServerCertificateValidation)
    {
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync(group, PingReply, tls12: true);

        using var client = CreateClient(server, skipServerCertificateValidation);
        bool connected = await client.PingAsync();

        Assert.That(connected, Is.True, $"A MinProtocol, MaxProtocol or Groups line or a crypto policy in the OpenSSL configuration of the machine can also stop the client from connecting with TLS 1.2. openssl s_server stderr:\n{server.Errors}");
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task PingAsync_ServerAcceptsOnlyHybrid_ConnectsIfTheRuntimeOffersHybrid(bool skipServerCertificateValidation)
    {
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519MLKEM768", PingReply);
        bool tableSaysHybrid = OpenSslTestServer.TableSaysHybrid(out string row);
        if (!tableSaysHybrid)
            OpenSslTestServer.FailIfHybridIsRequired(row);

        using var client = CreateClient(server, skipServerCertificateValidation);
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

    [TestCase(false)]
    [TestCase(true)]
    public async Task PingAsync_ServerAcceptsClassicalAndHybrid_NegotiatesHybridIfTheRuntimeOffersIt(bool skipServerCertificateValidation)
    {
        // The server lists X25519 and P-256 first and selects the group of the first key share of the client that it
        // accepts. So it selects X25519MLKEM768 only if the client sends that key share first. A client that prefers a
        // classical group gets it, and a client that sends no X25519MLKEM768 key share gets a HelloRetryRequest (a
        // second ServerHello). A client can also rank a classical group first and send only the hybrid key share; a
        // server that follows the ranking of the client then selects the classical group, so the ranking is checked
        // too. A runtime that the table marks "no" must get X25519 in one ServerHello.
        await using OpenSslTestServer server = await OpenSslTestServer.StartOrSkipAsync("X25519:P-256:X25519MLKEM768", PingReply, traceHandshakes: true);
        bool tableSaysHybrid = OpenSslTestServer.TableSaysHybrid(out string row);
        if (!tableSaysHybrid)
            OpenSslTestServer.FailIfHybridIsRequired(row);

        using var client = CreateClient(server, skipServerCertificateValidation);
        bool connected = await client.PingAsync();

        Assert.That(connected, Is.True, $"openssl s_server stderr:\n{server.Errors}");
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

    // The client failed on the certificate, after one ClientHello and the key exchange with X25519.
    private static void AssertRefusedTheCertificateAfterX25519(OpenSslTestServer server, Exception exception, bool handshakeEnded)
    {
        bool certificate = FailedOnTheCertificate(exception);
        Assert.Multiple(() =>
        {
            Assert.That(handshakeEnded, Is.True, $"openssl s_server printed no end of a TLS handshake in 10 s: the client sent no Finished. The cause can be a TLS version or a group that the server refuses, or a .NET that checks the certificate inside the handshake (.NET 11 does). {exception}{Environment.NewLine}openssl s_server stderr:{Environment.NewLine}{server.Errors}");
            Assert.That(certificate, Is.True, $"The connection did not fail on the certificate: {exception}{Environment.NewLine}openssl s_server stderr:{Environment.NewLine}{server.Errors}");
            Assert.That(server.ClientHelloGroups, Has.Count.EqualTo(1), "The server got a ClientHello count other than one: one connection, with an X25519 key share in its first ClientHello.");
            Assert.That(server.ServerHelloGroups, Is.EqualTo(new[] { OpenSslTestServer.X25519 }), "The key exchange with X25519 did not take place before the certificate.");
        });
    }

    private static void AssertFailedOnTheCertificate(OpenSslTestServer server, Exception exception)
        => Assert.That(FailedOnTheCertificate(exception), Is.True, $"The connection did not fail on the certificate. A MinProtocol, MaxProtocol or Groups line or a crypto policy in the OpenSSL configuration of the machine can also stop the handshake before it. {exception}{Environment.NewLine}openssl s_server stderr:{Environment.NewLine}{server.Errors}");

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

    // The client makes its own DefaultPoolHttpClientFactory, as for a user of the client. The client has no option for a
    // private CA, so with certificate validation the test adds a callback that trusts only the certificate of the test
    // server, on the TLS options of the handler of that factory, before the first request. The factory sets no callback
    // there, and the other TLS options stay as the client sets them.
    private static ClickHouseClient CreateClient(OpenSslTestServer server, bool skipServerCertificateValidation)
    {
        var client = new ClickHouseClient(new ClickHouseClientSettings
        {
            Host = "127.0.0.1",
            Port = (ushort)server.Port,
            Protocol = "https",
            SkipServerCertificateValidation = skipServerCertificateValidation,
        });
        if (!skipServerCertificateValidation)
        {
            var factory = (DefaultPoolHttpClientFactory)PrivateField(typeof(ClickHouseClient), "httpClientFactory").GetValue(client);
            var handler = (SocketsHttpHandler)PrivateField(typeof(DefaultPoolHttpClientFactory), "handler").GetValue(factory);

            // A callback of the factory would be lost under the one of the test, so the test checks that there is none.
            Assert.That(handler.SslOptions.RemoteCertificateValidationCallback, Is.Null, "DefaultPoolHttpClientFactory sets a certificate validation callback, which the test would replace.");
            byte[] trusted = server.CertificateData;
            handler.SslOptions.RemoteCertificateValidationCallback = (_, certificate, _, _) =>
                certificate is not null && certificate.GetRawCertData().AsSpan().SequenceEqual(trusted);
        }

        return client;
    }

    private static FieldInfo PrivateField(Type type, string name) =>
        type.GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)
        ?? throw new InvalidOperationException($"{type.Name} has no field {name} now: update CreateClient in this test.");
}
