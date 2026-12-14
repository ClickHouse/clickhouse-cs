using System;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using ClickHouse.Driver.Tcp.Client;

namespace ClickHouse.Driver.Tcp.Tests.Utilities;

// Pin CI-matrix versions because an incorrect feature gate silently skips tests.
[TestFixture]
public class TcpServerFeaturesTests
{
    /// <summary>The transport options of the connection string the version probe gets.</summary>
    public enum ProbeTransport
    {
        Plaintext,
        Tls,
        TlsWithoutCertificateValidation,
        TlsWithPinnedAuthority,
    }

    [OneTimeTearDown]
    public void DeleteTemporaryCertificateFiles() => TestCertificates.DeleteTemporaryFiles();

    [TestCase(true, ProbeTransport.Plaintext, ExpectedResult = false, TestName = "Cloud without TLS connects to nothing")]
    [TestCase(true, ProbeTransport.TlsWithoutCertificateValidation, ExpectedResult = false, TestName = "Cloud with certificate validation off connects to nothing")]
    [TestCase(true, ProbeTransport.TlsWithPinnedAuthority, ExpectedResult = false, TestName = "Cloud with a pinned authority connects to nothing")]
    [TestCase(true, ProbeTransport.Tls, ExpectedResult = true, TestName = "Cloud with TLS asks the server")]
    [TestCase(false, ProbeTransport.Plaintext, ExpectedResult = true, TestName = "A plaintext server outside Cloud is asked")]
    [TestCase(false, ProbeTransport.TlsWithoutCertificateValidation, ExpectedResult = true, TestName = "A TLS server outside Cloud is asked with certificate validation off")]
    public bool AskTheServer_ForTheTransportOfTheRun_ConnectsOnlyWhenTheFixtureAcceptsIt(bool isCloud, ProbeTransport transport)
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();

        var builder = new ClickHouseTcpConnectionStringBuilder
        {
            Host = "127.0.0.1",
            Port = ((IPEndPoint)listener.LocalEndpoint).Port,
            Username = "probe_user",
            Password = "probe_password",
            UseTls = transport != ProbeTransport.Plaintext,
        };

        if (transport == ProbeTransport.TlsWithoutCertificateValidation)
        {
            builder.TlsAllowInvalidCertificates = true;
        }

        if (transport == ProbeTransport.TlsWithPinnedAuthority)
        {
            using X509Certificate2 authority = TestCertificates.CreateAuthority();
            builder.TlsCaCertificatePath = TestCertificates.WritePemFile(authority);
        }

        // Each connection is closed as soon as it is accepted, so a probe that connects fails at once rather than
        // wait for an answer.
        int connections = 0;
        using var stop = new CancellationTokenSource();
        Task accepting = Task.Run(async () =>
        {
            while (true)
            {
                using TcpClient accepted = await listener.AcceptTcpClientAsync(stop.Token);
                Interlocked.Increment(ref connections);
            }
        });

        TcpServerFeatures.AskTheServer(builder.ConnectionString, isCloud);

        // The accept loop must end by this cancellation only: a loop that failed earlier would count no connection
        // for a probe that did connect.
        stop.Cancel();
        Assert.That(async () => await accepting, Throws.InstanceOf<OperationCanceledException>());
        return Volatile.Read(ref connections) > 0;
    }

    [TestCase("25.8", TcpFeature.QBit, ExpectedResult = false, TestName = "The oldest matrix server has no QBit")]
    [TestCase("25.8", TcpFeature.Time, ExpectedResult = true, TestName = "The oldest matrix server has Time")]
    [TestCase("25.8", TcpFeature.Json, ExpectedResult = true, TestName = "The oldest matrix server has Json")]
    [TestCase("25.11", TcpFeature.QBit, ExpectedResult = true, TestName = "QBit arrives in 25.11")]
    [TestCase("25.10", TcpFeature.QBit, ExpectedResult = false, TestName = "QBit is gated one release later than it shipped")]
    [TestCase("26.6", TcpFeature.QBitInt8, ExpectedResult = false, TestName = "QBit Int8 is unavailable before 26.7")]
    [TestCase("26.7", TcpFeature.QBitInt8, ExpectedResult = true, TestName = "QBit Int8 arrives in 26.7")]
    [TestCase("26.5", TcpFeature.NullableTuple, ExpectedResult = false, TestName = "Nullable Tuple Beta is unavailable before 26.6")]
    [TestCase("26.6", TcpFeature.NullableTuple, ExpectedResult = true, TestName = "Nullable Tuple Beta arrives in 26.6")]
    [TestCase("26.6", TcpFeature.Geometry, ExpectedResult = true, TestName = "A recent server has Geometry")]
    [TestCase("23.12", TcpFeature.Variant, ExpectedResult = false, TestName = "Variant predates 24.1")]
    public bool Resolve_ForAPinnedVersion_ReportsTheFeatureAsTheReleaseNotesDo(string version, TcpFeature feature)
        => TcpServerFeatures.Resolve(TcpServerFeatures.Parse(version)).HasFlag(feature);

    [TestCase(null, TestName = "Unset")]
    [TestCase("", TestName = "Empty")]
    [TestCase("latest", TestName = "The latest tag")]
    [TestCase("head", TestName = "The head tag")]
    [TestCase("clickhouse/clickhouse-server@sha256:abc", TestName = "A digest")]
    public void Resolve_WhenTheVersionIsNotPinned_AssumesEverySupported(string version)
    {
        // Assuming full support makes a genuine gap fail loudly. Assuming none would skip the whole suite.
        Assert.That(TcpServerFeatures.Resolve(TcpServerFeatures.Parse(version)), Is.EqualTo(TcpFeature.All));
    }

    [TestCase("26.6.1.1193", ExpectedResult = true, TestName = "A four-part build version")]
    [TestCase("  25.11  ", ExpectedResult = true, TestName = "Surrounding whitespace")]
    [TestCase("clickhouse/clickhouse-server:25.11", ExpectedResult = true, TestName = "A tagged image reference")]
    public bool Parse_ForTheFormsTheMatrixUses_ReadsAVersion(string version)
        => TcpServerFeatures.Parse(version) is not null;

    [Test]
    public void Resolve_ForAServerOlderThanEveryFeature_ReportsNone()
    {
        Assert.That(TcpServerFeatures.Resolve(new Version(20, 1)), Is.EqualTo(TcpFeature.None));
    }
}
