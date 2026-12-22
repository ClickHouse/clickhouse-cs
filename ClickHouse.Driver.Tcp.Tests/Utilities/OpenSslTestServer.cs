using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading.Tasks;

namespace ClickHouse.Driver.Tcp.Tests.Utilities;

/// <summary>
/// A TLS 1.3 server on 127.0.0.1 that accepts only the hybrid post-quantum key exchange X25519MLKEM768:
/// <c>openssl s_server -tls1_3 -groups X25519MLKEM768</c>. .NET has no API to limit the key-exchange groups of a TLS
/// server, so the test uses the openssl command. After the handshake of the first connection, the server sends the
/// reply bytes to the client. The HTTP test suite has a copy of this helper.
/// </summary>
internal sealed class OpenSslTestServer : IAsyncDisposable
{
    // OPENSSL_VERSION_NUMBER of OpenSSL 3.5.0, the first release with ML-KEM.
    private const long OpenSsl35 = 0x30500000;

    private readonly Process process;
    private readonly string directory;
    private readonly StringBuilder errors = new();
    private Task output = Task.CompletedTask;

    private OpenSslTestServer(Process process, string directory)
    {
        this.process = process;
        this.directory = directory;
        process.ErrorDataReceived += (_, e) =>
        {
            lock (errors)
            {
                errors.AppendLine(e.Data);
            }
        };
        process.BeginErrorReadLine();
    }

    /// <summary>Gets the port that the server listens on.</summary>
    internal int Port { get; private set; }

    /// <summary>Gets what the server wrote to stderr, for example why a handshake failed.</summary>
    internal string Errors
    {
        get
        {
            lock (errors)
            {
                return errors.ToString();
            }
        }
    }

    /// <summary>
    /// Starts the server. Skips the test on an OS other than Linux, where .NET does not use OpenSSL for TLS, and
    /// with an OpenSSL older than 3.5, which has no X25519MLKEM768.
    /// </summary>
    /// <param name="reply">
    /// The bytes that the server sends to the client after the handshake. They must not start with a command letter of
    /// s_server, for example <c>Q</c>, <c>q</c> or <c>P</c>.
    /// </param>
    /// <returns>The running server.</returns>
    internal static async Task<OpenSslTestServer> StartAsync(byte[] reply)
    {
        if (!OperatingSystem.IsLinux())
            throw new IgnoreException($"The test needs .NET on Linux, where .NET uses OpenSSL for TLS, found {RuntimeInformation.OSDescription}.");

        long version = SafeEvpPKeyHandle.OpenSslVersion;
        if (version < OpenSsl35)
            throw new IgnoreException($"X25519MLKEM768 needs OpenSSL 3.5 or later, found OpenSSL {version >> 28}.{(version >> 20) & 0xFF}.");

        string directory = Path.Combine(Path.GetTempPath(), $"openssl-test-server-{Guid.NewGuid():N}");
        Directory.CreateDirectory(directory);
        string certificatePath = Path.Combine(directory, "server.pem");
        string keyPath = Path.Combine(directory, "server.key");
        using (var key = ECDsa.Create(ECCurve.NamedCurves.nistP256))
        {
            var request = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA256);
            using X509Certificate2 certificate = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddHours(-1), DateTimeOffset.UtcNow.AddHours(1));
            File.WriteAllText(certificatePath, new string(PemEncoding.Write("CERTIFICATE", certificate.RawData)));
            File.WriteAllText(keyPath, new string(PemEncoding.Write("PRIVATE KEY", key.ExportPkcs8PrivateKey())));
        }

        var startInfo = new ProcessStartInfo("openssl")
        {
            UseShellExecute = false,
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        foreach (string argument in new[] { "s_server", "-accept", "127.0.0.1:0", "-tls1_3", "-groups", "X25519MLKEM768", "-cert", certificatePath, "-key", keyPath })
        {
            startInfo.ArgumentList.Add(argument);
        }

        Process process;
        try
        {
            process = Process.Start(startInfo);
        }
        catch
        {
            Directory.Delete(directory, recursive: true);
            throw;
        }

        var server = new OpenSslTestServer(process, directory);
        try
        {
            // s_server reads its stdin only when a client is connected, and then sends what it reads to the client.
            await server.process.StandardInput.BaseStream.WriteAsync(reply).ConfigureAwait(false);
            await server.process.StandardInput.BaseStream.FlushAsync().ConfigureAwait(false);

            // s_server writes "ACCEPT 127.0.0.1:<port>" when it listens.
            string line;
            do
            {
                line = await server.process.StandardOutput.ReadLineAsync().WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false)
                    ?? throw new InvalidOperationException("openssl s_server exited.");
            }
            while (!line.StartsWith("ACCEPT ", StringComparison.Ordinal));

            server.Port = int.Parse(line.Substring(line.LastIndexOf(':') + 1), CultureInfo.InvariantCulture);
            server.output = server.process.StandardOutput.ReadToEndAsync();
            return server;
        }
        catch (Exception e)
        {
            await server.DisposeAsync().ConfigureAwait(false);
            throw new InvalidOperationException($"openssl s_server did not start: {e.Message}{Environment.NewLine}{server.Errors}", e);
        }
    }

    public async ValueTask DisposeAsync()
    {
        // The whole tree: an openssl command on PATH can be a wrapper that starts s_server as a child.
        process.Kill(entireProcessTree: true);
        await process.WaitForExitAsync().ConfigureAwait(false);
        await output.ConfigureAwait(false);
        process.StandardInput.Dispose();
        process.StandardOutput.Dispose();
        process.Dispose();
        Directory.Delete(directory, recursive: true);
    }
}
