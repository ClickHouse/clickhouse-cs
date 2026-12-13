using System;
using System.ComponentModel;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading.Tasks;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Utilities;

/// <summary>
/// A TLS 1.3 server on loopback that accepts only one key-exchange group: <c>openssl s_server</c> with
/// <c>-groups</c>. .NET has no API to limit the groups of a server, so an in-process <c>SslStream</c> cannot do this.
/// After each handshake, the server sends the reply bytes to the client. The TCP suite has the same helper.
/// </summary>
internal sealed class OpenSslTestServer : IAsyncDisposable
{
    /// <summary>
    /// When this variable is <c>true</c>, a test that this machine cannot run fails instead of being skipped. The CI
    /// lanes that must have post-quantum TLS set it.
    /// </summary>
    internal const string RequiredVariable = "CLICKHOUSE_TEST_REQUIRE_PQ_TLS";

    private const string HostName = "localhost";

    // OPENSSL_VERSION_NUMBER of OpenSSL 3.5.0, the first release with ML-KEM.
    private const long OpenSsl35 = 0x30500000;

    // The result of a server that exited before it printed its port.
    private const int Exited = -1;

    private static readonly TimeSpan StartTimeout = TimeSpan.FromSeconds(10);

    private readonly Process process;
    private readonly string directory;
    private readonly byte[] reply;
    private readonly StringBuilder errors = new();
    private readonly TaskCompletionSource<int> listening = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Task output;

    private OpenSslTestServer(Process process, string directory, string certificatePath, byte[] reply)
    {
        this.process = process;
        this.directory = directory;
        this.reply = reply;
        CertificatePath = certificatePath;
        process.ErrorDataReceived += (_, e) =>
        {
            if (e.Data is not null)
            {
                lock (errors)
                {
                    errors.AppendLine(e.Data);
                }
            }
        };
        process.BeginErrorReadLine();
        output = ReadOutputAsync();
    }

    /// <summary>Gets the port that the server listens on, on 127.0.0.1.</summary>
    internal int Port { get; private set; }

    /// <summary>Gets the server name in the certificate.</summary>
    internal static string ServerName => HostName;

    /// <summary>Gets the path of the self-signed server certificate (PEM), for a client that pins it.</summary>
    internal string CertificatePath { get; }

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
    /// Starts a server that accepts only <paramref name="group"/>. Skips the test when this machine cannot run it: not
    /// Linux, a runtime OpenSSL older than 3.5 for an ML-KEM group, no <c>openssl</c> command, or an <c>openssl</c>
    /// command that cannot set the group (one older than 3.5 for an ML-KEM group).
    /// </summary>
    /// <param name="group">The one key-exchange group that the server accepts, as OpenSSL names it.</param>
    /// <param name="reply">The bytes to send to the client after each handshake.</param>
    /// <returns>The running server.</returns>
    internal static async Task<OpenSslTestServer> StartOrSkipAsync(string group, byte[] reply)
    {
        // On Windows and macOS, .NET does not use OpenSSL for TLS.
        if (!OperatingSystem.IsLinux())
            throw Unsupported("The test needs Linux, where .NET uses the system OpenSSL for TLS.");

        long version = SafeEvpPKeyHandle.OpenSslVersion;
        if (group.Contains("MLKEM", StringComparison.Ordinal) && version < OpenSsl35)
            throw Unsupported($"The runtime uses OpenSSL {version >> 28}.{(version >> 20) & 0xFF}; {group} needs OpenSSL 3.5 or later.");

        string directory = Path.Combine(Path.GetTempPath(), $"openssl-test-server-{Guid.NewGuid():N}");
        Directory.CreateDirectory(directory);
        string certificatePath = Path.Combine(directory, "server.pem");
        string keyPath = Path.Combine(directory, "server.key");

        Process process;
        try
        {
            WriteSelfSignedCertificate(certificatePath, keyPath);

            var startInfo = new ProcessStartInfo("openssl")
            {
                UseShellExecute = false,
                RedirectStandardInput = true,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
            };
            foreach (string argument in new[] { "s_server", "-accept", "127.0.0.1:0", "-tls1_3", "-groups", group, "-cert", certificatePath, "-key", keyPath })
            {
                startInfo.ArgumentList.Add(argument);
            }

            process = Process.Start(startInfo);
        }
        catch (Win32Exception e)
        {
            Directory.Delete(directory, recursive: true);
            throw Unsupported($"Cannot start the openssl command: {e.Message}");
        }
        catch
        {
            Directory.Delete(directory, recursive: true);
            throw;
        }

        var server = new OpenSslTestServer(process, directory, certificatePath, reply);
        int port;
        try
        {
            port = await server.listening.Task.WaitAsync(StartTimeout).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            string log = server.Errors;
            await server.DisposeAsync().ConfigureAwait(false);
            throw new InvalidOperationException($"openssl s_server -groups {group} did not listen: {e.Message}{Environment.NewLine}{log}", e);
        }

        if (port == Exited)
        {
            // stdout closed before the port. Let the process finish its stderr, but not for longer than the start.
            try
            {
                await process.WaitForExitAsync().WaitAsync(StartTimeout).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                // DisposeAsync kills it.
            }

            string log = server.Errors;
            await server.DisposeAsync().ConfigureAwait(false);
            string message = $"openssl s_server -groups {group} closed its output before it listened:{Environment.NewLine}{log}";

            // An openssl command older than 3.5 refuses an ML-KEM group with this message. Any other early exit fails.
            if (log.Contains($"SSL_CONF_cmd(-groups, {group})", StringComparison.Ordinal))
                throw Unsupported(message);
            throw new InvalidOperationException(message);
        }

        server.Port = port;
        return server;
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            if (!process.HasExited)
                process.Kill(entireProcessTree: true);
        }
        catch (InvalidOperationException)
        {
            // The process exited on its own.
        }

        // The waits end when the pipes close. A child process that keeps a pipe open must not block the dispose.
        try
        {
            await process.WaitForExitAsync().WaitAsync(StartTimeout).ConfigureAwait(false);
            await output.WaitAsync(StartTimeout).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
        }
        catch (IOException)
        {
            // The pipes closed with the process.
        }

        process.Dispose();
        Directory.Delete(directory, recursive: true);
    }

    private static ResultStateException Unsupported(string reason)
        => string.Equals(Environment.GetEnvironmentVariable(RequiredVariable), "true", StringComparison.OrdinalIgnoreCase)
            ? new AssertionException($"{reason} {RequiredVariable} is set, so the test must run.")
            : new IgnoreException(reason);

    private static void WriteSelfSignedCertificate(string certificatePath, string keyPath)
    {
        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest($"CN={HostName}", key, HashAlgorithmName.SHA256);
        var names = new SubjectAlternativeNameBuilder();
        names.AddDnsName(HostName);
        names.AddIpAddress(IPAddress.Loopback);
        request.CertificateExtensions.Add(names.Build());

        using X509Certificate2 certificate = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddHours(-1), DateTimeOffset.UtcNow.AddHours(1));
        File.WriteAllText(certificatePath, new string(PemEncoding.Write("CERTIFICATE", certificate.RawData)));
        File.WriteAllText(keyPath, new string(PemEncoding.Write("PRIVATE KEY", key.ExportPkcs8PrivateKey())));
    }

    // s_server writes "ACCEPT <address>:<port>" when it listens, and "CIPHER is <suite>" after each handshake. Then it
    // copies the data of the client to stdout and its stdin to the client. A chunk on stdin that starts with a
    // command letter of s_server (for example 'Q', 'q', 'r' or 'P') is a command, so a reply must not start with one.
    private async Task ReadOutputAsync()
    {
        string line;
        while ((line = await process.StandardOutput.ReadLineAsync().ConfigureAwait(false)) is not null)
        {
            if (line.StartsWith("ACCEPT ", StringComparison.Ordinal))
            {
                string port = line.Substring(line.LastIndexOf(':') + 1);
                if (int.TryParse(port, NumberStyles.None, CultureInfo.InvariantCulture, out int value))
                    listening.TrySetResult(value);
                else
                    listening.TrySetException(new InvalidOperationException($"Cannot read the port in \"{line}\"."));
            }
            else if (line.StartsWith("CIPHER is ", StringComparison.Ordinal))
            {
                Stream input = process.StandardInput.BaseStream;
                await input.WriteAsync(reply).ConfigureAwait(false);
                await input.FlushAsync().ConfigureAwait(false);
            }
        }

        listening.TrySetResult(Exited);
    }
}
