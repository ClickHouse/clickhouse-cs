using System;
using System.ComponentModel;
using System.Diagnostics;
using System.Collections.Generic;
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
/// A TLS 1.3 server on loopback that accepts only the given key-exchange groups: <c>openssl s_server</c> with
/// <c>-groups</c>. .NET has no API to limit the groups of a server, so an in-process <c>SslStream</c> cannot do this.
/// The server reads an empty OpenSSL configuration file, so the TLS policy of the machine (for example
/// <c>Options = ServerPreference</c>) applies only to the client under test.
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

    // The result of a server that closed its output before it printed its port.
    private const int Exited = -1;

    private static readonly TimeSpan StartTimeout = TimeSpan.FromSeconds(10);

    private readonly Process process;
    private readonly string directory;
    private readonly byte[] reply;
    private readonly StringBuilder errors = new();
    private readonly List<string> serverHelloGroups = new();
    private readonly List<string> clientGroups = new();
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
    /// Gets, for each handshake, the groups of the ClientHello in the order of the client, separated by colons (the
    /// "Supported groups" line of <c>s_server</c>). An OpenSSL client ranks its groups in this order.
    /// </summary>
    internal IReadOnlyList<string> ClientGroups
    {
        get
        {
            lock (clientGroups)
            {
                return clientGroups.ToArray();
            }
        }
    }

    /// <summary>
    /// Gets the key-exchange group of each ServerHello that the server sent, in order. Only a server started with
    /// <c>traceHandshakes</c> records them. A HelloRetryRequest is a ServerHello too, so a handshake with one
    /// records two groups.
    /// </summary>
    internal IReadOnlyList<string> ServerHelloGroups
    {
        get
        {
            lock (serverHelloGroups)
            {
                return serverHelloGroups.ToArray();
            }
        }
    }

    /// <summary>
    /// Starts a server that accepts only <paramref name="groups"/>. Skips the test when this machine cannot run it: not
    /// Linux, a runtime OpenSSL older than 3.5 for an ML-KEM group, no <c>openssl</c> command, or an <c>openssl</c>
    /// command that cannot set the groups (one older than 3.5 for an ML-KEM group) or cannot trace the handshakes.
    /// </summary>
    /// <param name="groups">The key-exchange groups that the server accepts, as OpenSSL names them, separated by
    /// colons.</param>
    /// <param name="reply">The bytes to send to the client after each handshake.</param>
    /// <param name="traceHandshakes">Runs the server with <c>-trace</c>, so that it records
    /// <see cref="ServerHelloGroups"/>.</param>
    /// <returns>The running server.</returns>
    internal static async Task<OpenSslTestServer> StartOrSkipAsync(string groups, byte[] reply, bool traceHandshakes = false)
    {
        // On Windows and macOS, .NET does not use OpenSSL for TLS.
        if (!OperatingSystem.IsLinux())
            throw Unsupported("The test needs Linux, where .NET uses the system OpenSSL for TLS.");

        long version = SafeEvpPKeyHandle.OpenSslVersion;
        if (groups.Contains("MLKEM", StringComparison.Ordinal) && version < OpenSsl35)
            throw Unsupported($"The runtime uses OpenSSL {version >> 28}.{(version >> 20) & 0xFF}; {groups} needs OpenSSL 3.5 or later.");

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
            foreach (string argument in new[] { "s_server", "-accept", "127.0.0.1:0", "-tls1_3", "-groups", groups, "-cert", certificatePath, "-key", keyPath })
            {
                startInfo.ArgumentList.Add(argument);
            }

            if (traceHandshakes)
                startInfo.ArgumentList.Add("-trace");

            // Without this file, the server reads the OpenSSL configuration of the machine, and a policy there can
            // change the group that it selects. The client under test keeps the configuration of the machine.
            string configurationPath = Path.Combine(directory, "openssl.cnf");
            File.WriteAllText(configurationPath, string.Empty);
            startInfo.Environment["OPENSSL_CONF"] = configurationPath;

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
            throw new InvalidOperationException($"openssl s_server -groups {groups} did not listen: {e.Message}{Environment.NewLine}{log}", e);
        }

        if (port == Exited)
        {
            // The dispose waits for the rest of stderr, so read the log after it.
            await server.DisposeAsync().ConfigureAwait(false);
            string log = server.Errors;
            string message = $"openssl s_server -groups {groups} closed its output before it listened:{Environment.NewLine}{log}";

            // An openssl command older than 3.5 refuses an ML-KEM group with this message. A refusal of a classical
            // group, and any other early end, fails.
            if (groups.Contains("MLKEM", StringComparison.Ordinal) && log.Contains($"SSL_CONF_cmd(-groups, {groups})", StringComparison.Ordinal))
                throw Unsupported(message);

            // An openssl command built without SSL trace does not know the option.
            if (traceHandshakes && log.Contains("Unknown option: -trace", StringComparison.Ordinal))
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
            await Task.WhenAll(process.WaitForExitAsync(), output).WaitAsync(StartTimeout).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            // A pipe is still open. The streams are closed below.
        }
        catch (IOException)
        {
            // The pipes closed with the process.
        }

        // Process.Dispose does not close a redirected stream that this class read or wrote, so close them here.
        try
        {
            process.StandardInput.Dispose();
        }
        catch (IOException)
        {
            // The flush of a pipe with no reader fails. The stream is closed anyway.
        }

        process.StandardOutput.Dispose();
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
    // With -trace, it also prints each TLS record. In a ServerHello, the key_share extension has the line
    // "NamedGroup: <name> (<code>)" with the group that the server selected.
    private async Task ReadOutputAsync()
    {
        const string namedGroup = "NamedGroup: ";
        const string supportedGroups = "Supported groups: ";
        bool inServerHello = false;
        string line;
        try
        {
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
                else if (line.StartsWith(supportedGroups, StringComparison.Ordinal))
                {
                    lock (clientGroups)
                    {
                        clientGroups.Add(line.Substring(supportedGroups.Length));
                    }
                }
                else if (line.StartsWith("Sent TLS Record", StringComparison.Ordinal) || line.StartsWith("Received TLS Record", StringComparison.Ordinal))
                {
                    inServerHello = false;
                }
                else if (line.TrimStart().StartsWith("ServerHello, ", StringComparison.Ordinal))
                {
                    inServerHello = true;
                }
                else if (inServerHello && line.TrimStart().StartsWith(namedGroup, StringComparison.Ordinal))
                {
                    inServerHello = false;
                    string group = line.TrimStart().Substring(namedGroup.Length);
                    int code = group.IndexOf(" (", StringComparison.Ordinal);
                    lock (serverHelloGroups)
                    {
                        serverHelloGroups.Add(code < 0 ? group : group.Substring(0, code));
                    }
                }
            }
        }
        catch (Exception e) when (e is ObjectDisposedException or IOException)
        {
            // The dispose closed the output while a child process still had the pipe open, or the client closed the
            // connection before the reply.
        }

        listening.TrySetResult(Exited);
    }
}
