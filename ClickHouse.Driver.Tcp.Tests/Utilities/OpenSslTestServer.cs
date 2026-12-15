using System;
using System.ComponentModel;
using System.Diagnostics;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace ClickHouse.Driver.Tcp.Tests.Utilities;

/// <summary>
/// A TLS 1.3 server (or a TLS 1.2 server) on loopback that accepts only the given key-exchange groups:
/// <c>openssl s_server</c> with <c>-groups</c>. .NET has no API to limit the groups of a server, so an in-process
/// <c>SslStream</c> cannot do this.
/// The server reads an empty OpenSSL configuration file, so the TLS policy of the machine (for example
/// <c>Options = ServerPreference</c>) applies only to the client under test.
/// After each handshake, the server sends the reply bytes to the client. The HTTP suite has the same helper, with no
/// <see cref="WriteCertificateOfAnotherAuthority"/>: the HTTP client has no CA option.
/// </summary>
internal sealed class OpenSslTestServer : IAsyncDisposable
{
    /// <summary>
    /// When this variable is <c>true</c>, a test that this machine cannot run fails instead of being skipped, and so
    /// does a hybrid check on a runtime that the hybrid support table marks "no". The CI lanes that must have
    /// post-quantum TLS set it. When it is <c>classical</c>, only a test whose server needs an ML-KEM group that the
    /// <c>openssl</c> command cannot set is skipped, and every other test that this machine cannot run fails. The CI
    /// lanes with an older OpenSSL set it, so that the table check and the classical cases still run there. Then the
    /// tests that read the table also fail on a runtime that the table marks "yes": such a lane checks the "no" row.
    /// </summary>
    internal const string RequiredVariable = "CLICKHOUSE_TEST_REQUIRE_PQ_TLS";

    /// <summary>The code point of the X25519 group in the TLS supported groups registry.</summary>
    internal const int X25519 = 29;

    /// <summary>The code point of the X25519MLKEM768 group in the TLS supported groups registry.</summary>
    internal const int X25519MLKEM768 = 4588;

    private const string HostName = "localhost";

    // OPENSSL_VERSION_NUMBER of OpenSSL 3.5.0, the first release with ML-KEM.
    private const long OpenSsl35 = 0x30500000;

    // OPENSSL_VERSION_NUMBER of OpenSSL 1.1.1, the first release with TLS 1.3.
    private const long OpenSsl111 = 0x10101000;

    // OPENSSL_VERSION_NUMBER of OpenSSL 1.0.0. A .NET runtime on Linux loads no older OpenSSL.
    private const long OpenSsl10 = 0x10000000;

    // The result of a server that closed its output before it printed its port.
    private const int Exited = -1;

    /// <summary>
    /// The code points of the post-quantum groups in the TLS supported groups registry: MLKEM512, MLKEM768, MLKEM1024,
    /// SecP256r1MLKEM512, MLKEM512X25519, SecP256r1MLKEM768, X25519MLKEM768, SecP384r1MLKEM1024, curveSM2MLKEM768,
    /// MLKEM1024X448, and the draft groups X25519Kyber768Draft00 and SecP256r1Kyber768Draft00.
    /// </summary>
    internal static readonly int[] PostQuantumGroups =
        { 512, 513, 514, 4585, 4586, 4587, X25519MLKEM768, 4589, 4590, 4591, 25497, 25498 };

    /// <summary>
    /// The line that s_server writes to stderr for each connection that it ends with an error, before the reason.
    /// </summary>
    internal const string RefusedHandshake = "ERROR";

    private static readonly TimeSpan StartTimeout = TimeSpan.FromSeconds(10);

    // Whether .NET on Linux offers X25519MLKEM768 with its default settings, by the version of the OpenSSL that the
    // runtime loads: the first row whose minimum version the runtime has. .NET sets no key-exchange groups, so the
    // default groups of OpenSSL apply. A test compares this table with the ClientHello of the client, so a change of
    // the runtime (for example a backport of ML-KEM to an older OpenSSL) fails until the table is updated. The tests
    // need TLS 1.3, so the table starts at OpenSSL 1.1.1, and they skip on OpenSSL 1.0 and 1.1.0. A number that does not
    // have the form of a 1.1.1 or 3.0 (and later) release is not a release that the table knows. The tests that read the
    // table fail on it: a "no" would let a runtime with the hybrid group turned off pass the hybrid checks with a
    // classical group.
    private static readonly (long MinimumVersion, bool OffersHybrid, string Reason)[] HybridSupport =
    {
        (OpenSsl35, true, "OpenSSL 3.5 and later offer X25519MLKEM768 by default"),
        (OpenSsl111, false, "OpenSSL 1.1.1 to 3.4 have no ML-KEM"),
    };

    private readonly Process process;
    private readonly string directory;
    private readonly byte[] reply;
    private readonly StringBuilder errors = new();
    private readonly HandshakeTrace trace = new();
    private readonly TaskCompletionSource<int> listening = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Task output;
    private int handshakes;

    private OpenSslTestServer(Process process, string directory, string certificatePath, byte[] certificateData, byte[] reply)
    {
        this.process = process;
        this.directory = directory;
        this.reply = reply;
        CertificatePath = certificatePath;
        CertificateData = certificateData;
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

    /// <summary>Gets the DER encoding of the server certificate, for a client that pins it.</summary>
    internal byte[] CertificateData { get; }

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
    /// Gets the code point of the key-exchange group of each ServerHello that the server sent, in order. Only a server
    /// started with <c>traceHandshakes</c> records them. A HelloRetryRequest is a ServerHello too, so a handshake with
    /// one records two groups.
    /// </summary>
    internal IReadOnlyList<int> ServerHelloGroups => trace.ServerHelloGroups;

    /// <summary>
    /// Gets, for each ClientHello that the server received, the code points of its supported_groups extension in the
    /// order of the client. Only a server started with <c>traceHandshakes</c> records them. The trace gives the code
    /// point also of a group that the <c>openssl</c> command does not know.
    /// </summary>
    internal IReadOnlyList<int[]> ClientHelloGroups => trace.ClientHelloGroups;

    /// <summary>
    /// Waits until the stderr of the server has <paramref name="text"/> at least <paramref name="count"/> times, at
    /// most for the start-up timeout. For each connection that it ends with an error (a refused handshake, and also a
    /// connection with no handshake), s_server writes a line <see cref="RefusedHandshake"/> and the reason, so a test
    /// can check that the server ended at least that many connections. The count is from the start of the server, not
    /// for each attempt. s_server writes the lines after it sent the alert, so the client can see the failure first.
    /// </summary>
    /// <param name="text">The text to wait for, for example an OpenSSL error reason.</param>
    /// <param name="count">The number of times, from the start of the server.</param>
    /// <returns><c>true</c> if stderr has the text that many times.</returns>
    internal async Task<bool> WaitForErrorCountAsync(string text, int count)
    {
        var elapsed = Stopwatch.StartNew();
        while (CountOf(Errors, text) < count)
        {
            if (elapsed.Elapsed >= StartTimeout)
                return false;
            await Task.Delay(50).ConfigureAwait(false);
        }

        return true;
    }

    /// <summary>
    /// Waits until the reader of the output has read the end of <paramref name="count"/> handshakes, at most for the
    /// start-up timeout. The trace of a handshake comes before its end, so then the reader has recorded its
    /// ClientHellos and ServerHellos.
    /// </summary>
    /// <param name="count">The number of handshakes, from the start of the server.</param>
    /// <returns><c>true</c> if the reader has read the end of that many handshakes.</returns>
    internal async Task<bool> WaitForHandshakesAsync(int count)
    {
        var elapsed = Stopwatch.StartNew();
        while (Volatile.Read(ref handshakes) < count)
        {
            if (elapsed.Elapsed >= StartTimeout)
                return false;
            await Task.Delay(50).ConfigureAwait(false);
        }

        return true;
    }

    /// <summary>
    /// Writes a self-signed certificate of another authority to a new PEM file in the directory of the server, for a
    /// client whose CA file must not vouch for the server. It has the subject and the names of the server certificate,
    /// but another key, so a client that matches the trust anchor by name accepts the server. No file has its key. The
    /// dispose removes the file.
    /// </summary>
    /// <returns>The path of the file.</returns>
    internal string WriteCertificateOfAnotherAuthority()
    {
        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        using X509Certificate2 certificate = CreateCertificateRequest(key).CreateSelfSigned(DateTimeOffset.UtcNow.AddHours(-1), DateTimeOffset.UtcNow.AddHours(1));
        string path = Path.Combine(directory, $"authority-{Guid.NewGuid():N}.pem");
        WriteNewFile(path, new string(PemEncoding.Write("CERTIFICATE", certificate.RawData)));
        return path;
    }

    /// <summary>
    /// Connects <c>openssl s_client</c> to the server once, and waits until it ends. The command offers exactly
    /// <paramref name="groups"/>, in this order, with a key share for the first group only. The tests of the client read
    /// its groups from the trace of the server, so a test of the reader of the trace uses this known offer.
    /// </summary>
    /// <param name="groups">The groups that the command offers, as OpenSSL names them, separated by colons.</param>
    internal async Task ConnectOpenSslClientAsync(string groups)
    {
        var startInfo = new ProcessStartInfo("openssl")
        {
            UseShellExecute = false,
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        foreach (string argument in new[] { "s_client", "-connect", $"127.0.0.1:{Port}", "-tls1_3", "-groups", groups, "-servername", HostName })
        {
            startInfo.ArgumentList.Add(argument);
        }

        // The empty configuration file of the server, so that the TLS policy of the machine does not change the offer.
        startInfo.Environment["OPENSSL_CONF"] = Path.Combine(directory, "openssl.cnf");

        using Process client = Process.Start(startInfo);
        try
        {
            // s_client reads its input only after the handshake, and ends at the end of its input.
            client.StandardInput.Close();
            Task<string> stdout = client.StandardOutput.ReadToEndAsync();
            Task<string> stderr = client.StandardError.ReadToEndAsync();
            try
            {
                await Task.WhenAll(client.WaitForExitAsync(), stdout, stderr).WaitAsync(StartTimeout).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                try
                {
                    client.Kill(entireProcessTree: true);
                }
                catch (InvalidOperationException)
                {
                    // The process exited on its own.
                }

                throw new AssertionException($"openssl s_client -groups {groups} did not end in {StartTimeout.TotalSeconds} s. openssl s_server stderr:{Environment.NewLine}{Errors}");
            }

            if (client.ExitCode != 0)
                throw new AssertionException($"openssl s_client -groups {groups} ended with exit code {client.ExitCode}:{Environment.NewLine}{stderr.Result}");
        }
        finally
        {
            // Process.Dispose does not close a redirected stream that this method read.
            client.StandardOutput.Dispose();
            client.StandardError.Dispose();
        }
    }

    /// <summary>
    /// Starts a server as <see cref="StartOrSkipAsync"/> does, connects a client of the runtime to it once, and gets
    /// whether the handshake completes. The client is an <see cref="SslStream"/> with the default TLS options (the TLS
    /// stack of the client under test, which sets no TLS version either) that trusts only the certificate of the server.
    /// The TLS policy of the machine applies to it as to the client under test, so a test can expect what the runtime
    /// does on this machine: for example, with <c>MinProtocol = TLSv1.3</c> in the OpenSSL configuration, it does not
    /// connect to a TLS 1.2 server. A CI lane that sets <see cref="RequiredVariable"/> must run the case that the server
    /// is for, so there the handshake must complete.
    /// </summary>
    /// <param name="groups">The key-exchange groups that the server accepts, as for <see cref="StartOrSkipAsync"/>.</param>
    /// <param name="tls12">Accepts only TLS 1.2, as for <see cref="StartOrSkipAsync"/>.</param>
    /// <returns><c>true</c> if the handshake completes.</returns>
    internal static async Task<bool> RuntimeConnectsAsync(string groups, bool tls12 = false)
    {
        await using OpenSslTestServer server = await StartOrSkipAsync(groups, Array.Empty<byte>(), tls12: tls12).ConfigureAwait(false);
        using var socket = new TcpClient();
        await socket.ConnectAsync(IPAddress.Loopback, server.Port).ConfigureAwait(false);
        using var stream = new SslStream(socket.GetStream());
        byte[] trusted = server.CertificateData;
        var options = new SslClientAuthenticationOptions
        {
            TargetHost = HostName,
            RemoteCertificateValidationCallback = (_, certificate, _, _) =>
                certificate is not null && certificate.GetRawCertData().AsSpan().SequenceEqual(trusted),
        };
        try
        {
            await stream.AuthenticateAsClientAsync(options).WaitAsync(StartTimeout).ConfigureAwait(false);
            return true;
        }
        catch (Exception e) when (e is AuthenticationException or IOException)
        {
            if (IsRequired || IsClassical(Requirement))
                throw new AssertionException($"A client of the runtime with the default TLS options does not connect to the server (-groups {groups}{(tls12 ? ", TLS 1.2" : string.Empty)}) on this machine: {e.Message} {RequiredVariable} is {Requirement}, so the CI lane must run on a machine where it connects. Check the OpenSSL configuration of the machine (MinProtocol, MaxProtocol, Groups, a crypto policy).{Environment.NewLine}openssl s_server stderr:{Environment.NewLine}{server.Errors}");
            return false;
        }
    }

    /// <summary>
    /// Gets whether the client offers X25519MLKEM768 on this runtime, as the table <c>HybridSupport</c> says.
    /// Call it after <see cref="StartOrSkipAsync"/>, which skips a test on an OS other than Linux.
    /// </summary>
    /// <param name="row">The row of the table, with the OpenSSL version of the runtime, for a failure message.</param>
    /// <returns><c>true</c> if the table says that the client offers X25519MLKEM768.</returns>
    /// <exception cref="AssertionException">The table has no row for the OpenSSL version of the runtime, or
    /// <see cref="RequiredVariable"/> is <c>classical</c> and the table marks the runtime "yes".</exception>
    /// <exception cref="InvalidOperationException">The OS is not Linux.</exception>
    internal static bool TableSaysHybrid(out string row)
    {
        if (!OperatingSystem.IsLinux())
            throw new InvalidOperationException("The hybrid support table is for .NET on Linux. Call it after StartOrSkipAsync, which skips a test on another OS.");

        return TableSaysHybrid(SafeEvpPKeyHandle.OpenSslVersion, Requirement, out row);
    }

    /// <summary>
    /// Gets whether the table <c>HybridSupport</c> says that the client offers X25519MLKEM768 on an OpenSSL, in a CI
    /// lane with the value <paramref name="requirement"/> of <see cref="RequiredVariable"/>. The lanes that set it to
    /// <c>classical</c> are the ones that check the "no" row, so there a "yes" row fails: such a lane would check no
    /// "no" row, with no failure. (A <c>true</c> lane on a runtime with the "no" row fails in the hybrid cases, in
    /// <see cref="FailIfHybridIsRequired"/>.)
    /// </summary>
    /// <param name="version">The <c>OPENSSL_VERSION_NUMBER</c> of the OpenSSL.</param>
    /// <param name="requirement">The value of <see cref="RequiredVariable"/>.</param>
    /// <param name="row">The row of the table, with the OpenSSL version, for a failure message.</param>
    /// <returns><c>true</c> if the table says that the client offers X25519MLKEM768.</returns>
    /// <exception cref="AssertionException">The table has no row for <paramref name="version"/>, or
    /// <paramref name="requirement"/> is <c>classical</c> and the row is "yes".</exception>
    internal static bool TableSaysHybrid(long version, string requirement, out string row)
    {
        bool offersHybrid = LookUpRow(version, out row);
        if (offersHybrid && IsClassical(requirement))
            throw new AssertionException($"{RequiredVariable} is classical, so this CI lane must check the \"no\" row of the hybrid support table, but this runtime has the row \"{row}\". Run the lane on a runtime that the table marks \"no\", or set the variable to true if no lane is to check the \"no\" row.");

        return offersHybrid;
    }

    // The row of the table HybridSupport for an OpenSSL version, with no check of the CI lane. Only the overload of
    // TableSaysHybrid with a requirement calls it, so each caller names a requirement (the unit tests give null).
    private static bool LookUpRow(long version, out string row)
    {
        // OPENSSL_VERSION_NUMBER is 0xMNN00PP0 (major, minor, patch) from OpenSSL 3.0, and 0x10101PPS (patch letter,
        // status) for OpenSSL 1.1.1.
        bool isVersion3 = version >= 0x30000000 && version <= 0xFFFFFFFFL;
        bool isRelease = isVersion3 ? (version & 0x000FF00F) == 0 : (version & ~0xFFFL) == OpenSsl111;
        string name = isVersion3
            ? $"{version >> 28}.{(version >> 20) & 0xFF}.{(version >> 4) & 0xFF}"
            : $"{version >> 28}.{(version >> 20) & 0xFF}.{(version >> 12) & 0xFF}";
        foreach ((long minimumVersion, bool offersHybrid, string reason) in HybridSupport)
        {
            if (isRelease && version >= minimumVersion)
            {
                row = $"runtime OpenSSL {name} (0x{version:X}): {(offersHybrid ? "yes" : "no")}, {reason}";
                return offersHybrid;
            }
        }

        throw new AssertionException($"The hybrid support table in OpenSslTestServer has no row for the runtime OpenSSL version 0x{version:X}. Update the table: add a row that says whether this OpenSSL offers X25519MLKEM768, or, if the number has a form of release that TableSaysHybrid does not know, change the check of the form.");
    }

    /// <summary>
    /// Gets whether an OpenSSL is a release that has no TLS 1.3 (1.0 and 1.1.0: a number from 1.0.0 to before 1.1.1),
    /// so that the tests cannot run on it. On any other number that is no release, the tests run, and the table check
    /// fails on it.
    /// </summary>
    /// <param name="version">The <c>OPENSSL_VERSION_NUMBER</c> of the OpenSSL.</param>
    /// <returns><c>true</c> if the OpenSSL is 1.0 or 1.1.0.</returns>
    internal static bool HasNoTls13(long version) => version >= OpenSsl10 && version < OpenSsl111;

    /// <summary>
    /// Fails the test when <see cref="RequiredVariable"/> is set: the CI lanes that set it must run the hybrid checks,
    /// so they need a runtime that the table marks "yes".
    /// </summary>
    /// <param name="row">The row of the table that marks this runtime "no".</param>
    internal static void FailIfHybridIsRequired(string row)
    {
        if (IsRequired)
            throw new AssertionException($"The hybrid support table marks this runtime \"no\" ({row}). {RequiredVariable} is set, so the hybrid checks must run on a runtime that offers X25519MLKEM768.");
    }

    /// <summary>
    /// Starts a server that accepts only <paramref name="groups"/>. Skips the test when this machine cannot run it: not
    /// Linux, a runtime OpenSSL with no TLS 1.3, no <c>openssl</c> command, or an <c>openssl</c> command that cannot
    /// set the groups (one older than 3.5 for an ML-KEM group) or cannot trace the handshakes.
    /// </summary>
    /// <param name="groups">The key-exchange groups that the server accepts, as OpenSSL names them, separated by
    /// colons.</param>
    /// <param name="reply">The bytes to send to the client after each handshake.</param>
    /// <param name="traceHandshakes">Runs the server with <c>-trace</c>, so that it records
    /// <see cref="ClientHelloGroups"/> and <see cref="ServerHelloGroups"/>.</param>
    /// <param name="tls12">Accepts only TLS 1.2, in place of only TLS 1.3. For a TLS 1.2 handshake, the trace reader
    /// records the groups of the ClientHello, but no group of the ServerHello.</param>
    /// <returns>The running server.</returns>
    internal static async Task<OpenSslTestServer> StartOrSkipAsync(string groups, byte[] reply, bool traceHandshakes = false, bool tls12 = false)
    {
        // On Windows and macOS, .NET does not use OpenSSL for TLS.
        if (!OperatingSystem.IsLinux())
            throw Unsupported("The test needs Linux, where .NET uses the system OpenSSL for TLS.");

        // The table and most servers need TLS 1.3.
        if (HasNoTls13(SafeEvpPKeyHandle.OpenSslVersion))
            throw Unsupported($"The runtime OpenSSL (0x{SafeEvpPKeyHandle.OpenSslVersion:X}) has no TLS 1.3, which the tests need.");

        // A new directory that only this user can read and write (mode 0700): the server key is in it.
        string directory = Directory.CreateTempSubdirectory("openssl-test-server-").FullName;
        string certificatePath = Path.Combine(directory, "server.pem");
        string keyPath = Path.Combine(directory, "server.key");

        Process process;
        byte[] certificateData;
        try
        {
            certificateData = WriteSelfSignedCertificate(certificatePath, keyPath);

            var startInfo = new ProcessStartInfo("openssl")
            {
                UseShellExecute = false,
                RedirectStandardInput = true,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
            };
            foreach (string argument in new[] { "s_server", "-accept", "127.0.0.1:0", tls12 ? "-tls1_2" : "-tls1_3", "-groups", groups, "-cert", certificatePath, "-key", keyPath })
            {
                startInfo.ArgumentList.Add(argument);
            }

            if (traceHandshakes)
                startInfo.ArgumentList.Add("-trace");

            // Without this file, the server reads the OpenSSL configuration of the machine, and a policy there can
            // change the group that it selects. The client under test keeps the configuration of the machine.
            string configurationPath = Path.Combine(directory, "openssl.cnf");
            WriteNewFile(configurationPath, string.Empty);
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

        var server = new OpenSslTestServer(process, directory, certificatePath, certificateData, reply);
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
                throw Unsupported(message, needsHybridCommand: true);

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

    private static string Requirement => Environment.GetEnvironmentVariable(RequiredVariable);

    private static bool IsRequired => string.Equals(Requirement, "true", StringComparison.OrdinalIgnoreCase);

    private static bool IsClassical(string requirement) => string.Equals(requirement, "classical", StringComparison.OrdinalIgnoreCase);

    // A skip is a failure when the variable is true. When it is classical, only a server that needs an openssl command
    // of 3.5 or later is skipped.
    private static ResultStateException Unsupported(string reason, bool needsHybridCommand = false)
        => IsRequired || (!needsHybridCommand && IsClassical(Requirement))
            ? new AssertionException($"{reason} {RequiredVariable} is {Requirement}, so the test must run.")
            : new IgnoreException(reason);

    private static int CountOf(string value, string text)
    {
        int count = 0;
        for (int index = value.IndexOf(text, StringComparison.Ordinal); index >= 0; index = value.IndexOf(text, index + text.Length, StringComparison.Ordinal))
        {
            count++;
        }

        return count;
    }

    // Reads the code point at the end of a trace line, for example 23 in "secp256r1 (P-256) (23)".
    private static bool TryReadCodePoint(string line, out int code)
    {
        code = 0;
        int open = line.LastIndexOf('(');
        return open >= 0 && line.EndsWith(")", StringComparison.Ordinal)
            && int.TryParse(line.AsSpan(open + 1, line.Length - open - 2), NumberStyles.None, CultureInfo.InvariantCulture, out code);
    }

    private static byte[] WriteSelfSignedCertificate(string certificatePath, string keyPath)
    {
        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        using X509Certificate2 certificate = CreateCertificateRequest(key).CreateSelfSigned(DateTimeOffset.UtcNow.AddHours(-1), DateTimeOffset.UtcNow.AddHours(1));
        WriteNewFile(certificatePath, new string(PemEncoding.Write("CERTIFICATE", certificate.RawData)));
        WriteNewFile(keyPath, new string(PemEncoding.Write("PRIVATE KEY", key.ExportPkcs8PrivateKey())));
        return certificate.RawData;
    }

    // The server certificate is ECDSA P-256, for the host name and the loopback address.
    private static CertificateRequest CreateCertificateRequest(ECDsa key)
    {
        var request = new CertificateRequest($"CN={HostName}", key, HashAlgorithmName.SHA256);
        var names = new SubjectAlternativeNameBuilder();
        names.AddDnsName(HostName);
        names.AddIpAddress(IPAddress.Loopback);
        request.CertificateExtensions.Add(names.Build());
        return request;
    }

    // Creates the file, and fails if it is there, so the file is always the one that this method writes.
    private static void WriteNewFile(string path, string content)
    {
        using var file = new FileStream(path, FileMode.CreateNew, FileAccess.Write);
        using var writer = new StreamWriter(file);
        writer.Write(content);
    }

    // s_server writes "ACCEPT <address>:<port>" when it listens, and "CIPHER is <suite>" after each handshake. Then it
    // copies the data of the client to stdout and its stdin to the client. A chunk on stdin that starts with a
    // command letter of s_server (for example 'Q', 'q', 'r' or 'P') is a command, so a reply must not start with one.
    // With -trace, it also prints each TLS record, which HandshakeTrace reads.
    private async Task ReadOutputAsync()
    {
        string line;
        try
        {
            while ((line = await process.StandardOutput.ReadLineAsync().ConfigureAwait(false)) is not null)
            {
                trace.Read(line);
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
                    Interlocked.Increment(ref handshakes);
                    Stream input = process.StandardInput.BaseStream;
                    await input.WriteAsync(reply).ConfigureAwait(false);
                    await input.FlushAsync().ConfigureAwait(false);
                }
            }
        }
        catch (Exception e) when (e is ObjectDisposedException or IOException)
        {
            // The dispose closed the output while a child process still had the pipe open, or killed s_server before
            // the reply to a handshake was written.
        }

        listening.TrySetResult(Exited);
    }

    /// <summary>
    /// Reads the ClientHellos and ServerHellos in the output of <c>openssl s_server -trace</c>, one line at a time. The
    /// lines of a message are indented. In a ClientHello, the supported_groups extension has one line
    /// "&lt;name&gt; (&lt;code&gt;)" for each group, and an empty line or a line that is not indented ends the message.
    /// In a ServerHello, the key_share extension has the line "NamedGroup: &lt;name&gt; (&lt;code&gt;)" with the group
    /// that the server selected. OpenSSL 3.0 and 3.5 print the same message lines, but name a record "Received Record"
    /// (3.0) or "Received TLS Record" (3.5), and "Sent ..." in the same way. For a group that the command does not
    /// know, the name is "UNKNOWN".
    /// </summary>
    internal sealed class HandshakeTrace
    {
        private const string NamedGroup = "NamedGroup: ";
        private readonly List<int> serverHelloGroups = new();
        private readonly List<int[]> clientHelloGroups = new();
        private readonly List<int> offered = new();
        private bool inServerHello;
        private bool inClientHello;
        private bool inSupportedGroups;

        /// <summary>Gets the code point of the group of each ServerHello, in order.</summary>
        internal IReadOnlyList<int> ServerHelloGroups
        {
            get
            {
                lock (serverHelloGroups)
                {
                    return serverHelloGroups.ToArray();
                }
            }
        }

        /// <summary>Gets the code points of the supported_groups extension of each ClientHello, in order.</summary>
        internal IReadOnlyList<int[]> ClientHelloGroups
        {
            get
            {
                lock (clientHelloGroups)
                {
                    return clientHelloGroups.ToArray();
                }
            }
        }

        /// <summary>Reads the next line of the output.</summary>
        /// <param name="line">The line, with no line end.</param>
        internal void Read(string line)
        {
            if (inClientHello && (line.Length == 0 || !char.IsWhiteSpace(line[0])))
            {
                inClientHello = false;
                lock (clientHelloGroups)
                {
                    clientHelloGroups.Add(offered.ToArray());
                }
            }

            string trimmed = line.TrimStart();
            if (inClientHello)
            {
                if (trimmed.StartsWith("extension_type=", StringComparison.Ordinal))
                    inSupportedGroups = trimmed.StartsWith("extension_type=supported_groups(", StringComparison.Ordinal);
                else if (inSupportedGroups && TryReadCodePoint(trimmed, out int code))
                    offered.Add(code);
            }
            else if (trimmed.StartsWith("ClientHello, ", StringComparison.Ordinal))
            {
                inClientHello = true;
                inSupportedGroups = false;
                offered.Clear();
            }
            else if (line is "Sent Record" or "Received Record" or "Sent TLS Record" or "Received TLS Record")
            {
                // A guard: a ServerHello with no key_share (not TLS 1.3) ends at its record, so that a NamedGroup line
                // later in the output is not taken as its group.
                inServerHello = false;
            }
            else if (trimmed.StartsWith("ServerHello, ", StringComparison.Ordinal))
            {
                inServerHello = true;
            }
            else if (inServerHello && trimmed.StartsWith(NamedGroup, StringComparison.Ordinal))
            {
                inServerHello = false;

                // A line with no code point records 0, so that a check of the group fails.
                TryReadCodePoint(trimmed, out int code);
                lock (serverHelloGroups)
                {
                    serverHelloGroups.Add(code);
                }
            }
        }
    }
}
