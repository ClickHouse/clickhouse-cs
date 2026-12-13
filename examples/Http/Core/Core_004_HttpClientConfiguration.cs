using System.Net;
using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.Utility;

namespace ClickHouse.Driver.Examples;

/// <summary>
/// Demonstrates how to provide your own HttpClient or IHttpClientFactory to ClickHouseClient.
/// This is important for:
/// - Custom SSL/TLS configuration (certificates, validation)
/// - Proxy configuration
/// - Custom timeout settings
/// - Connection pooling control
/// - Integration with dependency injection
///
/// <para>
/// <strong>IMPORTANT: When providing your own HttpClient, YOU are responsible for:</strong>
/// <list type="bullet">
/// <item>Leaving automatic decompression off — the driver decodes compressed responses itself, and a
/// mask also widens the outgoing Accept-Encoding (see Advanced_011_Compression)</item>
/// <item>Setting appropriate timeouts</item>
/// <item>Certificate validation</item>
/// <item>Disposal (if not using DI)</item>
/// </list>
/// </para>
///
/// <para>
/// <strong>Connection Idle Timeout:</strong>
/// If you provide your own HttpClient/HttpClientFactory, ensure that the client-side
/// idle connection timeout is SMALLER than the server's keep_alive_timeout setting.
/// ClickHouse Cloud default keep_alive_timeout: 10 seconds.
/// </para>
/// </summary>
public static class HttpClientConfiguration
{
    public static async Task Run()
    {
        Console.WriteLine("HttpClient Configuration Examples\n");

        // Example 1: ClickHouseClient with custom HttpClient
        Console.WriteLine("1. ClickHouseClient with custom HttpClient:");
        await Example1_CustomHttpClient();

        // Example 2: SSL/TLS configuration
        Console.WriteLine("\n2. Custom SSL/TLS configuration:");
        await Example2_SslConfiguration();

        // Example 3: Proxy configuration
        Console.WriteLine("\n3. Proxy configuration:");
        await Example3_ProxyConfiguration();

        // Example 4: Using IHttpClientFactory (without DI)
        Console.WriteLine("\n4. Using IHttpClientFactory directly:");
        await Example4_HttpClientFactory();

        Console.WriteLine("\nAll HttpClient configuration examples completed!");
    }

    private static async Task Example1_CustomHttpClient()
    {
        // Create a custom HttpClient with specific configuration
        var handler = new SocketsHttpHandler
        {
            // No AutomaticDecompression: the driver decodes compressed responses itself, and a mask here
            // would also add its codecs to the outgoing Accept-Encoding, widening what the driver asked for.

            // Optional: Configure other handler settings
            MaxConnectionsPerServer = 10,
            UseProxy = false,

            // IMPORTANT: Set idle timeout smaller than server's keep_alive_timeout
            // ClickHouse Cloud default keep_alive_timeout: 10 seconds
            PooledConnectionIdleTimeout = TimeSpan.FromSeconds(5),
        };

        var httpClient = new HttpClient(handler)
        {
            // Set custom timeout for individual requests
            Timeout = TimeSpan.FromMinutes(5),
        };

        // Pass the HttpClient via settings
        var settings = new ClickHouseClientSettings(ExampleConfig.HttpConnectionString)
        {
            HttpClient = httpClient,
        };

        // Option A: Use ClickHouseClient directly (recommended for new code)
        using var client = new ClickHouseClient(settings);
        var version = await client.ExecuteScalarAsync("SELECT version()");
        Console.WriteLine($"   Using ClickHouseClient: {version}");

        // Option B: Use ClickHouseConnection for ADO.NET compatibility
        using var connection = new ClickHouseConnection(settings);
        await connection.OpenAsync();
        version = await connection.ExecuteScalarAsync("SELECT version()");
        Console.WriteLine($"   Using ClickHouseConnection: {version}");
    }

    private static async Task Example2_SslConfiguration()
    {
        Console.WriteLine("   Configuring SSL/TLS for secure connections:");

        // Example A: Skip certificate validation (NOT RECOMMENDED for production)
        Console.WriteLine("\n   A. Skip certificate validation (development/testing only):");
        var insecureSettings = new ClickHouseClientSettings
        {
            Host = "localhost",
            Protocol = "https",
            Port = 8443, // The HTTPS port of the server
            SkipServerCertificateValidation = true, // Use built-in option
        };

        Console.WriteLine("     Using SkipServerCertificateValidation = true");

        // Example B: Trust only a private certificate authority (CA)
        Console.WriteLine("\n   B. Trust only a private certificate authority:");
        Console.WriteLine("     Chain policy with X509ChainTrustMode.CustomRootTrust and the root certificate of the CA");

        // Note: Not executing this example as it requires HTTPS setup and the certificate of your CA.
        // The first query makes the TLS handshake and checks the certificate.
        // using var secureClient = new ClickHouseClient(CreatePinnedRootSettings("/path/to/ca.pem"));
        // Console.WriteLine(await secureClient.ExecuteScalarAsync("SELECT version()"));
    }

    private static ClickHouseClientSettings CreatePinnedRootSettings(string caCertificatePath)
    {
        var policy = new X509ChainPolicy
        {
            // Trust only the certificates in CustomTrustStore, not the trust store of the host.
            TrustMode = X509ChainTrustMode.CustomRootTrust,

            // The SslStream default. A new X509ChainPolicy checks revocation online, and the handshake
            // then fails for a certificate without revocation information.
            RevocationMode = X509RevocationMode.NoCheck,
        };
        policy.CustomTrustStore.ImportFromPemFile(caCertificatePath);

        var handler = new SocketsHttpHandler
        {
            // No AutomaticDecompression: the driver decompresses responses itself (see Example 1).
            PooledConnectionIdleTimeout = TimeSpan.FromSeconds(5),
            SslOptions = new SslClientAuthenticationOptions
            {
                // The handshake builds the chain with this policy. It still checks the host name and the
                // validity period.
                CertificateChainPolicy = policy,
            },
        };

        var httpClient = new HttpClient(handler) { Timeout = TimeSpan.FromMinutes(5) };

        return new ClickHouseClientSettings
        {
            Host = "localhost",
            Protocol = "https",
            Port = 8443, // The HTTPS port of the server
            HttpClient = httpClient,
        };
    }

    private static async Task Example3_ProxyConfiguration()
    {
        Console.WriteLine("   Configuring HTTP proxy:");

        var handler = new HttpClientHandler
        {
            // No AutomaticDecompression: the driver decompresses responses itself (see Example 1).

            // Enable proxy
            UseProxy = true,
            Proxy = new WebProxy
            {
                Address = new Uri("http://proxy.example.com:8080"),

                // Proxy credentials if required
                Credentials = new NetworkCredential("proxyuser", "proxypassword"),

                // Bypass proxy for local addresses
                BypassProxyOnLocal = true,

                // Specific addresses to bypass
                BypassList = new[] { "localhost", "127.0.0.1", "internal.company.com" },
            },
        };

        var httpClient = new HttpClient(handler) { Timeout = TimeSpan.FromMinutes(5) };

        var settings = new ClickHouseClientSettings
        {
            Host = "clickhouse.example.com",
            HttpClient = httpClient,
        };

        // Note: Not executing this example as it requires proxy setup
        // using var connection = new ClickHouseConnection(settings);
        // await connection.OpenAsync();
    }

    private static async Task Example4_HttpClientFactory()
    {
        Console.WriteLine("   Using IHttpClientFactory without DI:");
        Console.WriteLine("   (See Core_003_DependencyInjection.cs for DI integration)\n");

        // You can create a simple factory implementation
        var factory = new SimpleHttpClientFactory();

        var settings = new ClickHouseClientSettings(ExampleConfig.HttpConnectionString)
        {
            HttpClientFactory = factory,
            HttpClientName = "ClickHouseClient", // Optional: factory can use this name
        };

        // Option A: Use ClickHouseClient directly (recommended for new code)
        using var client = new ClickHouseClient(settings);
        var version = await client.ExecuteScalarAsync("SELECT version()");
        Console.WriteLine($"   Using ClickHouseClient: {version}");

        // Option B: Use ClickHouseConnection for ADO.NET compatibility
        using var connection = new ClickHouseConnection(settings);
        await connection.OpenAsync();
        version = await connection.ExecuteScalarAsync("SELECT version()");
        Console.WriteLine($"   Using ClickHouseConnection: {version}");

        // Factory handles disposal
    }

    // Simple IHttpClientFactory implementation for demonstration
    private class SimpleHttpClientFactory : IHttpClientFactory
    {
        private readonly HttpClient _client;

        public SimpleHttpClientFactory()
        {
            var handler = new SocketsHttpHandler
            {
                // No AutomaticDecompression: the driver decompresses responses itself (see Example 1).
                MaxConnectionsPerServer = 10, // Controls connection pool size
                PooledConnectionIdleTimeout = TimeSpan.FromSeconds(5), // Always set to a value lower than server-side idle timeout (10s for Cloud)
            };

            _client = new HttpClient(handler)
            {
                Timeout = TimeSpan.FromMinutes(5),
            };
        }

        public HttpClient CreateClient(string name)
        {
            return _client;
        }
    }
}
