#nullable enable
using System;
using System.Collections.Generic;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.ADO.Parameters;
using ClickHouse.Driver.ADO.Readers;
using ClickHouse.Driver.ExternalTables;

namespace ClickHouse.Driver;

/// <summary>
/// Options for query execution that can override client-level defaults.
/// </summary>
public class QueryOptions
{
    /// <summary>
    /// Gets or sets the query identifier for tracking and logging purposes.
    /// If not provided, a GUID will be generated.
    /// For batch inserts, each batch gets a unique suffixed ID ({queryId}-1, {queryId}-2, etc.).
    /// </summary>
    public string? QueryId { get; init; }

    /// <summary>
    /// Gets or sets the database to use for this query, overriding the client default.
    /// </summary>
    public string? Database { get; init; }

    /// <summary>
    /// Gets or sets the roles to use for this query, overriding the client default.
    /// </summary>
    public IReadOnlyList<string>? Roles { get; init; }

    /// <summary>
    /// Gets the tables to send with this SQL query. Requires a request without a session ID.
    /// Keep the tables and their values unchanged until the query completes or the enumerator is disposed.
    /// </summary>
    public IReadOnlyList<ClickHouseExternalTable>? ExternalTables { get; init; }

    /// <summary>
    /// Gets or sets custom ClickHouse settings for this query (e.g., max_threads, max_memory_usage).
    /// </summary>
    public IDictionary<string, object>? CustomSettings { get; init; }

    /// <summary>
    /// Gets or sets custom HTTP headers to send with each request.
    /// These headers are applied after the default headers, allowing you to override most headers.
    /// The following headers cannot be overridden and will be silently ignored:
    /// Connection, Authorization, User-Agent
    /// Default: null
    /// </summary>
    public IReadOnlyDictionary<string, string>? CustomHeaders { get; init; }

    /// <summary>
    /// Gets or sets whether to use sessions for the connection.
    /// If set to null, will not override client settings.
    /// Default: null
    /// </summary>
    public bool? UseSession { get; init; }

    /// <summary>
    /// Gets or sets the session ID to use (the value is only used if UseSession is true).
    /// Default: null
    /// </summary>
    public string? SessionId { get; init; }

    /// <summary>
    /// Gets or sets the bearer token for JWT authentication.
    /// When set, Bearer authentication is used instead of Basic authentication
    /// (Username and Password are ignored for the Authorization header).
    /// The token should be provided as-is (already encoded if required by your auth provider).
    /// Default: null
    /// </summary>
    public string? BearerToken { get; init; }

    /// <summary>
    /// Gets or sets a custom resolver for mapping .NET types to ClickHouse types for this query,
    /// overriding <see cref="ClickHouseClientSettings.ParameterTypeResolver"/>.
    /// Return null from the resolver to fall through to default behavior.
    /// Default: null (use client-level resolver)
    /// </summary>
    public IParameterTypeResolver? ParameterTypeResolver { get; init; }

    /// <summary>
    /// Gets or sets a custom formatter for serializing parameter values for this query,
    /// overriding <see cref="ClickHouseClientSettings.ParameterFormatter"/>.
    /// Return null from the formatter to fall through to default formatting.
    /// Default: null (use client-level formatter)
    /// </summary>
    public IParameterFormatter? ParameterFormatter { get; init; }

    /// <summary>
    /// Gets or sets a custom converter for same-type transformation of values returned by the data reader
    /// for this query, overriding <see cref="ClickHouseClientSettings.ReadValueConverter"/>.
    /// Default: null (use client-level converter)
    /// </summary>
    public IReadValueConverter? ReadValueConverter { get; init; }

    /// <summary>
    /// Gets or sets the maximum execution time for this query.
    /// When set, this value is passed to ClickHouse as the max_execution_time setting,
    /// which causes the server to cancel the query if it exceeds this duration.
    /// Default: null (no limit)
    /// </summary>
    public TimeSpan? MaxExecutionTime { get; init; }

    /// <summary>
    /// Gets or sets the HTTP <c>Accept-Encoding</c> header value sent with this query's request,
    /// overriding both <see cref="ADO.ClickHouseClientSettings.AcceptEncoding"/> and the codecs the
    /// driver advertises by default (<c>zstd, lz4, gzip, deflate</c>).
    /// </summary>
    /// <remarks>
    /// Whichever codec the server answers with is decoded transparently, so this only needs setting to
    /// steer that choice — <c>"lz4"</c> instead of the advertised default, say, or <c>"identity"</c>
    /// to opt one query out.
    /// <c>snappy</c> cannot be decoded and fails with an actionable error; to consume it,
    /// use <see cref="IClickHouseClient.ExecuteRawResultAsync"/> and decode the body yourself. ClickHouse
    /// scans the header in its own fixed preference order and ignores q-values, so only a token's presence
    /// matters, not its position. Setting this also forces <c>enable_http_compression=1</c>.
    /// </remarks>
    public string? AcceptEncoding { get; init; }

    /// <summary>
    /// Creates a new <see cref="QueryOptions"/> with the same settings but a different <see cref="QueryId"/>.
    /// </summary>
    internal QueryOptions WithQueryId(string queryId)
    {
        return new QueryOptions
        {
            QueryId = queryId,
            Database = Database,
            Roles = Roles,
            ExternalTables = ExternalTables,
            CustomSettings = CustomSettings,
            CustomHeaders = CustomHeaders,
            UseSession = UseSession,
            SessionId = SessionId,
            BearerToken = BearerToken,
            ParameterTypeResolver = ParameterTypeResolver,
            ParameterFormatter = ParameterFormatter,
            ReadValueConverter = ReadValueConverter,
            MaxExecutionTime = MaxExecutionTime,
            AcceptEncoding = AcceptEncoding,
        };
    }
}
