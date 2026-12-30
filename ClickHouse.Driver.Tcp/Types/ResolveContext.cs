namespace ClickHouse.Driver.Tcp.Types;

/// <summary>
/// Information a codec factory needs in addition to the type string.
/// </summary>
internal readonly struct ResolveContext
{
    /// <summary>
    /// The server/session timezone (an IANA id such as <c>UTC</c> or <c>Europe/London</c>), used to resolve the
    /// offset of a timezone-bearing column whose type string omits an explicit timezone. Empty when unknown.
    /// </summary>
    public string ServerTimezone { get; init; }

    /// <summary>Whether the schema comes from an external table supplied by the caller.</summary>
    public bool IsExternalTable { get; init; }

    /// <summary>
    /// A context with no server timezone. Timezone-less writes fall back to UTC.
    /// </summary>
    public static ResolveContext ForWrite => default;
}
