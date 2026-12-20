using System;

namespace ClickHouse.Driver.Tests.Attributes;

/// <summary>
/// Version parsing and comparison rules for the version test gates
/// (<see cref="FromVersionAttribute"/> and <see cref="IgnoreInVersionAttribute"/>).
/// </summary>
/// <remarks>
/// The suite reads the server version from <c>CLICKHOUSE_VERSION</c>, a CI matrix value such as
/// <c>26.8</c>, or from <c>SELECT version()</c>, a four-part value such as <c>26.8.49.6</c>.
/// <see cref="Version"/> keeps the parts that a string does not name at -1, and -1 sorts before 0.
/// A gate such as <c>[FromVersion(26, 8)]</c> names 26.8.0.0, so without normalization it is newer
/// than the parsed server version 26.8 and the test is skipped on the 26.8 CI job even though the
/// server is that version.
/// </remarks>
internal static class VersionGate
{
    /// <summary>
    /// Reports whether a <c>CLICKHOUSE_VERSION</c> value is unset or asks for a moving tag, in
    /// which case the suite reads the version from the server.
    /// </summary>
    internal static bool IsUnsetOrLatest(string versionString) =>
        string.IsNullOrEmpty(versionString) || versionString == "latest" || versionString == "head";

    /// <summary>
    /// Parses a version string such as <c>26.8</c>, <c>26.8.49.6</c> or an image tag such as
    /// <c>clickhouse/clickhouse-server:26.8</c>. Only the part after the last colon is used.
    /// </summary>
    internal static Version ParseServerVersion(string versionString)
    {
        var colon = versionString.LastIndexOf(':');
        var value = colon >= 0 ? versionString.Substring(colon + 1) : versionString;
        return Version.Parse(value.Trim());
    }

    /// <summary>
    /// Replaces the -1 components that <see cref="Version.Parse(string)"/> leaves for an omitted
    /// part with 0, so that <c>26.8</c> compares equal to a gate of 26.8.0.0.
    /// </summary>
    internal static Version NormalizeServerVersion(Version server) =>
        new Version(
            Math.Max(server.Major, 0),
            Math.Max(server.Minor, 0),
            Math.Max(server.Build, 0),
            Math.Max(server.Revision, 0));

    /// <summary>
    /// Reports whether a test gated with <paramref name="gate"/> runs on <paramref name="server"/>.
    /// The test runs when the server version is greater than or equal to the gate.
    /// </summary>
    internal static bool IsFromVersion(Version server, Version gate) =>
        NormalizeServerVersion(server) >= gate;

    /// <summary>
    /// Reports whether a test is ignored on <paramref name="server"/> by the given version parts.
    /// A part of -1 is not specified and matches every value. A specified build or revision only
    /// matches a server version that names that same component.
    /// </summary>
    internal static bool IsIgnoredInVersion(Version server, int major, int minor, int build, int revision)
    {
        if (major != server.Major)
            return false;
        if (minor != -1 && minor != server.Minor)
            return false;
        if (build != -1 && build != server.Build)
            return false;
        if (revision != -1 && revision != server.Revision)
            return false;

        return true;
    }
}
