using System;
using System.Collections.Generic;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Attributes;

/// <summary>
/// Unit tests for the version comparisons of <see cref="FromVersionAttribute"/> and
/// <see cref="IgnoreInVersionAttribute"/>.
/// </summary>
public class VersionGateTests
{
    private static IEnumerable<TestCaseData> FromVersionCases()
    {
        // A matrix version such as CLICKHOUSE_VERSION=26.8 must pass a gate of 26.8.
        yield return new TestCaseData("26.8", "26.8.0.0", true);
        yield return new TestCaseData("26.8", "26.8.1.0", false);
        yield return new TestCaseData("26.8.49.6", "26.8.0.0", true);
        yield return new TestCaseData("26.8.49.6", "26.8.49.6", true);
        yield return new TestCaseData("26.8.49.6", "26.8.49.7", false);
        yield return new TestCaseData("26.3", "26.8.0.0", false);
        yield return new TestCaseData("26.10", "26.8.0.0", true);
        yield return new TestCaseData("27.0", "26.8.0.0", true);
        yield return new TestCaseData("26.0", "26.0.1.0", false);
        yield return new TestCaseData("clickhouse/clickhouse-server:26.8", "26.8.0.0", true);
    }

    [TestCaseSource(nameof(FromVersionCases))]
    public void IsFromVersion_ServerVersionComparedWithGate_ReturnsExpected(
        string serverVersion,
        string gateVersion,
        bool expected)
    {
        var server = VersionGate.ParseServerVersion(serverVersion);
        var gate = Version.Parse(gateVersion);

        Assert.That(VersionGate.IsFromVersion(server, gate), Is.EqualTo(expected));
    }

    private static IEnumerable<TestCaseData> IgnoreInVersionCases()
    {
        // Build B matches only build B, not every build of X.Y.
        yield return new TestCaseData("26.8.49.6", 26, 8, 49, 6, true);
        yield return new TestCaseData("26.8.49.6", 26, 8, 49, -1, true);
        yield return new TestCaseData("26.8.49.6", 26, 8, 999, -1, false);
        yield return new TestCaseData("26.8.49.6", 26, 8, 48, -1, false);
        yield return new TestCaseData("26.8.49.6", 26, 8, 49, 5, false);
        yield return new TestCaseData("26.8.49.6", 26, 8, -1, -1, true);
        yield return new TestCaseData("26.8.49.6", 26, 9, -1, -1, false);
        yield return new TestCaseData("26.8.49.6", 27, -1, -1, -1, false);
        yield return new TestCaseData("27.1.0.1", 27, -1, -1, -1, true);
        yield return new TestCaseData("26.8", 26, 8, -1, -1, true);
        yield return new TestCaseData("26.8", 26, 8, 49, -1, false);
        yield return new TestCaseData("26.8.49.6", 26, -1, -1, -1, true);
    }

    [TestCaseSource(nameof(IgnoreInVersionCases))]
    public void IsIgnoredInVersion_ServerVersionComparedWithGateParts_ReturnsExpected(
        string serverVersion,
        int major,
        int minor,
        int build,
        int revision,
        bool expected)
    {
        var server = VersionGate.ParseServerVersion(serverVersion);

        Assert.That(
            VersionGate.IsIgnoredInVersion(server, major, minor, build, revision),
            Is.EqualTo(expected));
    }

    [TestCase(null, true)]
    [TestCase("", true)]
    [TestCase("latest", true)]
    [TestCase("head", true)]
    [TestCase("26.8", false)]
    [TestCase("26.8.49.6", false)]
    public void IsUnsetOrLatest_VersionString_ReturnsExpected(string versionString, bool expected)
    {
        Assert.That(VersionGate.IsUnsetOrLatest(versionString), Is.EqualTo(expected));
    }

    [TestCase("26.8", 26, 8, -1, -1)]
    [TestCase("26.8.49.6", 26, 8, 49, 6)]
    [TestCase("clickhouse/clickhouse-server:26.8", 26, 8, -1, -1)]
    [TestCase(" 26.8 ", 26, 8, -1, -1)]
    public void ParseServerVersion_VersionString_ParsesLastColonSegment(
        string versionString,
        int major,
        int minor,
        int build,
        int revision)
    {
        var version = VersionGate.ParseServerVersion(versionString);

        Assert.Multiple(() =>
        {
            Assert.That(version.Major, Is.EqualTo(major));
            Assert.That(version.Minor, Is.EqualTo(minor));
            Assert.That(version.Build, Is.EqualTo(build));
            Assert.That(version.Revision, Is.EqualTo(revision));
        });
    }

    [TestCase("26.8", 26, 8, 0, 0)]
    [TestCase("26.8.49.6", 26, 8, 49, 6)]
    [TestCase("27.0", 27, 0, 0, 0)]
    public void NormalizeServerVersion_OmittedParts_BecomeZero(
        string serverVersion,
        int major,
        int minor,
        int build,
        int revision)
    {
        var version = VersionGate.NormalizeServerVersion(VersionGate.ParseServerVersion(serverVersion));

        Assert.Multiple(() =>
        {
            Assert.That(version.Major, Is.EqualTo(major));
            Assert.That(version.Minor, Is.EqualTo(minor));
            Assert.That(version.Build, Is.EqualTo(build));
            Assert.That(version.Revision, Is.EqualTo(revision));
        });
    }
}
