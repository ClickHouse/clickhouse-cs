using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace ClickHouse.Driver.Tcp.Tests.Integration;

[TestFixture]
[Category("Integration")]
public class ExternalTableEscapingTests
{
    private static readonly CancellationToken None = CancellationToken.None;

    private static string UniqueTableName() => $"tcp_external_escapes_{Guid.NewGuid():N}";

    private static IEnumerable<TestCaseData> UnsafeNames()
    {
        static TestCaseData Case<T>(string type, T value, string cause)
            => new TestCaseData(ClickHouseTcpColumn.Create("value", type, new[] { value }), cause).SetName($"{{m}}({type})");

        yield return Case(@"Enum8('\xC3\xA9' = 1)", "Ã©", "literal Unicode");
        yield return Case(@"Enum16('safe' = 1, 'a\=b' = 300)", @"a\=b", "Unsupported escape");
        yield return Case(@"Array(Enum('a\Nb' = 1))", new[] { @"a\Nb" }, "Unsupported escape");
        yield return Case(@"Tuple(status Enum8('\xGG' = 1))", ValueTuple.Create((sbyte)1), "Unsupported escape");
        yield return Case("Enum8(x'7A' = 1)", "7A", "single-quoted enum labels");
        yield return Case(@"Tuple(`a\=b` Int32)", ValueTuple.Create(-1), "Unsupported escape");
        yield return Case("Tuple(x'7A' Int32)", ValueTuple.Create(-1), "backticks or double quotes");
        yield return Case<object>("Variant(Tuple(\"a\\Nb\" Int32), Tuple(m UInt32))", ValueTuple.Create(-1), "Unsupported escape");
        yield return Case<object>("Variant(Tuple(A/**/ Int32), Tuple(B UInt32))", ValueTuple.Create(-1), "backticks or double quotes");
        yield return Case("Tuple(A--comment\n Int32)", ValueTuple.Create(-1), "backticks or double quotes");
        yield return Case("Tuple(1a Int32)", ValueTuple.Create(-1), "backticks or double quotes");
        yield return Case(@"DateTime('\N')", 1U, "single-quoted timezone without escapes");
        yield return Case("DateTime64(3, x'')", 1L, "single-quoted timezone without escapes");
        yield return Case<object>(
            @"Variant(Tuple(DateTime64(3, '\N'), Int32), Tuple(DateTime64(3), UInt32))",
            (1L, -1),
            "single-quoted timezone without escapes");

        // A wrong discriminator sends -1 as UInt32.MaxValue because both tuples have the same wire width.
        foreach (string label in new[] { "x'7A'", "b'01111010'", @"'\='", @"'\Nz'" })
        {
            string type = $"Variant(Tuple(Enum8({label}=1), Int32), Tuple(Enum8('m'=1), UInt32))";
            yield return Case<object>(type, ((sbyte)1, -1), label[0] == '\'' ? "Unsupported escape" : "single-quoted enum labels");
        }
    }

    [TestCaseSource(nameof(UnsafeNames))]
    public async Task ExecuteAsync_UnsupportedExternalNames_RejectsBeforeUploadAndKeepsTheSessionUsable(IColumn column, string cause)
    {
        await using var client = TcpServerFixture.CreateClient();
        await using IClickHouseTcpSession session = await client.OpenSessionAsync(None);
        string table = UniqueTableName();
        var options = new ClickHouseTcpQueryOptions { ExternalTables = [new(table, [column])] };

        Assert.That(
            async () => await session.ExecuteAsync($"SELECT value FROM {table}", options, None),
            Throws.TypeOf<ArgumentException>().With.Message.Contains(cause));
        Assert.That(await session.ExecuteScalarAsync("SELECT 1", cancellationToken: None), Is.EqualTo(1));
    }

    [TestCase(@"Enum8('a\'b\\xC3\\N\x21é' = 1)", @"a'b\xC3\N!é")]
    [TestCase(@"Enum16('it''s\n\x41🍏' = 300)", "it's\nA🍏")]
    public async Task ExecuteScalarAsync_ExternalEnumWithSupportedEscapes_PreservesTheLabel(string type, string label)
    {
        await using var client = TcpServerFixture.CreateClient();
        string table = UniqueTableName();
        using IColumn column = ClickHouseTcpColumn.Create("value", type, new[] { label });
        var options = new ClickHouseTcpQueryOptions { ExternalTables = [new(table, [column])] };

        object stored = await client.ExecuteScalarAsync($"SELECT toString(value) FROM {table}", options, None);

        Assert.That(stored, Is.EqualTo(label));
    }

    [TestCase(@"Variant(Tuple(Enum8('\x7A'=1), Int32), Tuple(Enum8('m'=1), UInt32))")]
    [TestCase(@"Variant(Tuple(`\x41` Enum8('m'=1), b Int32), Tuple(B Enum8('m'=1), b UInt32))")]
    [TestCase("Variant(Tuple(`A/**/` Enum8('m'=1), b Int32), Tuple(B Enum8('m'=1), b UInt32))")]
    [TestCase("Variant(Tuple(\"A/**/\" Enum8('m'=1), b Int32), Tuple(B Enum8('m'=1), b UInt32))")]
    public async Task ExecuteScalarAsync_EscapedExternalVariantNames_PreservesTheSignedAlternative(string type)
    {
        await using var client = TcpServerFixture.CreateClient();
        string table = UniqueTableName();
        var value = ((sbyte)1, -1);
        using IColumn column = ClickHouseTcpColumn.Create("value", type, new object[] { value });
        var options = new ClickHouseTcpQueryOptions { ExternalTables = [new(table, [column])] };

        object stored = await client.ExecuteScalarAsync($"SELECT value FROM {table}", options, None);

        Assert.That(stored, Is.EqualTo(value));
    }
}
