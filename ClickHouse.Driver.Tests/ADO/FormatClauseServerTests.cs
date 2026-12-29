using System;
using System.Threading.Tasks;
using ClickHouse.Driver.ADO;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.ADO;

/// <summary>
/// Real-server checks for the FORMAT-clause rejection. A query with a FORMAT clause makes the server
/// return another format than RowBinaryWithNamesAndTypes; the reader APIs must reject it through the
/// public ExecuteReaderAsync/QueryAsync paths, while ExecuteRawResultAsync still reads the raw body.
/// </summary>
public class FormatClauseServerTests : AbstractConnectionTestFixture
{
    private sealed class FormatRow
    {
        public int Id { get; set; }
    }

    [TestCase("RowBinary")]
    [TestCase("JSONEachRow")]
    [TestCase("CSV")]
    [TestCase("TabSeparated")]
    public void ExecuteReaderAsync_WithNonRowBinaryFormat_ThrowsActionableError(string format)
    {
        var ex = Assert.ThrowsAsync<InvalidOperationException>(() =>
            client.ExecuteReaderAsync($"SELECT 1 AS id FORMAT {format}"));

        Assert.Multiple(() =>
        {
            Assert.That(ex.Message, Does.Contain("FORMAT"));
            Assert.That(ex.Message, Does.Contain(format));
            Assert.That(ex.Message, Does.Contain("ExecuteRawResultAsync"));
        });
    }

    [Test]
    public void QueryAsync_WithNonRowBinaryFormat_ThrowsActionableError()
    {
        client.RegisterPocoType<FormatRow>();

        var ex = Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await foreach (var row in client.QueryAsync<FormatRow>("SELECT 1 AS Id FORMAT JSONEachRow"))
            {
            }
        });

        Assert.That(ex.Message, Does.Contain("JSONEachRow"));
    }

    [Test]
    public async Task ExecuteRawResultAsync_WithJsonEachRowFormat_ReturnsRawText()
    {
        using var result = await client.ExecuteRawResultAsync("SELECT toUInt64(1) AS id FORMAT JSONEachRow");
        var text = await result.ReadAsStringAsync();

        Assert.That(text, Does.Contain("\"id\""));
    }
}
