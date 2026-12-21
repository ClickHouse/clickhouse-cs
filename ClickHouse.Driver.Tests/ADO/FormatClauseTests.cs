using System;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading.Tasks;
using ClickHouse.Driver.ADO.Readers;
using ClickHouse.Driver.Formats;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.ADO;

/// <summary>
/// The HTTP reader always decodes the body as RowBinaryWithNamesAndTypes, but a FORMAT clause in the
/// query text overrides the default_format the client asks for, so the server can send a different
/// format. The server reports the format it actually used in X-ClickHouse-Format; these tests use
/// canned HTTP responses to cover that without a live server.
/// </summary>
[TestFixture]
public class FormatClauseTests
{
    private static HttpResponseMessage CreateResponse(byte[] body, string format)
    {
        var response = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent(body) };
        if (format != null)
            response.Headers.TryAddWithoutValidation("X-ClickHouse-Format", format);
        return response;
    }

    private static byte[] BuildRowBinaryWithNamesAndTypesPayload()
    {
        using var ms = new MemoryStream();
        using (var writer = new BinaryWriter(ms, Encoding.UTF8, leaveOpen: true))
        {
            writer.Write((byte)1);              // column count
            writer.Write((byte)1);              // name length
            writer.Write((byte)'n');            // name
            var type = Encoding.UTF8.GetBytes("Int32");
            writer.Write((byte)type.Length);
            writer.Write(type);
            writer.Write(42);                   // one row
        }

        return ms.ToArray();
    }

    [TestCase("JSONEachRow")]
    [TestCase("CSV")]
    [TestCase("TabSeparated")]
    [TestCase("Native")]
    [TestCase("RowBinary")]
    public async Task FromHttpResponseAsync_WithNonRowBinaryServerFormat_ThrowsActionableError(string format)
    {
        var body = format == "RowBinary"
            ? new byte[48] // RowBinary output: mostly zero bytes, parsed as a bogus zero-column header
            : Encoding.UTF8.GetBytes("[{\"id\":1}]\n");
        using var response = CreateResponse(body, format);

        var ex = Assert.ThrowsAsync<InvalidOperationException>(
            () => ClickHouseDataReader.FromHttpResponseAsync(response, TypeSettings.Default));

        Assert.Multiple(() =>
        {
            Assert.That(ex.Message, Does.Contain("FORMAT"));
            Assert.That(ex.Message, Does.Contain(format));
            Assert.That(ex.Message, Does.Contain("ExecuteRawResultAsync"));
        });
    }

    [Test]
    public async Task FromHttpResponseAsync_WithRowBinaryWithNamesAndTypesFormat_ReadsRows()
    {
        using var response = CreateResponse(BuildRowBinaryWithNamesAndTypesPayload(), "RowBinaryWithNamesAndTypes");

        using var reader = await ClickHouseDataReader.FromHttpResponseAsync(response, TypeSettings.Default);

        Assert.That(reader.Read(), Is.True);
        Assert.That(reader.GetInt32(0), Is.EqualTo(42));
        Assert.That(reader.Read(), Is.False);
    }

    [Test]
    public async Task FromHttpResponseAsync_WithZeroColumnHeader_ReadReturnsFalse()
    {
        // First byte 0 is a zero-column header; the remaining bytes must not be turned into an
        // endless stream of empty rows.
        using var response = CreateResponse(new byte[48], format: null);

        using var reader = await ClickHouseDataReader.FromHttpResponseAsync(response, TypeSettings.Default);

        Assert.That(reader.FieldCount, Is.EqualTo(0));
        Assert.That(reader.Read(), Is.False);
    }
}
