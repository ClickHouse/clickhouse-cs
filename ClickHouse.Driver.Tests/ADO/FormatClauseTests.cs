using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading.Tasks;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.ADO.Readers;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Tests.Utilities;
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

    private sealed class ZeroColumnPoco
    {
        public int Id { get; set; }
    }

    [Test]
    public async Task QueryAsync_WithZeroColumnHeader_ReturnsNoRows()
    {
        // Registered-type QueryAsync<T> takes the box-free fast path and never calls Read(), so the
        // zero-column guard must live in HasNextRow() or this path loops forever on the same payload.
        using var httpClient = MockHttpClientHelper.Create((_, _) =>
            Task.FromResult(CreateResponse(new byte[48], format: null)));
        using var client = new ClickHouseClient(new ClickHouseClientSettings { HttpClient = httpClient });
        client.RegisterPocoType<ZeroColumnPoco>();

        var rows = new List<ZeroColumnPoco>();
        await foreach (var row in client.QueryAsync<ZeroColumnPoco>("SELECT 1 AS Id"))
            rows.Add(row);

        Assert.That(rows, Is.Empty);
    }

    [Test]
    public async Task FromHttpResponseAsync_WithZeroColumnHeaderAndTrailingExceptionBlock_ThrowsServerException()
    {
        // The in-band exception block is stripped by the exception-tag stream; the zero-column header
        // must still surface the server error instead of returning an empty result.
        const string token = "PU1FNUFH98";
        const string message = "Code: 395. DB::Exception: boom";
        var block = Encoding.UTF8.GetBytes($"\r\n__exception__\r\n{token}\r\n{message}\n{message.Length + 1} {token}\r\n__exception__\r\n");
        using var ms = new MemoryStream();
        ms.WriteByte(0); // zero-column header
        ms.Write(block, 0, block.Length);
        using var response = CreateResponse(ms.ToArray(), format: null);
        response.Headers.Add("X-ClickHouse-Exception-Tag", token);

        using var reader = await ClickHouseDataReader.FromHttpResponseAsync(response, TypeSettings.Default);

        var ex = Assert.Throws<ClickHouseServerException>(() => reader.Read());
        Assert.Multiple(() =>
        {
            Assert.That(ex.ErrorCode, Is.EqualTo(395));
            Assert.That(ex.Message, Is.EqualTo(message));
        });
    }

    [Test]
    public async Task FromHttpResponseAsync_WithZeroColumnHeaderAndChunkedTrailingExceptionBlock_ThrowsServerException()
    {
        // The transport returns short reads, so the header refill pulls only the zero-column header
        // byte. The zero-column path must drain the rest of the body through the exception scanner,
        // or the in-band exception is mistaken for a complete empty result.
        const string token = "PU1FNUFH98";
        const string message = "Code: 395. DB::Exception: boom";
        var block = Encoding.UTF8.GetBytes($"\r\n__exception__\r\n{token}\r\n{message}\n{message.Length + 1} {token}\r\n__exception__\r\n");
        using var ms = new MemoryStream();
        ms.WriteByte(0); // zero-column header
        ms.Write(block, 0, block.Length);
        using var response = new HttpResponseMessage(HttpStatusCode.OK)
        {
            Content = new StreamContent(new ChunkedStream(ms.ToArray(), chunkSize: 1)),
        };
        response.Headers.Add("X-ClickHouse-Exception-Tag", token);

        using var reader = await ClickHouseDataReader.FromHttpResponseAsync(response, TypeSettings.Default);

        var ex = Assert.Throws<ClickHouseServerException>(() => reader.Read());
        Assert.Multiple(() =>
        {
            Assert.That(ex.ErrorCode, Is.EqualTo(395));
            Assert.That(ex.Message, Is.EqualTo(message));
        });
    }

    /// <summary>A body that returns at most <c>chunkSize</c> bytes per read, like a slow transport.</summary>
    private sealed class ChunkedStream : MemoryStream
    {
        private readonly int chunkSize;

        public ChunkedStream(byte[] data, int chunkSize)
            : base(data, writable: false)
        {
            this.chunkSize = chunkSize;
        }

        public override int Read(byte[] buffer, int offset, int count)
            => base.Read(buffer, offset, Math.Min(count, chunkSize));

        public override int Read(Span<byte> buffer)
            => base.Read(buffer.Slice(0, Math.Min(buffer.Length, chunkSize)));
    }
}
