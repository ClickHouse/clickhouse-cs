using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.Copy;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Copy;

/// <summary>
/// RowBinary has no row delimiters, so a row whose value count does not match the column count must be
/// rejected before it is written. Otherwise a short row silently shifts its values into the next row,
/// and a long row overruns the type list, with no error from the client or the server.
/// </summary>
[TestFixture]
public class InsertBinaryRowLengthTests
{
    private static readonly string[] Columns = { "Id", "Value" };

    // Supplying the schema skips the "SELECT ... WHERE 1=0" probe, so the insert itself is the only
    // request. The capturing handler below speaks no ClickHouse protocol, so no server is needed.
    private static readonly IReadOnlyDictionary<string, string> ColumnTypes = new Dictionary<string, string>
    {
        ["Id"] = "UInt64",
        ["Value"] = "String",
    };

    // UInt64 1 then the String "a" in RowBinary: 8 little-endian bytes, the varint length and its byte.
    private static readonly byte[] ValidRowBytes = { 1, 0, 0, 0, 0, 0, 0, 0, 1, 0x61 };

    // Never created: the handler answers every request, so no table is involved.
    private static readonly string Table = TestUtilities.CreateTableName("row_length");

    [TestCase(RowBinaryFormat.RowBinary)]
    [TestCase(RowBinaryFormat.RowBinaryWithDefaults)]
    public void InsertBinaryAsync_WithAShortRow_ThrowsWithTheFailingRow(RowBinaryFormat format)
    {
        var body = new MemoryStream();
        using var httpClient = new HttpClient(new BodyCapturingHandler(body));
        using var target = new ClickHouseClient(new ClickHouseClientSettings { HttpClient = httpClient });

        var rows = new List<object[]>
        {
            new object[] { 1UL, "a" },
            new object[] { 2UL },
        };

        var ex = Assert.CatchAsync<ClickHouseBulkCopySerializationException>(
            () => target.InsertBinaryAsync(Table, Columns, rows, Options(format)));

        Assert.Multiple(() =>
        {
            Assert.That(ex.InnerException, Is.TypeOf<ArgumentException>());
            Assert.That(ex.InnerException?.Message, Does.Contain("1 value(s)"));
            Assert.That(ex.InnerException?.Message, Does.Contain("2 column(s)"));
            Assert.That(ex.RowIndex, Is.EqualTo(1));
            Assert.That(ex.Row, Is.SameAs(rows[1]));
        });
    }

    [TestCase(RowBinaryFormat.RowBinary)]
    [TestCase(RowBinaryFormat.RowBinaryWithDefaults)]
    public void InsertBinaryAsync_WithALongRow_ThrowsWithTheFailingRow(RowBinaryFormat format)
    {
        var body = new MemoryStream();
        using var httpClient = new HttpClient(new BodyCapturingHandler(body));
        using var target = new ClickHouseClient(new ClickHouseClientSettings { HttpClient = httpClient });

        var rows = new List<object[]>
        {
            new object[] { 1UL, "a" },
            new object[] { 2UL, "b", 42UL },
        };

        var ex = Assert.CatchAsync<ClickHouseBulkCopySerializationException>(
            () => target.InsertBinaryAsync(Table, Columns, rows, Options(format)));

        Assert.Multiple(() =>
        {
            Assert.That(ex.InnerException, Is.TypeOf<ArgumentException>());
            Assert.That(ex.InnerException?.Message, Does.Contain("3 value(s)"));
            Assert.That(ex.InnerException?.Message, Does.Contain("2 column(s)"));
            Assert.That(ex.RowIndex, Is.EqualTo(1));
        });
    }

    [Test]
    public void InsertBinaryAsync_WithAShortRow_WritesNoPartOfTheRejectedRow()
    {
        // RowBinary only: one flag-less value per cell makes the payload of the single valid row exact,
        // so the tail of the body proves that nothing of the rejected row followed it.
        var body = new MemoryStream();
        using var httpClient = new HttpClient(new BodyCapturingHandler(body));
        using var target = new ClickHouseClient(new ClickHouseClientSettings { HttpClient = httpClient });

        var rows = new List<object[]>
        {
            new object[] { 1UL, "a" },
            new object[] { 2UL },
            new object[] { 3UL, "c" },
        };

        Assert.CatchAsync<ClickHouseBulkCopySerializationException>(
            () => target.InsertBinaryAsync(Table, Columns, rows, Options(RowBinaryFormat.RowBinary)));

        var written = body.ToArray();
        Assert.That(written.Length, Is.GreaterThanOrEqualTo(ValidRowBytes.Length));
        Assert.That(written[^ValidRowBytes.Length..], Is.EqualTo(ValidRowBytes));
    }

    private static InsertOptions Options(RowBinaryFormat format) =>
        new() { ColumnTypes = ColumnTypes, Compressor = null, Format = format, BatchSize = 100 };

    /// <summary>
    /// Drains the request body into a memory stream, which is what makes the client run the serializer,
    /// and answers every request with an empty success response.
    /// </summary>
    private sealed class BodyCapturingHandler : HttpMessageHandler
    {
        private readonly MemoryStream body;

        public BodyCapturingHandler(MemoryStream body)
        {
            this.body = body;
        }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            await request.Content.CopyToAsync(body, cancellationToken).ConfigureAwait(false);
            return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(string.Empty) };
        }
    }
}
