using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading.Tasks;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.Tests.Utilities;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.Http;

/// <summary>
/// <c>ExecuteNonQueryAsync</c> on a statement with output. The response body is the statement's output, not a row
/// count: the server never writes a row count there. These cases use a stub <see cref="HttpMessageHandler"/>
/// (<see cref="TrackingHandler"/>) so the body's bytes can be dictated exactly, including the patterns that a
/// 7-bit-encoded-integer reader used to misread as an over-long or truncated count (issue #855).
/// </summary>
[TestFixture]
public class NonQueryResultTests
{
    private static ClickHouseClient CreateClient(byte[] body)
    {
        var content = new ByteArrayContent(body);
        var response = new HttpResponseMessage(HttpStatusCode.OK) { Content = content };
        var httpClient = new HttpClient(new TrackingHandler(response));
        return new ClickHouseClient(new ClickHouseClientSettings { HttpClient = httpClient });
    }

    // A default-format (RowBinaryWithNamesAndTypes) single-column result: column count 1, then the column data.
    private static readonly byte[] DefaultFormatResult =
    {
        1,          // column count: the old reader returned this
        1, (byte)'n',
        5, (byte)'I', (byte)'n', (byte)'t', (byte)'3', (byte)'2',
        42, 0, 0, 0,
    };

    [Test]
    public async Task ExecuteNonQueryAsync_WithDefaultFormatOutput_ReturnsZero()
    {
        using var client = CreateClient(DefaultFormatResult);

        Assert.That(await client.ExecuteNonQueryAsync("SELECT 42"), Is.EqualTo(0));
    }

    [Test]
    public async Task ExecuteNonQueryAsync_WithThreeColumnOutput_ReturnsZero()
    {
        // The old reader returned the column count (3) as the "row count".
        using var client = CreateClient(new byte[] { 3, 1, (byte)'a', 1, (byte)'b', 1, (byte)'c', 1, (byte)'n', 6, (byte)'U', (byte)'I', (byte)'n', (byte)'t', (byte)'6', (byte)'4' });

        Assert.That(await client.ExecuteNonQueryAsync("SELECT 1, 2, 3"), Is.EqualTo(0));
    }

    [Test]
    public async Task ExecuteNonQueryAsync_WithFormatClauseOutput_ReturnsZero()
    {
        // `SELECT 'x' FORMAT TabSeparated` produces "x\n"; the old reader returned 120 ('x').
        using var client = CreateClient(Encoding.UTF8.GetBytes("x\n"));

        Assert.That(await client.ExecuteNonQueryAsync("SELECT 'x' FORMAT TabSeparated"), Is.EqualTo(0));
    }

    [Test]
    public async Task ExecuteNonQueryAsync_WithNonAsciiOutput_DoesNotThrowFormatException()
    {
        // "ééé\n" is c3 a9 c3 a9 c3 a9 0a: the old 7-bit reader saw a continuation byte and threw FormatException.
        using var client = CreateClient(Encoding.UTF8.GetBytes("ééé\n"));

        Assert.That(await client.ExecuteNonQueryAsync("SELECT 'ééé' FORMAT TabSeparated"), Is.EqualTo(0));
    }

    [Test]
    public async Task ExecuteNonQueryAsync_WithShortBinaryOutput_DoesNotThrowEndOfStreamException()
    {
        // `SELECT toInt8(-1) FORMAT RowBinary` is the single byte ff: the old 7-bit reader expected more bytes.
        using var client = CreateClient(new byte[] { 0xFF });

        Assert.That(await client.ExecuteNonQueryAsync("SELECT toInt8(-1) FORMAT RowBinary"), Is.EqualTo(0));
    }

    [Test]
    public async Task ExecuteNonQueryAsync_WithBytesOfAnOverLongSevenBitInteger_DoesNotThrow()
    {
        // Five continuation bytes: the old reader reported "Too many bytes in what should have been a 7-bit encoded integer".
        using var client = CreateClient(new byte[] { 0x80, 0x80, 0x80, 0x80, 0x80 });

        Assert.That(await client.ExecuteNonQueryAsync("SELECT 1"), Is.EqualTo(0));
    }

    [Test]
    public async Task ExecuteNonQueryAsync_WithEmptyBody_ReturnsZero()
    {
        // INSERT, DDL, ALTER ... UPDATE, DELETE and TRUNCATE write no body.
        using var client = CreateClient([]);

        Assert.That(await client.ExecuteNonQueryAsync("INSERT INTO t VALUES (1)"), Is.EqualTo(0));
    }

    [Test]
    public async Task ExecuteNonQueryAsync_WithServerError_StillThrows()
    {
        var response = new HttpResponseMessage(HttpStatusCode.NotFound)
        {
            Content = new ByteArrayContent(Encoding.UTF8.GetBytes("Code: 60. DB::Exception: Table default.missing does not exist.")),
        };
        var httpClient = new HttpClient(new TrackingHandler(response));
        using var client = new ClickHouseClient(new ClickHouseClientSettings { HttpClient = httpClient });

        var ex = Assert.ThrowsAsync<ClickHouseServerException>(
            () => client.ExecuteNonQueryAsync("SELECT * FROM missing"));

        Assert.Multiple(() =>
        {
            Assert.That(ex.Message, Does.Contain("Table default.missing does not exist"));
            Assert.That(ex.ErrorCode, Is.EqualTo(60));
        });
    }
}
