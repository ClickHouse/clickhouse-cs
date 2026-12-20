using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.Tests.Attributes;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.ADO;

/// <summary>
/// A query that fails after the server has started to write its output: the server reports the error with HTTP 500 and
/// the rows before the message (compressed output), with HTTP 200 and X-ClickHouse-Exception-Code (progress headers), or
/// with HTTP 200 and an in-band block in the body.
/// </summary>
public class ServerErrorResponseTests : AbstractConnectionTestFixture
{
    private const string FailingSelect = "SELECT toInt32(number) AS n, throwIf(number = 200000, 'boom') AS e FROM system.numbers LIMIT 400000";

    // Small blocks and no buffering of the response: the server writes rows before the error.
    private static Dictionary<string, object> RowsFirst() => new()
    {
        ["max_block_size"] = 1000,
        ["http_response_buffer_size"] = 0,
        ["wait_end_of_query"] = 0,
    };

    // The server sends the status line (200) with the first progress header, before the INSERT fails. With the interval 0,
    // the server sends a progress header for each progress event (about two for each block). Thus the number of headers
    // does not depend on the speed of the server. The INSERTs below fail after 20 blocks: about 9 KB of headers, less
    // than the 64 KB limit of HttpClient. The server default (async_insert) can make an insert of the request body
    // asynchronous. An asynchronous insert sends no progress headers, so the tests set async_insert = 0.
    private static Dictionary<string, object> ProgressHeaders() => new()
    {
        ["send_progress_in_http_headers"] = 1,
        ["http_headers_progress_interval_ms"] = 0,
        ["async_insert"] = 0,
        ["max_block_size"] = 10000,
        ["max_insert_block_size"] = 10000,
        ["min_insert_block_size_rows"] = 10000,
    };

    private static IEnumerable<TestCaseData> ErrorAfterOutputCases()
    {
        yield return new TestCaseData(true, 395, (Func<ClickHouseClient, string, Task>)(async (client, _) =>
        {
            using var reader = await client.ExecuteReaderAsync(FailingSelect, options: new QueryOptions { CustomSettings = RowsFirst() });
            while (reader.Read())
            {
            }
        })).SetName("ExecuteReaderAsync_ErrorAfterCompressedRows_ThrowsTheServerCodeAndMessage");

        // Rows of the bytes FE FF: they compress so well that the body has megabytes of rows before the message, and any
        // part of them looks like a UTF-16 byte order mark.
        yield return new TestCaseData(true, 395, (Func<ClickHouseClient, string, Task>)(async (client, _) =>
        {
            using var reader = await client.ExecuteReaderAsync(
                "SELECT toInt16(-2 + throwIf(number = 3000000, 'boom')) AS x FROM numbers(4000000)",
                options: new QueryOptions { CustomSettings = RowsFirst() });
            while (reader.Read())
            {
            }
        })).SetName("ExecuteReaderAsync_ErrorAfterMegabytesOfCompressedRows_ThrowsTheServerCodeAndMessage");

        // The text of the message, and the throwIf in it, contain "Code: 395." again.
        yield return new TestCaseData(true, 395, (Func<ClickHouseClient, string, Task>)(async (client, _) =>
        {
            using var reader = await client.ExecuteReaderAsync(
                "SELECT toInt32(number) AS n, throwIf(number = 200000, 'boom Code: 395. user detail') AS e FROM system.numbers LIMIT 400000",
                options: new QueryOptions { CustomSettings = RowsFirst() });
            while (reader.Read())
            {
            }
        })).SetName("ExecuteReaderAsync_ErrorAfterCompressedRowsWithTheCodeInTheMessage_ThrowsTheServerCodeAndMessage");

        yield return new TestCaseData(true, 395, (Func<ClickHouseClient, string, Task>)(async (client, _) =>
        {
            using var result = await client.ExecuteRawResultAsync(
                FailingSelect + " FORMAT CSV",
                new QueryOptions { CustomSettings = RowsFirst(), AcceptEncoding = "gzip" });
        })).SetName("ExecuteRawResultAsync_ErrorAfterCompressedRows_ThrowsTheServerCodeAndMessage");

        // The body starts with the bytes FE FF of the first row, which look like a UTF-16 byte order mark, and it is less
        // than 1 MiB.
        yield return new TestCaseData(true, 395, (Func<ClickHouseClient, string, Task>)(async (client, _) =>
        {
            using var result = await client.ExecuteRawResultAsync(
                "SELECT toInt16(-2 + throwIf(number = 200000, 'boom')) AS x FROM numbers(400000) FORMAT RowBinary",
                new QueryOptions { CustomSettings = RowsFirst(), AcceptEncoding = "gzip" });
        })).SetName("ExecuteRawResultAsync_ErrorAfterCompressedRowsThatLookLikeAByteOrderMark_ThrowsTheServerCodeAndMessage");

        yield return new TestCaseData(true, 395, (Func<ClickHouseClient, string, Task>)(async (client, table) =>
        {
            await client.ExecuteNonQueryAsync($"CREATE TABLE {table} (n UInt64) ENGINE = MergeTree ORDER BY n");
            await client.ExecuteNonQueryAsync(
                $"INSERT INTO {table} SELECT throwIf(number = 200000, 'boom') + number FROM numbers(400000)",
                options: new QueryOptions { CustomSettings = ProgressHeaders() });
        })).SetName("ExecuteNonQueryAsync_InsertFailsAfterProgressHeaders_ThrowsTheServerCodeAndMessage");

        yield return new TestCaseData(true, 469, (Func<ClickHouseClient, string, Task>)(async (client, table) =>
        {
            const int rows = 300_000;
            await client.ExecuteNonQueryAsync($"CREATE TABLE {table} (n UInt64, CONSTRAINT c CHECK n < 200000) ENGINE = MergeTree ORDER BY n");
            await client.InsertBinaryAsync(
                table,
                new[] { "n" },
                Enumerable.Range(0, rows).Select(i => new object[] { (ulong)i }),
                new InsertOptions { BatchSize = rows, CustomSettings = ProgressHeaders() });
        })).SetName("InsertBinaryAsync_InsertFailsAfterProgressHeaders_ThrowsTheServerCodeAndMessage");

        // Random rows do not compress: the server sends the response before the error, and writes the in-band block into
        // the compressed body. The statement must read the body to its end.
        yield return new TestCaseData(true, 395, (Func<ClickHouseClient, string, Task>)(async (client, _) =>
        {
            using var connection = client.CreateConnection();
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT randomPrintableASCII(100) AS s, throwIf(number = 100000, 'boom') AS e FROM system.numbers LIMIT 200000";
            foreach (var setting in RowsFirst())
                command.CustomSettings[setting.Key] = setting.Value;
            await command.ExecuteNonQueryAsync();
        })).SetName("ExecuteNonQueryAsync_SelectFailsAfterRows_ThrowsTheServerCodeAndMessage");
    }

    [TestCaseSource(nameof(ErrorAfterOutputCases))]
    [FromVersion(25, 11)]
    public void Execute_ErrorAfterOutputStarted_ThrowsTheServerCodeAndMessage(bool compression, int code, Func<ClickHouseClient, string, Task> execute)
    {
        using var testClient = TestUtilities.GetTestClickHouseClient(compression: compression);
        var table = CreateTableName();

        var ex = Assert.ThrowsAsync<ClickHouseServerException>(() => execute(testClient, table));

        Assert.That(ex.ErrorCode, Is.EqualTo(code));
        Assert.That(ex.Message, Does.StartWith($"Code: {code}. DB::Exception:"));
        Assert.That(ex.Message.Length, Is.LessThan(2000), "the message must not contain the rows before the error");
    }

    // 10 MB of random text before the error: also after gzip, more than the server buffers before it sends the response,
    // so the server has sent status 200 and writes the in-band block.
    private const string FailingCsv =
        "SELECT randomPrintableASCII(100) AS s, throwIf(number = 100000, 'boom') AS e FROM system.numbers LIMIT 200000 FORMAT CSV";

    private static IEnumerable<TestCaseData> RawReadCases()
    {
        static TestCaseData Case(string acceptEncoding, Func<ClickHouseRawResult, Stream, Task> read, string name)
            => new TestCaseData(acceptEncoding, read).SetName(name);

        yield return Case(null, async (result, sink) => await (await result.ReadAsStreamAsync()).CopyToAsync(sink), "ReadAsStreamAsync_ErrorAfterRows_ThrowsTheServerError");
        yield return Case(null, (result, sink) => result.CopyToAsync(sink), "CopyToAsync_ErrorAfterRows_ThrowsTheServerError");
        yield return Case(null, async (result, sink) => sink.Write(await result.ReadAsByteArrayAsync()), "ReadAsByteArrayAsync_ErrorAfterRows_ThrowsTheServerError");
        yield return Case(null, async (result, _) => await result.ReadAsStringAsync(), "ReadAsStringAsync_ErrorAfterRows_ThrowsTheServerError");
        yield return Case(null, async (result, sink) => await (await result.ReadDecompressedStreamAsync()).CopyToAsync(sink), "ReadDecompressedStreamAsync_ErrorAfterRows_ThrowsTheServerError");
        yield return Case("gzip", async (result, sink) => await (await result.ReadDecompressedStreamAsync()).CopyToAsync(sink), "ReadDecompressedStreamAsync_ErrorAfterCompressedRows_ThrowsTheServerError");
    }

    [TestCaseSource(nameof(RawReadCases))]
    [FromVersion(25, 11)]
    public async Task ReadRawResult_ErrorAfterRows_ThrowsTheServerError(string acceptEncoding, Func<ClickHouseRawResult, Stream, Task> read)
    {
        using var result = await client.ExecuteRawResultAsync(
            FailingCsv,
            new QueryOptions { CustomSettings = RowsFirst(), AcceptEncoding = acceptEncoding });
        using var sink = new MemoryStream();

        var ex = Assert.ThrowsAsync<ClickHouseServerException>(() => read(result, sink));

        Assert.That(ex.ErrorCode, Is.EqualTo(395));
        Assert.That(ex.Message, Does.StartWith("Code: 395. DB::Exception: boom"));
        Assert.That(Encoding.ASCII.GetString(sink.ToArray()), Does.Not.Contain("__exception__"));
    }

    [Test]
    public async Task ReadAsStringAsync_CheckedBody_CanBeReadAgain()
    {
        const string query = "SELECT number FROM numbers(1000) FORMAT CSV";
        string expected;
        using (var reference = await client.ExecuteRawResultAsync(query))
            expected = Encoding.UTF8.GetString(await reference.ReadAsByteArrayAsync());

        using var result = await client.ExecuteRawResultAsync(query);
        using var sink = new MemoryStream();

        Assert.That(await result.ReadAsStringAsync(), Is.EqualTo(expected));
        Assert.That(await result.ReadAsStringAsync(), Is.EqualTo(expected));
        Assert.That(Encoding.UTF8.GetString(await result.ReadAsByteArrayAsync()), Is.EqualTo(expected));
        await result.CopyToAsync(sink);
        Assert.That(Encoding.UTF8.GetString(sink.ToArray()), Is.EqualTo(expected));
    }

    [Test]
    public async Task ReadMembers_AfterCopyToAsync_ThrowAsForAnUncheckedBody()
    {
        using var result = await client.ExecuteRawResultAsync("SELECT number FROM numbers(1000) FORMAT CSV");
        await result.CopyToAsync(Stream.Null);

        Assert.ThrowsAsync<InvalidOperationException>(() => result.ReadAsStringAsync());
        Assert.ThrowsAsync<InvalidOperationException>(() => result.CopyToAsync(Stream.Null));
        Assert.ThrowsAsync<InvalidOperationException>(() => result.ReadAsStreamAsync());
        Assert.ThrowsAsync<InvalidOperationException>(() => result.ReadDecompressedStreamAsync());
    }
}

public class ServerErrorMessageTests
{
    private const string Message = "Code: 395. DB::Exception: boom\n";

    // As server 26.11 writes it for throwIf(number = 200000, 'boom Code: 395. user detail').
    private const string RepeatedCodeMessage =
        "Code: 395. DB::Exception: boom Code: 395. user detail: while executing 'FUNCTION throwIf(equals(__table1.number, 200000_UInt32) :: 4, "
        + "'boom Code: 395. user detail'_String :: 2) -> throwIf(equals(__table1.number, 200000_UInt32), 'boom Code: 395. user detail'_String) UInt8 : 0'. "
        + "(FUNCTION_THROW_IF_VALUE_IS_NON_ZERO) (version 26.11.7.10 (official build))\n";

    [TestCase("Code: 57. DB::Exception: There was an error on [h:9000]: Code: 57. DB::Exception: Table t exists.\n", 57, ExpectedResult = "Code: 57. DB::Exception: There was an error on [h:9000]: Code: 57. DB::Exception: Table t exists.\n", TestName = "GetServerErrorMessage_OnlyAMessage_ReturnsAllOfIt")]
    [TestCase("\u0002\u0001n\u0001e\u0005Int32\u0005UInt8\u0000\u0000\u0000\u0000\u0000" + Message, 395, ExpectedResult = Message, TestName = "GetServerErrorMessage_RowsThenMessage_ReturnsTheMessage")]
    [TestCase("\u0001rowsCode: 57. DB::Exception: There was an error on [h:9000]: Code: 57. DB::Exception: Table t exists.\n", 57, ExpectedResult = "Code: 57. DB::Exception: There was an error on [h:9000]: Code: 57. DB::Exception: Table t exists.\n", TestName = "GetServerErrorMessage_RowsThenNestedMessage_ReturnsTheWholeMessage")]
    [TestCase("\u0001Code: 395. in a row\n" + Message, 395, ExpectedResult = Message, TestName = "GetServerErrorMessage_RowsWithTheCodeThenMessage_ReturnsTheMessage")]
    [TestCase("\u0001rows" + RepeatedCodeMessage, 395, ExpectedResult = RepeatedCodeMessage, TestName = "GetServerErrorMessage_RowsThenMessageWithTheCodeInItsText_ReturnsTheWholeMessage")]
    [TestCase("\u0001rowsCode: 999. Coordination::Exception: Coordination error: Connection loss. (KEEPER_EXCEPTION)\n", 999, ExpectedResult = "Code: 999. Coordination::Exception: Coordination error: Connection loss. (KEEPER_EXCEPTION)\n", TestName = "GetServerErrorMessage_RowsThenMessageOfAnotherExceptionClass_ReturnsTheMessage")]
    [TestCase("\u0001rowsCode: 1. DB::Exception. (UNSUPPORTED_METHOD)\n", 1, ExpectedResult = "Code: 1. DB::Exception. (UNSUPPORTED_METHOD)\n", TestName = "GetServerErrorMessage_RowsThenMessageWithNoText_ReturnsTheMessage")]
    [TestCase("\u0001rowsCode: 395. DB::Exception:. (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO)\n", 395, ExpectedResult = "Code: 395. DB::Exception:. (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO)\n", TestName = "GetServerErrorMessage_RowsThenMessageWithTheTextRemoved_ReturnsTheMessage")]
    [TestCase("\u0001rowsPoco::Exception. Code: 1000, e.code() = 0, Timeout\n", 1000, ExpectedResult = "\u0001rowsPoco::Exception. Code: 1000, e.code() = 0, Timeout\n", TestName = "GetServerErrorMessage_PocoException_ReturnsTheBody")]
    [TestCase("<html>502 Bad Gateway</html>", 395, ExpectedResult = "<html>502 Bad Gateway</html>", TestName = "GetServerErrorMessage_NoMessageStart_ReturnsTheBody")]
    public string GetServerErrorMessage_Body_ReturnsTheServerMessage(string body, int code)
        => ClickHouseClient.GetServerErrorMessage(body, code);
}
