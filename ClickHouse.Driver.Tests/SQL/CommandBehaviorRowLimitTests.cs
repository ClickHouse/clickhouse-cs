using System.Collections.Generic;
using System.Data;
using System.Threading.Tasks;
using ClickHouse.Driver;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.SQL;

public class CommandBehaviorRowLimitTests : AbstractConnectionTestFixture
{
    [TestCase("SELECT 13 AS a", TestName = "plain")]
    [TestCase("SELECT 13 AS a -- trailing comment", TestName = "line_comment")]
    [TestCase("SELECT 13 AS a # trailing comment", TestName = "hash_comment")]
    [TestCase("SELECT 13 AS a /* trailing comment */", TestName = "block_comment")]
    [TestCase("SELECT 13 AS a;", TestName = "semicolon")]
    [TestCase("SELECT 13 AS a; -- trailing comment", TestName = "semicolon_comment")]
    [TestCase("SELECT 13 AS a // trailing comment", TestName = "slash_comment")]
    [TestCase("SELECT 13 AS a; // trailing comment", TestName = "semicolon_slash_comment")]
    [TestCase("SELECT 13 AS a; /* outer /* inner */ */", TestName = "semicolon_nested_block_comment")]
    [TestCase("SELECT 'a\\'' AS a;", TestName = "semicolon_after_backslash_escaped_quote")]
    [TestCase("SELECT 13 AS \"a#b\";", TestName = "semicolon_after_quoted_identifier_with_hash")]
    [TestCase("SELECT $$it's$$ AS a;", TestName = "semicolon_after_heredoc")]
    public async Task ExecuteReaderAsync_SchemaOnlyWithTrailingCommentOrSemicolon_ReturnsNoRows(string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;

        using var reader = await command.ExecuteReaderAsync(CommandBehavior.SchemaOnly);

        var rows = 0;
        while (await reader.ReadAsync())
            rows++;
        Assert.That(rows, Is.Zero, "SchemaOnly must return no rows");
    }

    [TestCase("SELECT * FROM numbers(10)", TestName = "plain")]
    [TestCase("SELECT * FROM numbers(10) -- trailing comment", TestName = "line_comment")]
    [TestCase("SELECT * FROM numbers(10) # trailing comment", TestName = "hash_comment")]
    [TestCase("SELECT * FROM numbers(10);", TestName = "semicolon")]
    [TestCase("SELECT * FROM numbers(10); -- trailing comment", TestName = "semicolon_comment")]
    [TestCase("SELECT * FROM numbers(10) // trailing comment", TestName = "slash_comment")]
    [TestCase("SELECT * FROM numbers(10); // trailing comment", TestName = "semicolon_slash_comment")]
    [TestCase("SELECT * FROM numbers(10); /* outer /* inner */ */", TestName = "semicolon_nested_block_comment")]
    public async Task ExecuteReaderAsync_SingleRowWithTrailingCommentOrSemicolon_ReturnsOneRow(string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;

        using var reader = await command.ExecuteReaderAsync(CommandBehavior.SingleRow);

        var rows = 0;
        while (await reader.ReadAsync())
            rows++;
        Assert.That(rows, Is.EqualTo(1), "SingleRow must return exactly one row");
    }

    [Test]
    public async Task ExecuteReaderAsync_SingleRowWithSemicolonInsideStringLiteral_PreservesValue()
    {
        // A ';' inside a string literal must not be treated as a trailing statement terminator.
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT ';' AS a";

        using var reader = await command.ExecuteReaderAsync(CommandBehavior.SingleRow);

        Assert.That(await reader.ReadAsync(), Is.True);
        Assert.That(reader.GetValue(0), Is.EqualTo(";"));
        Assert.That(await reader.ReadAsync(), Is.False, "SingleRow must return exactly one row");
    }

    [Test]
    public async Task ExecuteReaderAsync_DefaultWithTrailingSemicolonAndComment_ReturnsAllRows()
    {
        // Contrast: CommandBehavior.Default appends no LIMIT and sends CommandText verbatim,
        // so a trailing semicolon/comment is accepted and every row is returned.
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT * FROM numbers(10); -- trailing comment";

        using var reader = await command.ExecuteReaderAsync(CommandBehavior.Default);

        var rows = 0;
        while (await reader.ReadAsync())
            rows++;
        Assert.That(rows, Is.EqualTo(10), "Default must return all rows unaffected by row-limit handling");
    }

    [TestCase(CommandBehavior.Default, "a;", TestName = "default")]
    [TestCase(CommandBehavior.SingleRow, "b;", TestName = "single_row")]
    [TestCase(CommandBehavior.SchemaOnly, "c;", TestName = "schema_only")]
    public async Task ExecuteReaderAsync_InsertFormatInlineData_StoresDataAsWritten(CommandBehavior behavior, string value)
    {
        // A row-limiting clause has no meaning for an INSERT. Before #868, SingleRow/SchemaOnly
        // appended LIMIT and stripped a trailing ';' inside the inline data, so the stored value
        // changed and (with an added LIMIT row) the insert could be rejected. The data must be
        // stored exactly as written and exactly one row must be present.
        var table = CreateTableName();

        using (var create = connection.CreateCommand())
        {
            create.CommandText = $"CREATE TABLE {table} (s String) ENGINE = Memory";
            await create.ExecuteNonQueryAsync();
        }

        using (var insert = connection.CreateCommand())
        {
            insert.CommandText = $"INSERT INTO {table} FORMAT TSV\n{value}";
            using (await insert.ExecuteReaderAsync(behavior))
            {
            }
        }

        Assert.That(await ReadStringsAsync(table), Is.EqualTo(new[] { value }));
    }

    [Test]
    public async Task ExecuteReaderAsync_SingleRowInsertFormatMultiColumn_StoresDataAsWritten()
    {
        // Multi-column inline data would previously fail to parse once a LIMIT row was appended
        // (server error code 27). The data must be stored as written and no extra row may appear.
        var table = CreateTableName();

        using (var create = connection.CreateCommand())
        {
            create.CommandText = $"CREATE TABLE {table} (a String, b String) ENGINE = Memory";
            await create.ExecuteNonQueryAsync();
        }

        using (var insert = connection.CreateCommand())
        {
            insert.CommandText = $"INSERT INTO {table} FORMAT TSV\nfoo;\tbar;";
            using (await insert.ExecuteReaderAsync(CommandBehavior.SingleRow))
            {
            }
        }

        using var select = connection.CreateCommand();
        select.CommandText = $"SELECT a, b FROM {table}";
        using var reader = await select.ExecuteReaderAsync();

        Assert.That(await reader.ReadAsync(), Is.True);
        Assert.That(reader.GetString(0), Is.EqualTo("foo;"));
        Assert.That(reader.GetString(1), Is.EqualTo("bar;"));
        Assert.That(await reader.ReadAsync(), Is.False, "no extra row must be inserted");
    }

    [Test]
    public async Task ExecuteReaderAsync_SingleRowInsertValues_StoresDataAsWritten()
    {
        // `INSERT ... VALUES` keeps SQL expressions as data; appending a LIMIT previously made the
        // server reject the statement (code 27). The value must be stored unchanged.
        var table = CreateTableName();

        using (var create = connection.CreateCommand())
        {
            create.CommandText = $"CREATE TABLE {table} (s String) ENGINE = Memory";
            await create.ExecuteNonQueryAsync();
        }

        using (var insert = connection.CreateCommand())
        {
            insert.CommandText = $"INSERT INTO {table} VALUES ('d;')";
            using (await insert.ExecuteReaderAsync(CommandBehavior.SingleRow))
            {
            }
        }

        Assert.That(await ReadStringsAsync(table), Is.EqualTo(new[] { "d;" }));
    }

    private async Task<IReadOnlyList<string>> ReadStringsAsync(string table)
    {
        using var select = connection.CreateCommand();
        select.CommandText = $"SELECT s FROM {table} ORDER BY s";
        using var reader = await select.ExecuteReaderAsync();

        var values = new List<string>();
        while (await reader.ReadAsync())
            values.Add(reader.GetString(0));
        return values;
    }

    [TestCase(CommandBehavior.Default, TestName = "default")]
    [TestCase(CommandBehavior.SchemaOnly, TestName = "schema_only")]
    [TestCase(CommandBehavior.SingleRow, TestName = "single_row")]
    public void ExecuteReaderAsync_NullCommandText_ReachesServerNotArgumentNull(CommandBehavior behavior)
    {
        // A null CommandText is normalized to an empty query on every behavior (as the previous
        // StringBuilder(CommandText) path did), so it is rejected server-side rather than throwing a
        // client-side ArgumentNullException when the null reaches StringContent. The no-LIMIT Default
        // path must keep this normalization; the SchemaOnly/SingleRow cases already had it.
        // The contract is "the request reaches the server", so we assert the exception type
        // (a server-side ClickHouseServerException, not a client-side ArgumentNullException). The
        // concrete server error code is intentionally not asserted: it varies by ClickHouse version
        // (observed 62 on 26.x, 354 on 25.8 for the empty-query Default path).
        using var command = connection.CreateCommand();
        command.CommandText = null;

        Assert.ThrowsAsync<ClickHouseServerException>(async () =>
        {
            using var reader = await command.ExecuteReaderAsync(behavior);
        });
    }

    [Test]
    public void ExecuteScalarAsync_NullCommandText_ReachesServerNotArgumentNull()
    {
        // ExecuteScalarAsync routes through the same no-LIMIT Default path, so a null CommandText must
        // reach the server as an empty query rather than throwing a client-side ArgumentNullException.
        // Only the exception type is asserted; the concrete server error code varies by version
        // (observed 62 on 26.x, 354 on 25.8 for the empty-query path).
        using var command = connection.CreateCommand();
        command.CommandText = null;

        Assert.ThrowsAsync<ClickHouseServerException>(async () => await command.ExecuteScalarAsync());
    }
}
