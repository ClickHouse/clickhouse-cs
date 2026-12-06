using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Threading.Tasks;
using ClickHouse.Driver.Tests.Utilities;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.SQL;

/// <summary>
/// Inserts into tables and columns whose names are legal ClickHouse identifiers but are not legal
/// unquoted ones, so they only reach the server correctly if the insert paths quote them.
/// </summary>
[TestFixture]
public class QuotedIdentifierInsertTests : AbstractConnectionTestFixture
{
    /// <summary>Quoted names this fixture created, dropped on teardown.</summary>
    private readonly ConcurrentQueue<string> quotedTables = new();

    /// <summary>
    /// Name shapes that require quoting. <c>{0}</c> is replaced with a unique token, so a shape can
    /// place the offending characters anywhere in the name.
    /// </summary>
    private static IEnumerable<TestCaseData> NameShapesRequiringQuoting()
    {
        yield return new TestCaseData("{0}-hyphen").SetName("{m}(hyphen)");
        yield return new TestCaseData("{0} space").SetName("{m}(space)");
        yield return new TestCaseData("{0}`backtick").SetName("{m}(backtick)");
        yield return new TestCaseData("{0}\\backslash").SetName("{m}(backslash)");
        yield return new TestCaseData("\"{0}\\").SetName("{m}(leading double quote, trailing backslash)");
    }

    private static string Quote(string identifier) => $"`{identifier.Replace("\\", "\\\\").Replace("`", "\\`")}`";

    /// <summary>
    /// Creates a table whose name matches <paramref name="nameShape"/>.
    /// </summary>
    /// <returns>
    /// The database-qualified name as a caller passes it to the client (unquoted), and the quoted
    /// form for use in DDL and read-back queries.
    /// </returns>
    private async Task<(string table, string quoted)> CreateTableRequiringQuotingAsync(
        string nameShape, string columnDefinitions = "id UInt64, value String")
    {
        var unique = TestUtilities.BareTableName(TestUtilities.CreateTableName("quoted_identifier"));
        var bare = string.Format(nameShape, unique);
        var quoted = $"{Quote(TestUtilities.TestDatabase)}.{Quote(bare)}";

        await client.ExecuteNonQueryAsync(
            $"CREATE TABLE {quoted} ({columnDefinitions}) ENGINE = MergeTree() ORDER BY id");
        quotedTables.Enqueue(quoted);

        return ($"{TestUtilities.TestDatabase}.{bare}", quoted);
    }

    [OneTimeTearDown]
    public void DropQuotedTables()
    {
        while (quotedTables.TryDequeue(out var quoted))
        {
            try
            {
                client.ExecuteNonQueryAsync($"DROP TABLE IF EXISTS {quoted}").GetAwaiter().GetResult();
            }
            catch (Exception e)
            {
                TestContext.Progress.WriteLine($"Failed to drop test table {quoted}: {e.Message}");
            }
        }
    }

    [TestCaseSource(nameof(NameShapesRequiringQuoting))]
    public async Task InsertBinaryAsync_TableNameRequiringQuoting_ShouldInsertRows(string nameShape)
    {
        var (table, quoted) = await CreateTableRequiringQuotingAsync(nameShape);

        await client.InsertBinaryAsync(table, new[] { "id", "value" }, new[] { new object[] { 1UL, "a" } });

        Assert.That(await client.ExecuteScalarAsync($"SELECT value FROM {quoted}"), Is.EqualTo("a"));
    }

    /// <summary>
    /// A caller that worked around the missing quoting by pre-quoting the name must keep working:
    /// the name is quoted once, not twice.
    /// </summary>
    [Test]
    public async Task InsertBinaryAsync_PreQuotedTableName_ShouldInsertRows()
    {
        var (_, quoted) = await CreateTableRequiringQuotingAsync("{0}-hyphen");

        await client.InsertBinaryAsync(quoted, new[] { "id", "value" }, new[] { new object[] { 1UL, "a" } });

        Assert.That(await client.ExecuteScalarAsync($"SELECT value FROM {quoted}"), Is.EqualTo("a"));
    }

    /// <summary>
    /// A caller that worked around the missing quoting with the double quotes ClickHouse also accepts
    /// around an identifier must keep working.
    /// </summary>
    [Test]
    public async Task InsertBinaryAsync_TableNameInDoubleQuotes_ShouldInsertRows()
    {
        var (table, quoted) = await CreateTableRequiringQuotingAsync("{0}-hyphen");
        var bare = TestUtilities.BareTableName(table);

        await client.InsertBinaryAsync(
            $"\"{TestUtilities.TestDatabase}\".\"{bare}\"",
            new[] { "id", "value" },
            new[] { new object[] { 1UL, "a" } });

        Assert.That(await client.ExecuteScalarAsync($"SELECT value FROM {quoted}"), Is.EqualTo("a"));
    }

    /// <summary>
    /// A quote doubled inside a quoted identifier stands for the quote itself, so a dot after it is
    /// still a part of the name.
    /// </summary>
    [TestCase('`')]
    [TestCase('"')]
    public async Task InsertBinaryAsync_PreQuotedNameWithDoubledQuote_ShouldInsertRows(char quote)
    {
        var (table, quoted) = await CreateTableRequiringQuotingAsync("{0}" + quote + ".suffix");
        var bare = TestUtilities.BareTableName(table);
        var doubled = bare.Replace(quote.ToString(), new string(quote, 2));

        await client.InsertBinaryAsync(
            $"{TestUtilities.TestDatabase}.{quote}{doubled}{quote}",
            new[] { "id", "value" },
            new[] { new object[] { 1UL, "a" } });

        Assert.That(await client.ExecuteScalarAsync($"SELECT value FROM {quoted}"), Is.EqualTo("a"));
    }

    [Test]
    public async Task InsertBinaryAsync_PreQuotedNameWithSpacesAroundDot_ShouldInsertRows()
    {
        var (table, quoted) = await CreateTableRequiringQuotingAsync("{0}-hyphen");

        await client.InsertBinaryAsync(
            $"{Quote(TestUtilities.TestDatabase)} . {Quote(TestUtilities.BareTableName(table))}",
            new[] { "id", "value" },
            new[] { new object[] { 1UL, "a" } });

        Assert.That(await client.ExecuteScalarAsync($"SELECT value FROM {quoted}"), Is.EqualTo("a"));
    }

    /// <summary>
    /// A name with an empty database part is not a valid name. The server must reject it; it must not
    /// reach the table of the same name in the current database.
    /// </summary>
    [Test]
    public async Task InsertBinaryAsync_EmptyDatabasePart_ShouldThrowAndInsertNothing()
    {
        var (table, quoted) = await CreateTableRequiringQuotingAsync("{0}");
        var options = new InsertOptions { Database = TestUtilities.TestDatabase };

        Assert.ThrowsAsync<ClickHouseServerException>(async () => await client.InsertBinaryAsync(
            "." + TestUtilities.BareTableName(table),
            new[] { "id", "value" },
            new[] { new object[] { 1UL, "a" } },
            options));

        Assert.That(await client.ExecuteScalarAsync($"SELECT count() FROM {quoted}"), Is.EqualTo(0UL));
    }

    /// <summary>
    /// <c>test</c> with <c>db.t</c>, and a database literally named <c>`test`.`db`</c> with <c>t</c>, are
    /// two tables. With the schema cache, the second insert must not use the schema of the first.
    /// </summary>
    [Test]
    public async Task InsertBinaryAsync_WithSchemaCache_DatabaseNameHoldingADot_ShouldUseItsOwnSchema()
    {
        var database = TestUtilities.CreateTableName("cache_db", database: null);
        var dottedDatabase = $"{Quote(TestUtilities.TestDatabase)}.{Quote(database)}";
        var table = TestUtilities.CreateTableName("cache_table", database: null);
        await client.ExecuteNonQueryAsync($"CREATE DATABASE {Quote(database)}");
        await client.ExecuteNonQueryAsync($"CREATE DATABASE {Quote(dottedDatabase)}");
        try
        {
            await client.ExecuteNonQueryAsync($"CREATE TABLE {Quote(database)}.{Quote(table)} (id UInt64) ENGINE = Memory");
            var second = $"{Quote(dottedDatabase)}.{Quote(table)}";
            await client.ExecuteNonQueryAsync($"CREATE TABLE {second} (id UInt32) ENGINE = Memory");

            var stored = await InsertThroughSchemaCacheAsync(
                $"{database}.{table}", TestUtilities.TestDatabase, table, dottedDatabase, second);

            Assert.That(stored, Is.EqualTo("[67]"));
        }
        finally
        {
            await client.ExecuteNonQueryAsync($"DROP DATABASE IF EXISTS {Quote(dottedDatabase)}");
            await client.ExecuteNonQueryAsync($"DROP DATABASE IF EXISTS {Quote(database)}");
        }
    }

    /// <summary>
    /// <c>db.t</c> is table <c>t</c> of database <c>db</c>, and <c>`db.t`</c> is a table of that name in
    /// the given database. With the schema cache, the second insert must not use the schema of the first.
    /// </summary>
    [Test]
    public async Task InsertBinaryAsync_WithSchemaCache_QuotedNameHoldingADot_ShouldUseItsOwnSchema()
    {
        var database = TestUtilities.CreateTableName("cache_db", database: null);
        var table = TestUtilities.CreateTableName("cache_table", database: null);
        var dottedTable = $"{database}.{table}";
        await client.ExecuteNonQueryAsync($"CREATE DATABASE {Quote(database)}");
        try
        {
            await client.ExecuteNonQueryAsync($"CREATE TABLE {Quote(database)}.{Quote(table)} (id UInt64) ENGINE = Memory");
            var second = $"{Quote(TestUtilities.TestDatabase)}.{Quote(dottedTable)}";
            await client.ExecuteNonQueryAsync($"CREATE TABLE {second} (id UInt32) ENGINE = Memory");
            quotedTables.Enqueue(second);

            var stored = await InsertThroughSchemaCacheAsync(
                dottedTable, TestUtilities.TestDatabase, Quote(dottedTable), TestUtilities.TestDatabase, second);

            Assert.That(stored, Is.EqualTo("[67]"));
        }
        finally
        {
            await client.ExecuteNonQueryAsync($"DROP DATABASE IF EXISTS {Quote(database)}");
        }
    }

    /// <summary>
    /// Inserts a UInt64 into the first table and a UInt32 into the second one, both with the schema cache.
    /// </summary>
    /// <returns>The ids that the second table holds.</returns>
    private async Task<string> InsertThroughSchemaCacheAsync(
        string firstTable, string firstDatabase, string secondTable, string secondDatabase, string secondQuoted)
    {
        await client.InsertBinaryAsync(
            firstTable,
            new[] { "id" },
            new[] { new object[] { 41UL } },
            new InsertOptions { Database = firstDatabase, UseSchemaCache = true });
        await client.InsertBinaryAsync(
            secondTable,
            new[] { "id" },
            new[] { new object[] { 67U } },
            new InsertOptions { Database = secondDatabase, UseSchemaCache = true });

        return (string)await client.ExecuteScalarAsync($"SELECT toString(groupArray(id)) FROM {secondQuoted}");
    }

    /// <summary>
    /// With <see cref="InsertOptions.ColumnTypes"/> there is no schema probe, so the INSERT statement
    /// is the only place the table name is used.
    /// </summary>
    [Test]
    public async Task InsertBinaryAsync_TableNameRequiringQuoting_WithColumnTypes_ShouldInsertRows()
    {
        var (table, quoted) = await CreateTableRequiringQuotingAsync("{0}-hyphen");
        var options = new InsertOptions
        {
            ColumnTypes = new Dictionary<string, string> { ["id"] = "UInt64", ["value"] = "String" },
        };

        await client.InsertBinaryAsync(
            table, new[] { "id", "value" }, new[] { new object[] { 1UL, "a" } }, options);

        Assert.That(await client.ExecuteScalarAsync($"SELECT value FROM {quoted}"), Is.EqualTo("a"));
    }

    [Test]
    public async Task InsertRawStreamAsync_TableNameRequiringQuoting_ShouldInsertRows()
    {
        var (table, quoted) = await CreateTableRequiringQuotingAsync("{0}-hyphen");

        using var stream = new MemoryStream(Encoding.UTF8.GetBytes("1\ta\n"));
        using var response = await client.InsertRawStreamAsync(table, stream, "TSV");

        Assert.That(response.IsSuccessStatusCode, Is.True);
        Assert.That(await client.ExecuteScalarAsync($"SELECT value FROM {quoted}"), Is.EqualTo("a"));
    }

    [Test]
    public async Task InsertRawStreamAsync_ColumnNameRequiringQuoting_ShouldInsertRows()
    {
        var (table, quoted) = await CreateTableRequiringQuotingAsync(
            "{0}", "id UInt64, `value-column` String");

        using var stream = new MemoryStream(Encoding.UTF8.GetBytes("1\ta\n"));
        using var response = await client.InsertRawStreamAsync(
            table, stream, "TSV", columns: new[] { "id", "value-column" });

        Assert.That(response.IsSuccessStatusCode, Is.True);
        Assert.That(await client.ExecuteScalarAsync($"SELECT `value-column` FROM {quoted}"), Is.EqualTo("a"));
    }

    /// <summary>
    /// A column name can hold a dot, and a caller can have quoted only a part of it: the server reads
    /// <c>`value`.column</c> as the column <c>value.column</c>.
    /// </summary>
    [Test]
    public async Task InsertRawStreamAsync_PartlyQuotedDottedColumn_ShouldInsertRows()
    {
        var (table, quoted) = await CreateTableRequiringQuotingAsync("{0}", "id UInt64, `value.column` String");

        using var stream = new MemoryStream(Encoding.UTF8.GetBytes("1\ta\n"));
        using var response = await client.InsertRawStreamAsync(
            table, stream, "TSV", columns: new[] { "id", "`value`.column" });

        Assert.That(response.IsSuccessStatusCode, Is.True);
        Assert.That(await client.ExecuteScalarAsync($"SELECT `value.column` FROM {quoted}"), Is.EqualTo("a"));
    }

    /// <summary>
    /// A table function is SQL, not a table name, so it reaches the server as written.
    /// </summary>
    [Test]
    public async Task InsertRawStreamAsync_TableFunction_ShouldInsertRows()
    {
        using var stream = new MemoryStream(Encoding.UTF8.GetBytes("1\n"));
        using var response = await client.InsertRawStreamAsync("FUNCTION null('id UInt64')", stream, "TSV");

        Assert.That(response.IsSuccessStatusCode, Is.True);
    }

    [Test]
    public async Task InsertBinaryAsync_TableFunction_WithColumnTypes_ShouldInsertRows()
    {
        var options = new InsertOptions { ColumnTypes = new Dictionary<string, string> { ["id"] = "UInt64" } };

        var written = await client.InsertBinaryAsync(
            "FUNCTION null('id UInt64')", new[] { "id" }, new[] { new object[] { 1UL } }, options);

        Assert.That(written, Is.EqualTo(1));
    }

    /// <summary>
    /// A caller that quoted the column names itself, with the double quotes ClickHouse also accepts
    /// around an identifier, must keep working.
    /// </summary>
    [Test]
    public async Task InsertRawStreamAsync_ColumnNamesInDoubleQuotes_ShouldInsertRows()
    {
        var (table, quoted) = await CreateTableRequiringQuotingAsync(
            "{0}", "id UInt64, `value-column` String");

        using var stream = new MemoryStream(Encoding.UTF8.GetBytes("1\ta\n"));
        using var response = await client.InsertRawStreamAsync(
            table, stream, "TSV", columns: new[] { "\"id\"", "\"value-column\"" });

        Assert.That(response.IsSuccessStatusCode, Is.True);
        Assert.That(await client.ExecuteScalarAsync($"SELECT `value-column` FROM {quoted}"), Is.EqualTo("a"));
    }
}
