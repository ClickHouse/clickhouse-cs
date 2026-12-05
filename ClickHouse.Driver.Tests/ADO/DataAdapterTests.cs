using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Threading.Tasks;
using ClickHouse.Driver.ADO.Adapters;
using ClickHouse.Driver.Utility;
using NUnit.Framework;

namespace ClickHouse.Driver.Tests.ADO;

[Category("Cloud")]
public class DataAdapterTests : AbstractConnectionTestFixture
{
    [Test]
    public void DataAdapterShouldFillDataSet()
    {

        using var adapter = new ClickHouseDataAdapter();
        using var command = connection.CreateCommand();

        command.CommandText = "SELECT number, 'a' as string FROM system.numbers LIMIT 100";
        adapter.SelectCommand = command;

        var dataSet = new DataSet();
        adapter.Fill(dataSet);

        Assert.That(dataSet.Tables.Count, Is.EqualTo(1));
        Assert.Multiple(() =>
        {
            Assert.That(dataSet.Tables[0].Rows.Count, Is.EqualTo(100));
            Assert.That(dataSet.Tables[0].Columns.Count, Is.EqualTo(2));
        });
    }

    [Test]
    public void DataAdapterShouldFillDataTable()
    {
        using var connection = TestUtilities.GetTestClickHouseConnection();
        using var adapter = new ClickHouseDataAdapter();
        using var command = connection.CreateCommand();

        command.CommandText = "SELECT number, 'a' as string FROM system.numbers LIMIT 100";
        adapter.SelectCommand = command;

        var dataTable = new DataTable();
        adapter.Fill(dataTable);

        Assert.Multiple(() =>
        {
            Assert.That(dataTable.Rows.Count, Is.EqualTo(100));
            Assert.That(dataTable.Columns.Count, Is.EqualTo(2));
        });
    }

    [Test]
    public async Task DataTableShouldLoadResults()
    {
        using var connection = TestUtilities.GetTestClickHouseConnection();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT 1 as SOMEID FROM numbers(10)";
        using var reader = await command.ExecuteReaderAsync();
        var table = new DataTable();
        table.Load(reader);
    }

    public static IEnumerable<TestCaseData> SimpleSelectQueries => TestCases.GetDataTypeSamples()
        .Where(sample => sample.ExampleValue != DBNull.Value)
        .Select(sample => new TestCaseData($"SELECT {sample.ExampleExpression} AS col"));

    [Test]
    [TestCaseSource(typeof(DataAdapterTests), nameof(SimpleSelectQueries))]
    public void DataAdapterShouldFillSingleValue(string sql)
    {
        using var adapter = new ClickHouseDataAdapter();
        using var command = connection.CreateCommand();

        command.CommandText = sql;
        adapter.SelectCommand = command;

        var table = new DataTable();
        adapter.Fill(table);

        Assert.Multiple(() =>
        {
            Assert.That(table.Rows.Count, Is.EqualTo(1));
            Assert.That(table.Columns.Count, Is.EqualTo(1));
        });
        Assert.That(table.Columns[0].ColumnName, Is.EqualTo("col"));
    }

    [Test]
    [TestCaseSource(typeof(DataAdapterTests), nameof(SimpleSelectQueries))]
    public void ShouldReadDataTable(string sql)
    {
        using var adapter = new ClickHouseDataAdapter();
        using var table = connection.ExecuteDataTable(sql);

        Assert.Multiple(() =>
        {
            Assert.That(table.Rows.Count, Is.EqualTo(1));
            Assert.That(table.Columns.Count, Is.EqualTo(1));
        });
        Assert.That(table.Columns[0].ColumnName, Is.EqualTo("col"));
    }

    [Test]
    public async Task DataTableLoad_NullableInsideTransparentWrapper_MaterializesNullValues()
    {
        var tableName = await CreateNullableMetadataTableAsync();

        using var reader = await connection.ExecuteReaderAsync(
            $"SELECT c, s, n, u FROM {tableName} ORDER BY k");

        var table = new DataTable();

        table.Load(reader);

        Assert.Multiple(() =>
        {
            Assert.That(table.Rows.Count, Is.EqualTo(2));
            Assert.That(table.Columns.Count, Is.EqualTo(4));

            Assert.That(table.Columns[0].DataType, Is.EqualTo(typeof(ulong)));
            Assert.That(table.Columns[1].DataType, Is.EqualTo(typeof(string)));
            Assert.That(table.Columns[2].DataType, Is.EqualTo(typeof(ulong)));
            Assert.That(table.Columns[3].DataType, Is.EqualTo(typeof(Guid)));

            Assert.That(table.Rows[0].IsNull(0), Is.True);
            Assert.That(table.Rows[0].IsNull(1), Is.True);
            Assert.That(table.Rows[0][2], Is.EqualTo(7UL));
            Assert.That(table.Rows[0].IsNull(3), Is.True);

            Assert.That(table.Rows[1][0], Is.EqualTo(42UL));
            Assert.That(table.Rows[1][1], Is.EqualTo("hello"));
            Assert.That(table.Rows[1][2], Is.EqualTo(9UL));
            Assert.That(
                table.Rows[1][3],
                Is.EqualTo(Guid.Parse("11223344-5566-7788-99aa-bbccddeeff00")));
        });
    }

    [Test]
    public async Task DataAdapterFill_NullableInsideTransparentWrapper_MaterializesNullValues()
    {
        var tableName = await CreateNullableMetadataTableAsync();

        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT c, s, n, u FROM {tableName}";

        using var adapter = new ClickHouseDataAdapter
        {
            SelectCommand = command
        };

        var table = new DataTable();

        adapter.Fill(table);

        Assert.Multiple(() =>
        {
            Assert.That(table.Rows.Count, Is.EqualTo(2));
            Assert.That(table.Columns.Count, Is.EqualTo(4));

            Assert.That(table.Columns[0].DataType, Is.EqualTo(typeof(ulong)));
            Assert.That(table.Columns[1].DataType, Is.EqualTo(typeof(string)));
            Assert.That(table.Columns[2].DataType, Is.EqualTo(typeof(ulong)));
            Assert.That(table.Columns[3].DataType, Is.EqualTo(typeof(Guid)));

            Assert.That(table.Rows[0].IsNull(0), Is.True);
            Assert.That(table.Rows[0].IsNull(1), Is.True);
            Assert.That(table.Rows[0][2], Is.EqualTo(7UL));
            Assert.That(table.Rows[0].IsNull(3), Is.True);

            Assert.That(table.Rows[1][0], Is.EqualTo(42UL));
            Assert.That(table.Rows[1][1], Is.EqualTo("hello"));
            Assert.That(table.Rows[1][2], Is.EqualTo(9UL));
            Assert.That(
                table.Rows[1][3],
                Is.EqualTo(Guid.Parse("11223344-5566-7788-99aa-bbccddeeff00")));
        });
    }

    private async Task<string> CreateNullableMetadataTableAsync()
    {
        var table = CreateTableName("nullable_metadata");

        await connection.ExecuteStatementAsync($"""
            CREATE TABLE {table}
            (
                k UInt8,
                c Nullable(UInt64),
                s LowCardinality(Nullable(String)),
                n SimpleAggregateFunction(anyLast, Nullable(UInt64)),
                u LowCardinality(Nullable(UUID))
            )
            ENGINE = MergeTree
            ORDER BY k
            """);

        await connection.ExecuteStatementAsync($"""
            INSERT INTO {table}
            VALUES
            (1, NULL, NULL, 7, NULL),
            (2, 42, 'hello', 9, '11223344-5566-7788-99aa-bbccddeeff00')
            """);

        return table;
    }
}
