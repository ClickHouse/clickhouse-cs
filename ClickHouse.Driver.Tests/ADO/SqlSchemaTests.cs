using System;
using System.Data;
using System.Data.Common;
using System.Threading.Tasks;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.Tests.Attributes;
using ClickHouse.Driver.Utility;
using NUnit.Framework;
using System.Linq;

namespace ClickHouse.Driver.Tests.ADO;

[Category("Cloud")]
public class SqlSchemaTests : AbstractConnectionTestFixture
{
    [Test]
    public async Task ShouldGetReaderColumnSchema()
    {
        using var reader = await connection.ExecuteReaderAsync("SELECT 1 as num, 'a' as str");
        var schema = reader.GetColumnSchema();
        Assert.That(schema.Count, Is.EqualTo(2));
        Assert.Multiple(() =>
        {
            Assert.That(schema[0].ColumnName, Is.EqualTo("num"));
            Assert.That(schema[1].ColumnName, Is.EqualTo("str"));
        });
    }

    [Test]
    public async Task ShouldGetReaderSchemaTable()
    {
        using var reader = await connection.ExecuteReaderAsync("SELECT 1 as num, 'a' as str");
        var schema = reader.GetSchemaTable();
        Assert.That(schema.Rows.Count, Is.EqualTo(2));
    }

    [TestCase(0)]
    [TestCase(3)]
    [TestCase(9)]
    public async Task GetSchemaTable_DateTime64Column_ReportsScaleAsNumericScale(int scale)
    {
        using var reader = await connection.ExecuteReaderAsync($"SELECT toDateTime64(0, {scale}) AS t");
        var row = reader.GetSchemaTable().Rows[0];
        Assert.Multiple(() =>
        {
            Assert.That(row["NumericScale"], Is.EqualTo(scale));
            // DateTime64 carries a fractional scale but no decimal-style precision
            Assert.That(row["NumericPrecision"], Is.EqualTo(DBNull.Value));
        });
    }

    [Test]
    public async Task GetSchemaTable_NullableDateTime64Column_ReportsScaleAsNumericScale()
    {
        using var reader = await connection.ExecuteReaderAsync("SELECT CAST(0 AS Nullable(DateTime64(3))) AS t");
        var row = reader.GetSchemaTable().Rows[0];
        Assert.Multiple(() =>
        {
            // The scale is reported through the Nullable(...) wrapper, matching how DataType unwraps it
            Assert.That(row["NumericScale"], Is.EqualTo(3));
            Assert.That(row["AllowDBNull"], Is.True);
        });
    }

    [Test]
    public async Task GetColumnSchema_DateTime64Column_ReportsScaleAsNumericScale()
    {
        // GetColumnSchema() is the BCL DbColumn view built from GetSchemaTable(), so it must
        // surface the same fractional scale.
        using var reader = await connection.ExecuteReaderAsync("SELECT toDateTime64(0, 3) AS t");
        var column = reader.GetColumnSchema()[0];
        Assert.That(column.NumericScale, Is.EqualTo(3));
    }

    [Test]
    [RequiredFeature(Feature.Time)]
    public async Task GetSchemaTable_Time64Column_ReportsScaleAsNumericScale()
    {
        using var reader = await connection.ExecuteReaderAsync("SELECT CAST('12:30:45.123456' AS Time64(6)) AS t");
        var row = reader.GetSchemaTable().Rows[0];
        Assert.That(row["NumericScale"], Is.EqualTo(6));
    }

    [Test]
    public async Task GetSchemaTable_DateTimeColumn_DoesNotReportNumericScale()
    {
        using var reader = await connection.ExecuteReaderAsync("SELECT toDateTime(0) AS t");
        var row = reader.GetSchemaTable().Rows[0];
        Assert.Multiple(() =>
        {
            Assert.That(row["NumericScale"], Is.EqualTo(DBNull.Value));
            Assert.That(row["NumericPrecision"], Is.EqualTo(DBNull.Value));
        });
    }

    [Test]
    public async Task GetSchemaTable_DecimalColumn_ReportsPrecisionAndScale()
    {
        using var reader = await connection.ExecuteReaderAsync("SELECT CAST(1.23 AS Decimal(18, 4)) AS d");
        var row = reader.GetSchemaTable().Rows[0];
        Assert.Multiple(() =>
        {
            Assert.That(row["NumericPrecision"], Is.EqualTo(18));
            Assert.That(row["NumericScale"], Is.EqualTo(4));
            Assert.That(row["ColumnSize"], Is.EqualTo(8));
        });
    }

    [Test]
    public async Task GetSchemaTable_NullableDecimalColumn_ReportsPrecisionAndScale()
    {
        using var reader = await connection.ExecuteReaderAsync("SELECT CAST(1.23 AS Nullable(Decimal(18, 4))) AS d");
        var row = reader.GetSchemaTable().Rows[0];
        Assert.Multiple(() =>
        {
            Assert.That(row["NumericPrecision"], Is.EqualTo(18));
            Assert.That(row["NumericScale"], Is.EqualTo(4));
        });
    }

    [Test]
    public async Task GetSchemaTable_SimpleAggregateColumns_ReportsUnderlyingColumnMetadata()
    {
        using var reader = await connection.ExecuteReaderAsync(
            "SELECT anySimpleState(toDecimal64('1.2500', 4)) AS d, anySimpleState(toDateTime64(0, 3)) AS t");
        var rows = reader.GetSchemaTable().Rows;
        Assert.Multiple(() =>
        {
            Assert.That(rows[0]["NumericPrecision"], Is.EqualTo(18));
            Assert.That(rows[0]["NumericScale"], Is.EqualTo(4));
            Assert.That(rows[0]["ColumnSize"], Is.EqualTo(8));
            Assert.That(rows[1]["NumericScale"], Is.EqualTo(3));
        });
    }

    [Test]
    public void ShouldGetSchemaTableAsDataTable()
    {
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT name, total_rows from system.tables";
        using var reader = command.ExecuteReader();
        var table = new DataTable();
        try
        {
            table.Load(reader);
        }
        catch
        {

        }
        var errors = table.GetErrors().Select(e => e.RowError).ToList();
        Assert.That(errors, Is.Empty);
    }

    [Test]
    public async Task GetFieldType_NullableInsideTransparentWrapper_ReturnsUnderlyingFrameworkType()
    {
        var table = await CreateNullableMetadataTableAsync();

        using var reader = await connection.ExecuteReaderAsync(
            $"SELECT c, s, n, u FROM {table}");

        Assert.Multiple(() =>
        {
            Assert.That(reader.GetDataTypeName(0), Is.EqualTo("Nullable(UInt64)"));
            Assert.That(reader.GetFieldType(0), Is.EqualTo(typeof(ulong)));

            Assert.That(reader.GetDataTypeName(1), Is.EqualTo("LowCardinality(Nullable(String))"));
            Assert.That(reader.GetFieldType(1), Is.EqualTo(typeof(string)));

            Assert.That(reader.GetDataTypeName(2), Is.EqualTo("SimpleAggregateFunction(anyLast, Nullable(UInt64))"));
            Assert.That(reader.GetFieldType(2), Is.EqualTo(typeof(ulong)));

            Assert.That(reader.GetDataTypeName(3), Is.EqualTo("LowCardinality(Nullable(UUID))"));
            Assert.That(reader.GetFieldType(3), Is.EqualTo(typeof(Guid)));
        });
    }

    [Test]
    public async Task GetSchemaTable_NullableInsideTransparentWrapper_ReportsCorrectMetadata()
    {
        var table = await CreateNullableMetadataTableAsync();

        using var reader = await connection.ExecuteReaderAsync(
            $"SELECT c, s, n, u FROM {table}");

        var schema = reader.GetSchemaTable();

        var expectedTypes = new[]
        {
            typeof(ulong),
            typeof(string),
            typeof(ulong),
            typeof(Guid)
        };

        Assert.That(schema.Rows.Count, Is.EqualTo(4));

        Assert.Multiple(() =>
        {
            for (var ordinal = 0; ordinal < expectedTypes.Length; ordinal++)
            {
                var row = schema.Rows[ordinal];

                Assert.That(
                    row["DataType"],
                    Is.EqualTo(expectedTypes[ordinal]),
                    $"Unexpected DataType for column {ordinal}");

                Assert.That(
                    row["AllowDBNull"],
                    Is.True,
                    $"Expected AllowDBNull=true for column {ordinal}");
            }
        });
    }

    [Test]
    public async Task GetColumnSchema_NullableInsideTransparentWrapper_ReportsCorrectMetadata()
    {
        var table = await CreateNullableMetadataTableAsync();

        using var reader = await connection.ExecuteReaderAsync(
            $"SELECT c, s, n, u FROM {table}");

        var schema = reader.GetColumnSchema();

        var expectedTypes = new[]
        {
            typeof(ulong),
            typeof(string),
            typeof(ulong),
            typeof(Guid)
        };

        Assert.That(schema.Count, Is.EqualTo(4));

        Assert.Multiple(() =>
        {
            for (var ordinal = 0; ordinal < expectedTypes.Length; ordinal++)
            {
                Assert.That(
                    schema[ordinal].DataType,
                    Is.EqualTo(expectedTypes[ordinal]));

                Assert.That(
                    schema[ordinal].AllowDBNull,
                    Is.True);
            }
        });
    }

    [Test]
    public async Task GetSchemaTable_NonNullableInsideTransparentWrapper_ReportsNotNullable()
    {
        using var reader = await connection.ExecuteReaderAsync(
            "SELECT " +
            "CAST('hello' AS LowCardinality(String)) AS s, " +
            "anySimpleState(toUInt64(42)) AS n");

        var schema = reader.GetSchemaTable();

        Assert.Multiple(() =>
        {
            Assert.That(schema.Rows[0]["DataType"], Is.EqualTo(typeof(string)));
            Assert.That(schema.Rows[0]["AllowDBNull"], Is.False);

            Assert.That(schema.Rows[1]["DataType"], Is.EqualTo(typeof(ulong)));
            Assert.That(schema.Rows[1]["AllowDBNull"], Is.False);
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
