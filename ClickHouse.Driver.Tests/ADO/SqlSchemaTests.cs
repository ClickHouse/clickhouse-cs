using System;
using System.Data;
using System.Data.Common;
using System.Threading.Tasks;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.Tests.Attributes;
using ClickHouse.Driver.Types;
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

    // A reader over an AggregateFunction column opens, and its metadata describes the column with the
    // server type name and an object placeholder CLR type. Only a value read throws (#805).
    [Test]
    public async Task GetDataTypeNameAndFieldType_AggregateFunctionColumn_DescribeTheColumnWithoutThrowing()
    {
        using var reader = await connection.ExecuteReaderAsync("SELECT uniqState(1) AS u");

        Assert.Multiple(() =>
        {
            Assert.That(reader.GetDataTypeName(0), Does.StartWith("AggregateFunction("));
            Assert.That(reader.GetDataTypeName(0), Does.Contain("uniq"));
            Assert.That(reader.GetFieldType(0), Is.EqualTo(typeof(object)));
        });
    }

    [Test]
    public async Task GetSchemaTable_AggregateFunctionColumn_ReportsObjectDataTypeWithoutThrowing()
    {
        using var reader = await connection.ExecuteReaderAsync("SELECT uniqState(1) AS u");

        var row = reader.GetSchemaTable().Rows[0];
        Assert.Multiple(() =>
        {
            Assert.That(row["ColumnName"], Is.EqualTo("u"));
            Assert.That((string)row["ProviderType"], Does.StartWith("AggregateFunction("));
            Assert.That(row["DataType"], Is.EqualTo(typeof(object)));
        });
    }

    // A Tuple that carries an AggregateFunction element used to fail at ExecuteReaderAsync, because the
    // tuple built its framework type from the element's. The reader must open now; the value read still
    // throws the AggregateFunctionException.
    [Test]
    public async Task ExecuteReaderAsync_TupleWithAggregateFunctionElement_OpensAndFailsOnlyOnTheValue()
    {
        using var reader = await connection.ExecuteReaderAsync("SELECT tuple(uniqState(1), 1) AS t");

        Assert.That(reader.GetDataTypeName(0), Does.Contain("AggregateFunction("));
        Assert.Throws<AggregateFunctionType.AggregateFunctionException>(() => reader.Read());
    }
}
