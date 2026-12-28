using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Text;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.ADO.Adapters;
using ClickHouse.Driver.ADO.Readers;
using ClickHouse.Driver.Types;

namespace ClickHouse.Driver.Utility;

internal static class SchemaDescriber
{
    private static readonly string[] ColumnsRestrictionNames = ["database", "table"];

    public static DataTable DescribeSchema(this ClickHouseDataReader reader)
    {
        var table = new DataTable();
        table.Columns.Add("ColumnName", typeof(string));
        table.Columns.Add("ColumnOrdinal", typeof(int));
        table.Columns.Add("ColumnSize", typeof(int));
        table.Columns.Add("NumericPrecision", typeof(int));
        table.Columns.Add("NumericScale", typeof(int));
        table.Columns.Add("IsUnique", typeof(bool));
        table.Columns.Add("IsKey", typeof(bool));
        table.Columns.Add("DataType", typeof(Type));
        table.Columns.Add("AllowDBNull", typeof(bool));
        table.Columns.Add("ProviderType", typeof(string));
        table.Columns.Add("IsAliased", typeof(bool));
        table.Columns.Add("IsExpression", typeof(bool));
        table.Columns.Add("IsIdentity", typeof(bool));
        table.Columns.Add("IsAutoIncrement", typeof(bool));
        table.Columns.Add("IsRowVersion", typeof(bool));
        table.Columns.Add("IsHidden", typeof(bool));
        table.Columns.Add("IsLong", typeof(bool));
        table.Columns.Add("IsReadOnly", typeof(bool));

        for (int ordinal = 0; ordinal < reader.FieldCount; ordinal++)
        {
            var chType = reader.GetClickHouseType(ordinal);

            var row = table.NewRow();
            row["ColumnName"] = reader.GetName(ordinal);
            row["ColumnOrdinal"] = ordinal;
            row["ColumnSize"] = -1;
            row["DataType"] = chType is NullableType nt ? nt.UnderlyingType.FrameworkType : chType.FrameworkType;
            row["ProviderType"] = chType;
            row["IsLong"] = chType is StringType;
            row["AllowDBNull"] = chType is NullableType;
            row["IsReadOnly"] = true;
            row["IsRowVersion"] = false;
            row["IsUnique"] = false;
            row["IsKey"] = false;
            row["IsAutoIncrement"] = false;

            // Numeric precision and scale describe the underlying type of wrapped columns.
            var effectiveType = reader.GetEffectiveClickHouseType(ordinal);
            if (effectiveType is DecimalType dt)
            {
                row["ColumnSize"] = dt.Size;
                row["NumericPrecision"] = dt.Precision;
                row["NumericScale"] = dt.Scale;
            }
            else if (effectiveType is DateTime64Type dateTime64)
            {
                row["NumericScale"] = dateTime64.Scale;
            }
            else if (effectiveType is Time64Type time64)
            {
                row["NumericScale"] = time64.Scale;
            }
            table.Rows.Add(row);
        }
        return table;
    }

    public static DataTable DescribeSchema(this ClickHouseConnection connection, string type, string[] restrictions) => type switch
    {
        "Columns" => DescribeColumns(connection, type, restrictions),
        _ => throw new NotSupportedException(),
    };

    private static DataTable DescribeColumns(ClickHouseConnection connection, string collectionName, string[] restrictions)
    {
        // Restrictions past the supported ones cannot be applied to the query, so reject them
        // instead of silently returning metadata which is wider than the caller asked for.
        // Positions left null are unspecified, which is how the supported positions read null too.
        if (restrictions != null && restrictions.Skip(ColumnsRestrictionNames.Length).Any(restriction => restriction != null))
        {
            throw new ArgumentException(
                $"More restrictions were provided than the requested schema ('{collectionName}') supports. " +
                $"Supported restrictions are: {string.Join(", ", ColumnsRestrictionNames)}.");
        }

        using var command = connection.CreateCommand();
        var query = new StringBuilder("SELECT database as Database, table as Table, name as Name, type as ProviderType, type as DataType FROM system.columns");
        var database = restrictions != null && restrictions.Length > 0 ? restrictions[0] : null;
        var table = restrictions != null && restrictions.Length > 1 ? restrictions[1] : null;

        // Restriction values are positional and individually optional, so predicates are
        // collected and only then joined - appending " WHERE"/" AND" inline produces invalid
        // SQL when a later restriction is set while an earlier one is omitted.
        var predicates = new List<string>();

        if (database != null)
        {
            predicates.Add("database={database:String}");
            command.AddParameter("database", database);
        }

        if (table != null)
        {
            predicates.Add("table={table:String}");
            command.AddParameter("table", table);
        }

        if (predicates.Count > 0)
        {
            query.Append(" WHERE ").Append(string.Join(" AND ", predicates));
        }

        command.CommandText = query.ToString();
        using var adapter = new ClickHouseDataAdapter();
        adapter.SelectCommand = command;
        var result = new DataTable();
        adapter.Fill(result);

        foreach (var row in result.Rows.Cast<DataRow>())
        {
            ClickHouseType clickHouseType;
            try
            {
                clickHouseType = TypeConverter.ParseClickHouseType((string)row["ProviderType"], connection.ClickHouseClient.TypeSettings);
            }
            catch (ArgumentException)
            {
                // The server can have types that this client does not support. Such a column keeps the
                // type name from the server, so that the other columns can still be described.
                row["DataType"] = nameof(Object);
                continue;
            }

            row["ProviderType"] = clickHouseType.ToString();
            // TODO: this should return actual framework type like other implementations do
            row["DataType"] = clickHouseType.FrameworkType.ToString().Replace("System.", string.Empty);
        }

        return result;
    }
}
