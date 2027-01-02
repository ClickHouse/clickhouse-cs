#nullable enable
using System;
using System.Collections.Generic;
using System.Text;
using System.Text.RegularExpressions;

namespace ClickHouse.Driver.ExternalTables;

/// <summary>A named table to send with a query through <see cref="QueryOptions.ExternalTables"/>.</summary>
/// <remarks>
/// The table copies the column list in order. It borrows the column data. Keep the data unchanged
/// until the query completes or the enumerator is disposed.
/// </remarks>
public sealed class ClickHouseExternalTable
{
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);
    private static readonly Regex TableName = new(@"\A[A-Za-z_][A-Za-z0-9_]*\z", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    private static readonly HashSet<string> ReservedNames = new(StringComparer.OrdinalIgnoreCase)
    {
        // A table named param would supply the SQL parameters param_format and param_structure.
        "query", "param",

        // ClickHouse applies these _format fields as server format settings and changes the wire format.
        "default", "input", "output",
    };

    /// <summary>Creates a table with one or more uniquely named columns of equal length, including zero.</summary>
    /// <param name="name">An ASCII identifier, unique ignoring case. Avoid query, param, the prefix param_,
    /// and names whose metadata conflicts with HTTP settings, such as default, input or output.</param>
    /// <param name="columns">Typed columns in table order.</param>
    public ClickHouseExternalTable(string name, IReadOnlyList<ClickHouseExternalColumn> columns)
    {
        ValidateText(name, nameof(name));
        if (!TableName.IsMatch(name))
            throw new ArgumentException("Use an ASCII table identifier.", nameof(name));
        if (ReservedNames.Contains(name) || name.StartsWith("param_", StringComparison.OrdinalIgnoreCase))
            throw new ArgumentException($"External table name '{name}' is reserved for HTTP parameters or settings.", nameof(name));

        ArgumentNullException.ThrowIfNull(columns);
        if (columns.Count == 0)
            throw new ArgumentException($"External table '{name}' requires at least one column.", nameof(columns));

        var snapshot = new ClickHouseExternalColumn[columns.Count];
        var names = new HashSet<string>(StringComparer.Ordinal);
        for (var i = 0; i < snapshot.Length; i++)
        {
            var column = columns[i] ?? throw new ArgumentException($"External table '{name}' contains a null column.", nameof(columns));
            if (!names.Add(column.Name))
                throw new ArgumentException($"Duplicate column '{column.Name}' in external table '{name}'.", nameof(columns));
            if (column.RowCount < 0 || (i > 0 && column.RowCount != snapshot[0].RowCount))
                throw new ArgumentException($"All columns of external table '{name}' must have the same row count.", nameof(columns));

            snapshot[i] = column;
        }

        Name = name;
        Columns = Array.AsReadOnly(snapshot);
    }

    /// <summary>Gets the table name used in the query.</summary>
    public string Name { get; }

    /// <summary>Gets the columns in table order.</summary>
    public IReadOnlyList<ClickHouseExternalColumn> Columns { get; }

    internal static void ValidateText(string text, string parameter)
    {
        ArgumentNullException.ThrowIfNull(text, parameter);
        if (string.IsNullOrWhiteSpace(text))
            throw new ArgumentException("Specify a non-empty name or type.", parameter);

        try
        {
            // StrictUtf8 rejects unpaired UTF-16 surrogates.
            StrictUtf8.GetByteCount(text);
        }
        catch (EncoderFallbackException ex)
        {
            throw new ArgumentException("External table names, column names and types must contain valid Unicode.", parameter, ex);
        }
    }
}
