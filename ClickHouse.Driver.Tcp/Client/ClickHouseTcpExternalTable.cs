using System;
using System.Collections.Generic;
using System.Text;

namespace ClickHouse.Driver.Tcp;

/// <summary>
/// A named table sent with one query through <see cref="ClickHouseTcpQueryOptions.ExternalTables"/>.
/// Each column supplies its ClickHouse type, even when the table has no rows.
/// </summary>
/// <remarks>
/// <para>
/// The table copies the list of columns and borrows their values. Keep the columns and their backing arrays
/// valid and unchanged until the query completes. The table does not dispose the columns.
/// </para>
/// <para>
/// Use a name that does not match a temporary table. A pinned session rejects a conflict before upload.
/// On a pooled connection, ClickHouse can append the rows to a temporary table with the same name.
/// </para>
/// <para>
/// Use <c>DateTime64(S)</c> or <c>Time64(S)</c> for fractional seconds. Use single quotes for enum labels
/// and write Unicode characters directly in labels and field names, including those in composite types.
/// </para>
/// </remarks>
public sealed class ClickHouseTcpExternalTable
{
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);

    /// <summary>Creates a table with one or more named, typed columns of equal length.</summary>
    /// <param name="name">The table name used in the query.</param>
    /// <param name="columns">Columns in table order. Use <see cref="ClickHouseTcpColumn"/> with explicit ClickHouse types.</param>
    /// <exception cref="ArgumentNullException"><paramref name="name"/> or <paramref name="columns"/> is null.</exception>
    /// <exception cref="ArgumentException">
    /// The table name is blank, the column list is empty, a column is null, a name or type is missing,
    /// a name or type contains invalid Unicode, a column name occurs twice, or the row counts are invalid.
    /// </exception>
    public ClickHouseTcpExternalTable(string name, IReadOnlyList<IColumn> columns)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ValidateUnicode(name, nameof(name));
        ArgumentNullException.ThrowIfNull(columns);
        if (columns.Count == 0)
        {
            throw new ArgumentException($"External table '{name}' requires at least one column.", nameof(columns));
        }

        var snapshot = new IColumn[columns.Count];
        var names = new HashSet<string>(snapshot.Length, StringComparer.Ordinal);
        for (int i = 0; i < snapshot.Length; i++)
        {
            IColumn column = columns[i];
            if (column is null || string.IsNullOrWhiteSpace(column.Name))
            {
                throw new ArgumentException(
                    FormattableString.Invariant($"External table '{name}' requires a named column at index {i}."), nameof(columns));
            }

            ValidateUnicode(column.Name, nameof(columns));
            if (!names.Add(column.Name))
            {
                throw new ArgumentException($"External table '{name}' has duplicate column '{column.Name}'.", nameof(columns));
            }

            if (string.IsNullOrWhiteSpace(column.TypeName))
            {
                throw new ArgumentException(
                    $"Specify a ClickHouse type for column '{column.Name}' of external table '{name}'.", nameof(columns));
            }

            ValidateUnicode(column.TypeName, nameof(columns));
            if (column.RowCount < 0 || (i > 0 && column.RowCount != snapshot[0].RowCount))
            {
                throw new ArgumentException(
                    $"Column '{column.Name}' of external table '{name}' has an invalid row count. All columns must have the same number of rows.",
                    nameof(columns));
            }

            snapshot[i] = column;
        }

        Name = name;
        Columns = Array.AsReadOnly(snapshot);
    }

    /// <summary>The table name used in the query.</summary>
    public string Name { get; }

    /// <summary>The columns in table order.</summary>
    public IReadOnlyList<IColumn> Columns { get; }

    // Replacement characters in the wire encoding could turn distinct names into the same table or column.
    private static void ValidateUnicode(string text, string parameterName)
    {
        try
        {
            StrictUtf8.GetByteCount(text);
        }
        catch (EncoderFallbackException ex)
        {
            throw new ArgumentException("External table names, column names and types must contain valid Unicode.", parameterName, ex);
        }
    }
}
