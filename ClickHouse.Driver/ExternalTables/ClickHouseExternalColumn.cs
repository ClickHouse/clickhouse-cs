#nullable enable
using System;
using System.Collections.Generic;
using System.Linq;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Types;

namespace ClickHouse.Driver.ExternalTables;

/// <summary>A column of values for a <see cref="ClickHouseExternalTable"/>.</summary>
/// <remarks>
/// The driver reads borrowed values during execution. Keep them unchanged until the query completes
/// or you dispose the enumerator. To send nulls, use a nullable ClickHouse type.
/// A String or FixedString cell of type <see cref="System.IO.Stream"/> is read from its current
/// position. Keep the stream open. Before reuse, restore its position or supply a new stream.
/// A non-seekable stream can be used only once.
/// </remarks>
public abstract class ClickHouseExternalColumn
{
    internal ClickHouseExternalColumn(string name, string typeName, int rowCount)
    {
        ClickHouseExternalTable.ValidateText(name, nameof(name));
        ClickHouseExternalTable.ValidateText(typeName, nameof(typeName));
        Name = name;
        TypeName = typeName;
        RowCount = rowCount;
    }

    /// <summary>Gets the column name without SQL quoting.</summary>
    public string Name { get; }

    /// <summary>Gets the ClickHouse type declaration, including any type arguments.</summary>
    public string TypeName { get; }

    /// <summary>Gets the number of values at the time the column was created.</summary>
    public int RowCount { get; }

    /// <summary>Creates a column that borrows the array without copying it.</summary>
    public static ClickHouseExternalColumn Create<T>(string name, string typeName, T[] values)
    {
        ArgumentNullException.ThrowIfNull(values);

        return new Column<T>(name, typeName, values);
    }

    /// <summary>Creates a column that borrows only the specified range of the array.</summary>
    public static ClickHouseExternalColumn Create<T>(string name, string typeName, ArraySegment<T> values)
    {
        if (values.Array is null)
            throw new ArgumentException("The segment must have a backing array.", nameof(values));

        return new Column<T>(name, typeName, values);
    }

    /// <summary>
    /// Borrows an <see cref="IReadOnlyList{T}"/> without copying it. Enumerates other sequences once
    /// and stores their values in an array. The list length must stay the same between executions.
    /// </summary>
    public static ClickHouseExternalColumn Create<T>(string name, string typeName, IEnumerable<T> values)
    {
        ArgumentNullException.ThrowIfNull(values);
        if (values is ArraySegment<T> segment)
            return Create(name, typeName, segment);

        return new Column<T>(name, typeName, values as IReadOnlyList<T> ?? values.ToArray());
    }

    internal abstract Action<ExtendedBinaryWriter, int> CreateWriter(ClickHouseType type);

    private sealed class Column<T>(string name, string typeName, IReadOnlyList<T> values)
        : ClickHouseExternalColumn(name, typeName, values.Count)
    {
        internal override Action<ExtendedBinaryWriter, int> CreateWriter(ClickHouseType type)
        {
            if (values.Count != RowCount)
                throw new InvalidOperationException($"The length of external column '{Name}' changed. Create a new column.");

            type = TransparentWrapper.Unwrap(type);

            if (type is ITypedWriter<T> typed)
                return (writer, row) => typed.WriteValue(writer, values[row]);

            return (writer, row) => writer.WriteValue(type, values[row]);
        }
    }
}
