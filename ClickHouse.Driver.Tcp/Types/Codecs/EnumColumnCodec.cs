using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq.Expressions;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using ClickHouse.Driver.Tcp.Protocol;

namespace ClickHouse.Driver.Tcp.Types.Codecs;

/// <summary>
/// Reads and writes <c>Enum8</c> or <c>Enum16</c> ordinals and their declared labels. Decoded columns expose raw
/// ordinals through <see cref="IColumn{T}"/> and labels through <see cref="IEnumColumn"/> or string projection.
/// </summary>
/// <typeparam name="T">The underlying signed integer type (<see cref="sbyte"/> or <see cref="short"/>).</typeparam>
internal sealed class EnumColumnCodec<T> : IColumnCodec
    where T : unmanaged
{
    private static readonly MethodInfo LabelMethod =
        typeof(EnumMemberTable).GetMethod(nameof(EnumMemberTable.Label), BindingFlags.Public | BindingFlags.Instance);

    private readonly FixedWidthColumnCodec<T> underlying;

    private readonly EnumMemberTable members;

    private readonly T nullPlaceholder;

    private EnumColumnCodec(
        string typeName,
        IReadOnlyDictionary<string, T> labelToOrdinal,
        IReadOnlyDictionary<T, string> ordinalToLabel,
        EnumMemberTable members,
        T nullPlaceholder)
    {
        TypeName = typeName;
        underlying = new FixedWidthColumnCodec<T>(typeName);
        LabelToOrdinal = labelToOrdinal;
        OrdinalToLabel = ordinalToLabel;
        this.members = members;
        this.nullPlaceholder = nullPlaceholder;
    }

    /// <inheritdoc/>
    public string TypeName { get; }

    /// <inheritdoc/>
    public Type ElementType => typeof(T);

    /// <inheritdoc/>
    // A declared member ordinal, not default(T): the ordinal 0 need not be a member, and the server can reject
    // an undeclared ordinal even at a Nullable(Enum) null position where it is only a placeholder.
    public object NullPlaceholder => nullPlaceholder;

    /// <inheritdoc/>
    // Labels project to their encoded ordinal so LowCardinality keys agree with the wire.
    public object LowCardinalityKeyWriter(Type writeType)
    {
        if (writeType == typeof(T))
        {
            return LowCardinalityKeys.Identity<T>();
        }

        return writeType == typeof(string) ? LowCardinalityKeys.Projected<string, T>(ToOrdinal) : null;
    }

    /// <summary>The enum's declared members, mapping each label to its underlying ordinal.</summary>
    public IReadOnlyDictionary<string, T> LabelToOrdinal { get; }

    /// <summary>The reverse map, from ordinal to label.</summary>
    public IReadOnlyDictionary<T, string> OrdinalToLabel { get; }

    /// <summary>
    /// A label is a reading as well as the ordinal. Diagnostics only; <see cref="TryProjectRead"/> is the
    /// authority.
    /// </summary>
    public IReadOnlyList<Type> ReadableElementTypes { get; } = new[] { typeof(T), typeof(string) };

    /// <summary>A column of labels writes as well as a column of ordinals.</summary>
    public IReadOnlyList<Type> WritableElementTypes { get; } = new[] { typeof(T), typeof(string) };

    /// <summary>
    /// Builds an enum codec by parsing the <c>'label' = ordinal</c> (or <c>'label'</c>) members from the type node's
    /// arguments.
    /// </summary>
    /// <param name="node">The parsed <c>Enum8</c>/<c>Enum16</c> type node.</param>
    /// <param name="parseOrdinal">Parses and range-checks a member's ordinal into the underlying type.</param>
    /// <returns>The codec.</returns>
    /// <exception cref="FormatException">
    /// A member is malformed, members mix the two forms (see <see cref="EnumColumnCodec.ParseMembers"/>), or an ordinal
    /// is out of the underlying type's range.
    /// </exception>
    public static EnumColumnCodec<T> Create(TypeNode node, Func<long, string, T> parseOrdinal)
    {
        var labelToOrdinal = new Dictionary<string, T>(StringComparer.Ordinal);
        var ordinalToLabel = new Dictionary<T, string>();
        var declared = new List<KeyValuePair<string, long>>(node.Arguments.Count);
        T nullPlaceholder = default;
        bool haveMember = false;

        foreach ((string label, long ordinal) in EnumColumnCodec.ParseMembers(node))
        {
            T value = parseOrdinal(ordinal, node.Name);
            if (!labelToOrdinal.TryAdd(label, value))
            {
                throw new FormatException($"Enum type '{node}' declares the label '{label}' more than once.");
            }

            if (!ordinalToLabel.TryAdd(value, label))
            {
                throw new FormatException($"Enum type '{node}' declares the ordinal {ordinal} more than once.");
            }

            declared.Add(new KeyValuePair<string, long>(label, ordinal));

            if (!haveMember)
            {
                // The first declared member is a guaranteed-valid placeholder for a Nullable(Enum) null row.
                nullPlaceholder = value;
                haveMember = true;
            }
        }

        if (!haveMember)
        {
            throw new FormatException($"Enum type '{node}' declares no members.");
        }

        string typeName = node.ToString();
        return new EnumColumnCodec<T>(typeName, labelToOrdinal, ordinalToLabel, new EnumMemberTable(typeName, declared), nullPlaceholder);
    }

    /// <inheritdoc/>
    public async ValueTask<IColumn> ReadColumnAsync(ClickHouseBinaryReader reader, string columnName, string columnType, int rowCount, CancellationToken cancellationToken)
    {
        IColumn ordinals = await underlying.ReadColumnAsync(reader, columnName, columnType, rowCount, cancellationToken).ConfigureAwait(false);
        try
        {
            return new EnumColumn<T>((IColumn<T>)ordinals, members);
        }
        catch
        {
            ordinals.Dispose();
            throw;
        }
    }

    /// <inheritdoc/>
    // The labels are a placeholder shape too, so a Nullable(Enum) written from labels has one for its null rows.
    public object NullPlaceholderAs(Type writeType)
    {
        if (writeType == typeof(T))
        {
            return nullPlaceholder;
        }

        return writeType == typeof(string)
            ? OrdinalToLabel[nullPlaceholder]
            : throw new NotSupportedException($"The '{TypeName}' codec has no null placeholder for {writeType}.");
    }

    /// <inheritdoc/>
    public bool TryProjectRead(Expression value, Type targetType, out Expression projected)
    {
        ColumnValueProjections.RequireSourceType(value, typeof(T), TypeName);

        if (targetType == typeof(T))
        {
            projected = value;
            return true;
        }

        // The members are a constant of this codec, so the lookup is a call on it with the ordinal widened to long
        // — the same table the public IEnumColumn view answers from.
        projected = targetType == typeof(string)
            ? Expression.Call(Expression.Constant(members), LabelMethod, Expression.Convert(value, typeof(long)))
            : null;
        return projected is not null;
    }

    /// <inheritdoc/>
    public bool CanWrite(IColumn column) => underlying.CanWrite(column) || column is IColumn<string>;

    // A column of labels reaches the underlying ordinal codec as a borrowed view that resolves each label on
    // access, so no converted array is materialized.
    private IColumn AsOrdinals(IColumn column)
        => column is IColumn<string> labels && column is not IColumn<T>
            ? new ProjectedColumn<string, T>(TypeName, labels, ToOrdinal)
            : column;

    /// <inheritdoc/>
    public void WriteColumn(ClickHouseBinaryWriter writer, IColumn column, int start, int length)
        => underlying.WriteColumn(writer, AsOrdinals(column), start, length);

    /// <summary>The ordinal a label is declared with.</summary>
    /// <exception cref="ArgumentException">The type declares no member with that label, or the label is null.</exception>
    private T ToOrdinal(string label)
        => label is not null && LabelToOrdinal.TryGetValue(label, out T ordinal)
            ? ordinal
            : throw members.NoSuchLabel(label, nameof(label));
}

/// <summary>Creates bare enums and parses enum members.</summary>
internal static class EnumColumnCodec
{
    /// <summary>
    /// Builds the codec for a bare <c>Enum</c>, whose width comes from the members' ordinals, assigned ones included.
    /// </summary>
    /// <param name="node">The parsed <c>Enum</c> type node.</param>
    /// <returns>An <c>Enum8</c> or <c>Enum16</c> codec, named for the width chosen.</returns>
    /// <exception cref="FormatException">
    /// A member is malformed, members mix the two forms, an ordinal is out of the Int16 range, or no member is declared.
    /// </exception>
    public static IColumnCodec Create(TypeNode node)
    {
        // Match the server: use Enum8 when every ordinal fits, otherwise Enum16.
        bool fitsInt8 = true;
        foreach ((_, long ordinal) in ParseMembers(node))
        {
            if (ordinal is < sbyte.MinValue or > sbyte.MaxValue)
            {
                fitsInt8 = false;
            }
        }

        var sized = new TypeNode(fitsInt8 ? "Enum8" : "Enum16", node.Arguments, node.HasArgumentList);
        return fitsInt8 ? Enum8ColumnCodec.Create(sized) : Enum16ColumnCodec.Create(sized);
    }

    /// <summary>
    /// Parses the members of an enum type node. A member may omit its ordinal; the server then numbers it with the
    /// first member's ordinal (1 when the first member has none) plus the member's position, counted from 0.
    /// </summary>
    /// <param name="node">The parsed <c>Enum</c>, <c>Enum8</c> or <c>Enum16</c> type node.</param>
    /// <returns>Each member's label and ordinal, in declaration order.</returns>
    /// <exception cref="FormatException">
    /// A member is malformed, or, after the first member, some members declare an ordinal and some do not.
    /// </exception>
    internal static List<(string Label, long Ordinal)> ParseMembers(TypeNode node)
    {
        var members = new List<(string Label, long Ordinal)>(node.Arguments.Count);
        long first = 1;
        int omittedAfterFirst = 0;
        for (int i = 0; i < node.Arguments.Count; i++)
        {
            TypeNode argument = node.Arguments[i];
            if (argument.HasArgumentList)
            {
                throw new FormatException($"Malformed enum member '{argument}' in type '{node}': expected a quoted label, not an argument list.");
            }

            (string label, long? ordinal) = ParseMember(argument.Name, node);
            if (i == 0)
            {
                first = ordinal ?? first;
            }
            else if (ordinal is null)
            {
                omittedAfterFirst++;
            }

            members.Add((label, ordinal ?? first + i));
        }

        if (omittedAfterFirst != 0 && omittedAfterFirst != members.Count - 1)
        {
            throw new FormatException(
                $"Malformed enum type '{node}': after the first member, either every member declares an ordinal or none does.");
        }

        return members;
    }

    /// <summary>Parses a single <c>'label' = ordinal</c> or <c>'label'</c> member token into its label and ordinal.</summary>
    private static (string Label, long? Ordinal) ParseMember(string token, TypeNode node)
    {
        // Scan the quoted label because it may contain escaped separators.
        int open = token.IndexOf('\'');
        if (open < 0)
        {
            throw new FormatException($"Malformed enum member '{token}' in type '{node}': expected a quoted label.");
        }

        if (!QuotedText.TryRead(token, open, out string label, out int afterLabel))
        {
            throw new FormatException($"Malformed enum member '{token}' in type '{node}': unterminated label.");
        }

        string rest = token.Substring(afterLabel).Trim();
        if (rest.Length == 0 && open == 0)
        {
            return (label, null);
        }

        if (rest.Length == 0 || rest[0] != '=')
        {
            throw new FormatException($"Malformed enum member '{token}' in type '{node}': expected '= ordinal' after the label.");
        }

        string ordinalText = rest.Substring(1).Trim();
        if (!long.TryParse(ordinalText, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long ordinal))
        {
            throw new FormatException($"Malformed enum member '{token}' in type '{node}': '{ordinalText}' is not a valid ordinal.");
        }

        return (label, ordinal);
    }
}

/// <summary>Factory for the <c>Enum8</c> codec (underlying <see cref="sbyte"/>).</summary>
internal static class Enum8ColumnCodec
{
    /// <summary>Builds an <c>Enum8</c> codec from its type node.</summary>
    public static IColumnCodec Create(TypeNode node) => EnumColumnCodec<sbyte>.Create(node, static (ordinal, typeName) =>
    {
        if (ordinal is < sbyte.MinValue or > sbyte.MaxValue)
        {
            throw new FormatException($"{typeName} ordinal {ordinal} is out of the Int8 range [-128, 127].");
        }

        return (sbyte)ordinal;
    });
}

/// <summary>Factory for the <c>Enum16</c> codec (underlying <see cref="short"/>).</summary>
internal static class Enum16ColumnCodec
{
    /// <summary>Builds an <c>Enum16</c> codec from its type node.</summary>
    public static IColumnCodec Create(TypeNode node) => EnumColumnCodec<short>.Create(node, static (ordinal, typeName) =>
    {
        if (ordinal is < short.MinValue or > short.MaxValue)
        {
            throw new FormatException($"{typeName} ordinal {ordinal} is out of the Int16 range [-32768, 32767].");
        }

        return (short)ordinal;
    });
}
