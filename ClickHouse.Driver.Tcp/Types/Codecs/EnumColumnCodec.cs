using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq.Expressions;
using System.Reflection;
using System.Text;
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
    /// Builds an enum codec by parsing the <c>'label' = ordinal</c> members from the type node's arguments.
    /// </summary>
    /// <param name="node">The parsed <c>Enum8</c>/<c>Enum16</c> type node.</param>
    /// <param name="parseOrdinal">Parses and range-checks a member's ordinal into the underlying type.</param>
    /// <returns>The codec.</returns>
    /// <exception cref="FormatException">A member is malformed or an ordinal is out of the underlying type's range.</exception>
    public static EnumColumnCodec<T> Create(TypeNode node, Func<long, string, T> parseOrdinal)
    {
        var labelToOrdinal = new Dictionary<string, T>(StringComparer.Ordinal);
        var ordinalToLabel = new Dictionary<T, string>();
        var declared = new List<KeyValuePair<string, long>>(node.Arguments.Count);
        T nullPlaceholder = default;
        bool haveMember = false;

        foreach (TypeNode argument in node.Arguments)
        {
            (string label, long ordinal) = EnumColumnCodec.ParseMember(argument.Name, node);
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
    /// <summary>Builds the codec for a bare <c>Enum</c>, whose width comes from the declared ordinals.</summary>
    /// <param name="node">The parsed <c>Enum</c> type node.</param>
    /// <returns>An <c>Enum8</c> or <c>Enum16</c> codec, named for the width chosen.</returns>
    /// <exception cref="FormatException">A member is malformed, or no member is declared.</exception>
    public static IColumnCodec Create(TypeNode node)
    {
        // Match the server: use Enum8 when every ordinal fits, otherwise Enum16.
        bool fitsInt8 = true;
        foreach (TypeNode argument in node.Arguments)
        {
            (_, long ordinal) = ParseMember(argument.Name, node);
            if (ordinal is < sbyte.MinValue or > sbyte.MaxValue)
            {
                fitsInt8 = false;
            }
        }

        var sized = new TypeNode(fitsInt8 ? "Enum8" : "Enum16", node.Arguments, node.HasArgumentList);
        return fitsInt8 ? Enum8ColumnCodec.Create(sized) : Enum16ColumnCodec.Create(sized);
    }

    /// <summary>Parses a single <c>'label' = ordinal</c> member token into its label and ordinal.</summary>
    internal static (string Label, long Ordinal) ParseMember(string token, TypeNode node)
    {
        string member = token.Trim();
        if (!TryReadLabel(member, out string label, out int afterLabel))
        {
            throw new FormatException($"Malformed enum member '{token}' in type '{node}': expected a quoted label.");
        }

        string rest = member.Substring(afterLabel).Trim();
        if (rest.Length == 0 || rest[0] != '=')
        {
            throw new FormatException($"Malformed enum member '{token}' in type '{node}': expected '= ordinal' after the label.");
        }

        string ordinalText = rest.Substring(1).Trim();
        if (!TryParseIntegerLiteral(ordinalText, out long ordinal))
        {
            throw new FormatException($"Malformed enum member '{token}' in type '{node}': '{ordinalText}' is not a valid ordinal.");
        }

        return (label, ordinal);
    }

    // Reads the label at the start of a member: a single-quoted string literal, or a hexadecimal/binary string
    // literal (x'61', b'01100001') whose bytes the server decodes to the label. Anything else is malformed.
    private static bool TryReadLabel(string member, out string label, out int end)
    {
        label = null;
        end = 0;
        if (member.Length == 0)
        {
            return false;
        }

        if (member[0] == '\'')
        {
            return QuotedText.TryRead(member, 0, out label, out end);
        }

        if (member.Length >= 2 && member[0] is 'x' or 'X' or 'b' or 'B' && member[1] == '\'')
        {
            int close = member.IndexOf('\'', 2);
            if (close < 0 || !TryDecodeByteLiteral(member[0], member.Substring(2, close - 2), out byte[] bytes))
            {
                return false;
            }

            label = Encoding.UTF8.GetString(bytes);
            end = close + 1;
            return true;
        }

        return false;
    }

    // Decodes the body of a hexadecimal (x'..') or binary (b'..') string literal to its bytes.
    private static bool TryDecodeByteLiteral(char prefix, string digits, out byte[] bytes)
    {
        bytes = null;
        bool hex = prefix is 'x' or 'X';
        if (hex)
        {
            // The server pads an odd number of hex digits with a leading zero, so x'a' is 0x0A.
            var padded = digits.Length % 2 == 0 ? digits : "0" + digits;

            bytes = new byte[padded.Length / 2];
            for (int i = 0; i < bytes.Length; i++)
            {
                int high = HexValue(padded[2 * i]);
                int low = HexValue(padded[(2 * i) + 1]);
                if (high < 0 || low < 0)
                {
                    return false;
                }

                bytes[i] = (byte)((high << 4) | low);
            }

            return true;
        }

        if (digits.Length % 8 != 0)
        {
            return false;
        }

        bytes = new byte[digits.Length / 8];
        for (int i = 0; i < bytes.Length; i++)
        {
            int value = 0;
            for (int b = 0; b < 8; b++)
            {
                char c = digits[(8 * i) + b];
                if (c is not ('0' or '1'))
                {
                    return false;
                }

                value = (value << 1) | (c - '0');
            }

            bytes[i] = (byte)value;
        }

        return true;
    }

    private static int HexValue(char c) => c switch
    {
        >= '0' and <= '9' => c - '0',
        >= 'a' and <= 'f' => c - 'a' + 10,
        >= 'A' and <= 'F' => c - 'A' + 10,
        _ => -1,
    };

    // Parses an integer literal as the server does: decimal, 0x/0X hexadecimal, or 0b/0B binary, with an
    // optional sign and single underscores between digits (1_0). Returns false for any other form.
    private static bool TryParseIntegerLiteral(string text, out long value)
    {
        value = 0;
        if (string.IsNullOrEmpty(text))
        {
            return false;
        }

        int i = 0;
        bool negative = false;
        if (text[i] == '+' || text[i] == '-')
        {
            negative = text[i] == '-';
            i++;
        }

        if (i >= text.Length)
        {
            return false;
        }

        int radix = 10;
        if (text[i] == '0' && i + 1 < text.Length && text[i + 1] is 'x' or 'X')
        {
            radix = 16;
            i += 2;
        }
        else if (text[i] == '0' && i + 1 < text.Length && text[i + 1] is 'b' or 'B')
        {
            radix = 2;
            i += 2;
        }

        ulong magnitude = 0;
        bool anyDigit = false;
        bool afterUnderscore = false;
        for (; i < text.Length; i++)
        {
            char c = text[i];
            if (c == '_')
            {
                if (!anyDigit || afterUnderscore)
                {
                    return false;
                }

                afterUnderscore = true;
                continue;
            }

            int digit = HexValue(c);
            if (digit < 0 || digit >= radix)
            {
                return false;
            }

            if (magnitude > (ulong.MaxValue - (ulong)digit) / (ulong)radix)
            {
                return false;
            }

            magnitude = (magnitude * (ulong)radix) + (ulong)digit;
            anyDigit = true;
            afterUnderscore = false;
        }

        if (!anyDigit || afterUnderscore)
        {
            return false;
        }

        if (negative)
        {
            if (magnitude > 9223372036854775808UL)
            {
                return false;
            }

            value = magnitude == 9223372036854775808UL ? long.MinValue : -(long)magnitude;
        }
        else
        {
            if (magnitude > long.MaxValue)
            {
                return false;
            }

            value = (long)magnitude;
        }

        return true;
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
