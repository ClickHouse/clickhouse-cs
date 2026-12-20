using System;
using System.Globalization;
using System.Numerics;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Numerics;
using ClickHouse.Driver.Types.Grammar;

namespace ClickHouse.Driver.Types;

internal class DecimalType : ParameterizedType, ITypedWriter<decimal>, ITypedWriter<ClickHouseDecimal>, ITypedReader<decimal>, ITypedReader<ClickHouseDecimal>
{
    private const int MaxSystemDecimalScale = 28;

    private int scale;

    public virtual int Precision { get; init; }

    /// <summary>
    /// Gets or sets the decimal 'scale' (precision) in ClickHouse
    /// </summary>
    public int Scale
    {
        get => scale;
        set
        {
            scale = value;
            Exponent = BigInteger.Pow(10, value);
        }
    }

    /// <summary>
    /// Gets decimal exponent value based on Scale
    /// </summary>
    public BigInteger Exponent { get; private set; }

    public override string Name => "Decimal";

    /// <summary>
    /// Gets size of type in bytes
    /// </summary>
    public virtual int Size => GetSizeFromPrecision(Precision);

    public override Type FrameworkType => UseBigDecimal ? typeof(ClickHouseDecimal) : typeof(decimal);

    public ClickHouseDecimal MaxValue => new(BigInteger.Pow(10, Precision) - 1, Scale);

    public ClickHouseDecimal MinValue => new(1 - BigInteger.Pow(10, Precision), Scale);

    public override ParameterizedType Parse(SyntaxTreeNode node, Func<SyntaxTreeNode, ClickHouseType> parseClickHouseTypeFunc, TypeSettings settings)
    {
        var precision = int.Parse(node.ChildNodes[0].Value, CultureInfo.InvariantCulture);
        var scale = int.Parse(node.ChildNodes[1].Value, CultureInfo.InvariantCulture);

        var size = GetSizeFromPrecision(precision);

        return size switch
        {
            4 => new Decimal32Type { Precision = precision, Scale = scale, UseBigDecimal = settings.useBigDecimal },
            8 => new Decimal64Type { Precision = precision, Scale = scale, UseBigDecimal = settings.useBigDecimal },
            16 => new Decimal128Type { Precision = precision, Scale = scale, UseBigDecimal = settings.useBigDecimal },
            32 => new Decimal256Type { Precision = precision, Scale = scale, UseBigDecimal = settings.useBigDecimal },
            _ => new DecimalType { Precision = precision, Scale = scale, UseBigDecimal = settings.useBigDecimal },
        };
    }

    public override object Read(ExtendedBinaryReader reader)
        // The cast to object stops the ternary unifying decimal into ClickHouseDecimal through its implicit
        // conversion, which would give the UseBigDecimal=false branch the wrong type.
        => UseBigDecimal ? ReadClickHouseDecimal(reader) : (object)ReadDecimal(reader);

    // Both representations stay available to the typed read; only the boxed Read follows UseBigDecimal.
    decimal ITypedReader<decimal>.ReadValue(ExtendedBinaryReader reader) => ReadDecimal(reader);

    ClickHouseDecimal ITypedReader<ClickHouseDecimal>.ReadValue(ExtendedBinaryReader reader) => ReadClickHouseDecimal(reader);

    private ClickHouseDecimal ReadClickHouseDecimal(ExtendedBinaryReader reader)
    {
        var mantissa = Size switch
        {
            4 => (BigInteger)reader.ReadInt32(),
            8 => (BigInteger)reader.ReadInt64(),
            _ => ReadMantissa(reader),
        };
        return new ClickHouseDecimal(mantissa, Scale);
    }

    // The value is built from the mantissa and the column scale directly. Dividing the mantissa by
    // the exponent would give the same number but drop trailing zeros (70000 / 10000 is 7, not 7.0000).
    private decimal ReadDecimal(ExtendedBinaryReader reader) => Size switch
    {
        4 => MakeDecimal(reader.ReadInt32(), Scale),
        8 => MakeDecimal(reader.ReadInt64(), Scale),
        _ => ReadWideDecimal(reader),
    };

    private decimal ReadWideDecimal(ExtendedBinaryReader reader)
    {
        var mantissa = ReadMantissa(reader);
        var scale = Scale;
        // A scale above 28 or a mantissa wider than 96 bits does not fit System.Decimal as stored,
        // but the value can still be exact once trailing zeros are dropped.
        ClickHouseDecimal.TrimToDecimalRange(ref mantissa, ref scale);
        if (scale > MaxSystemDecimalScale)
            throw new OverflowException("Value cannot be represented as System.Decimal");

        var negative = mantissa.Sign < 0;
        Span<int> bits = stackalloc int[4];
        decimal.GetBits((decimal)BigInteger.Abs(mantissa), bits);
        return new decimal(bits[0], bits[1], bits[2], negative, (byte)scale);
    }

    // Callers pass a scale of at most 28 (a Decimal32/Decimal64 has a scale of at most 18).
    private static decimal MakeDecimal(long mantissa, int scale)
    {
        var negative = mantissa < 0;
        var magnitude = negative ? unchecked((ulong)-mantissa) : (ulong)mantissa;
        return new decimal((int)magnitude, (int)(magnitude >> 32), 0, negative, (byte)scale);
    }

    private BigInteger ReadMantissa(ExtendedBinaryReader reader)
    {
        Span<byte> buffer = stackalloc byte[Size];
        reader.ReadBytes(buffer);
        return new BigInteger(buffer);
    }

    public override string ToString() => $"{Name}({Precision}, {Scale})";

    public override void Write(ExtendedBinaryWriter writer, object value)
    {
        try
        {
            ClickHouseDecimal @decimal = value is ClickHouseDecimal chd ? chd : Convert.ToDecimal(value, CultureInfo.InvariantCulture);
            WriteScaled(writer, @decimal);
        }
        catch (OverflowException)
        {
            throw new ArgumentOutOfRangeException(nameof(value), value, $"Value cannot be represented");
        }
    }

    public void WriteValue(ExtendedBinaryWriter writer, decimal value) => WriteValue(writer, (ClickHouseDecimal)value);

    public void WriteValue(ExtendedBinaryWriter writer, ClickHouseDecimal value)
    {
        try
        {
            WriteScaled(writer, value);
        }
        catch (OverflowException)
        {
            throw new ArgumentOutOfRangeException(nameof(value), value, $"Value cannot be represented");
        }
    }

    private void WriteScaled(ExtendedBinaryWriter writer, ClickHouseDecimal value)
    {
        var mantissa = ClickHouseDecimal.ScaleMantissa(value, Scale);

        // ClickHouse rejects out-of-range decimal mantissas (TCP client throws OverflowException).
        // The HTTP path previously only checked the storage width, not the decimal precision,
        // so values such as Decimal(9,0)=1000000000 were silently stored. Enforce the precision
        // range here: the scaled mantissa must fit in [-10^Precision, 10^Precision) exclusive.
        var maxMantissa = BigInteger.Pow(10, Precision) - BigInteger.One;
        if (mantissa < -maxMantissa || mantissa > maxMantissa)
            throw new OverflowException($"Value {mantissa} exceeds the declared precision {Precision} of decimal type '{Name}'.");

        WriteBigInteger(writer, mantissa);
    }

    internal virtual bool UseBigDecimal { get; init; }

    private static int GetSizeFromPrecision(int precision) => precision switch
    {
        int p when p >= 1 && p <= 9 => 4,
        int p when p >= 10 && p <= 18 => 8,
        int p when p >= 19 && p <= 38 => 16,
        int p when p >= 39 && p <= 76 => 32,
        _ => throw new ArgumentOutOfRangeException(nameof(precision)),
    };

    private void WriteBigInteger(ExtendedBinaryWriter writer, BigInteger value)
    {
        // Size is always one of {4, 8, 16, 32} (see GetSizeFromPrecision), so a stack
        // buffer avoids both the BigInteger.ToByteArray() and the new byte[Size] allocation.
        Span<byte> decimalBytes = stackalloc byte[Size];

        if (!value.TryWriteBytes(decimalBytes, out int bytesWritten))
            throw new OverflowException($"Trying to write {value.GetByteCount()} bytes, at most {Size} expected");

        // Fill the bytes past the mantissa: 0xFF to sign-extend a negative value, 0x00 for a
        // positive one. The positive case is explicit rather than relying on the stackalloc being
        // zero-initialized (guaranteed only while the compiler emits localsinit; a future
        // [SkipLocalsInit] would leave stack garbage in the high bytes and corrupt the value).
        decimalBytes.Slice(bytesWritten).Fill(value.Sign < 0 ? (byte)0xFF : (byte)0x00);
        writer.Write(decimalBytes);
    }
}
