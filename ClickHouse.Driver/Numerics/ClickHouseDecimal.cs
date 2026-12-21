using System;
using System.Buffers.Binary;
using System.Globalization;
using System.Numerics;
using System.Text;
using ClickHouse.Driver.Common;

namespace ClickHouse.Driver.Numerics;

/// <summary>
/// Arbitrary precision decimal.
/// All operations are exact, except for division. Division truncates the quotient toward zero after at least
/// <see cref="MaxDivisionPrecision"/> significant digits, and always keeps all digits of its integer part.
/// Based on: https://gist.github.com/JcBernack/0b4eef59ca97ee931a2f45542b9ff06d
/// Based on https://stackoverflow.com/a/4524254
/// Original Author: Jan Christoph Bernack (contact: jc.bernack at gmail.com)
/// </summary>
public readonly struct ClickHouseDecimal
    : IComparable, IComparable<ClickHouseDecimal>, IFormattable, IConvertible, IEquatable<ClickHouseDecimal>, IComparable<decimal>
{
    /// <summary>
    /// Gets or sets the global maximum precision of division operations.
    /// </summary>
    public static int MaxDivisionPrecision { get; set; } = 50;

    private const int MaxDecimalScale = 28;

    private static readonly BigInteger MaxDecimalMantissa = new(decimal.MaxValue);

    public ClickHouseDecimal(decimal value)
        : this()
    {
        // Seems to be the cheapest way to get scale. The Span overload fills a stack buffer instead of
        // returning a fresh int[4].
        Span<int> parts = stackalloc int[4];
        decimal.GetBits(value, parts);
        int scale = (parts[3] >> 16) & 0x7F;
        bool negative = (parts[3] & 0x80000000) != 0;

        // The 96-bit mantissa is little-endian and always non-negative (the sign lives in parts[3]), so it
        // is read back unsigned rather than with the extra zero byte a signed read would need.
        Span<byte> data = stackalloc byte[3 * sizeof(int)];
        BinaryPrimitives.WriteInt32LittleEndian(data, parts[0]);
        BinaryPrimitives.WriteInt32LittleEndian(data.Slice(sizeof(int)), parts[1]);
        BinaryPrimitives.WriteInt32LittleEndian(data.Slice(2 * sizeof(int)), parts[2]);

        var mantissa = new BigInteger(data, isUnsigned: true, isBigEndian: false);
        if (negative)
            mantissa = BigInteger.Negate(mantissa);

        Mantissa = mantissa;
        Scale = scale;
    }

    public ClickHouseDecimal(BigInteger mantissa, int scale)
        : this()
    {
        if (scale < 0)
            throw new ArgumentException("Scale cannot be <0", nameof(scale));
        // Normalize(ref mantissa, ref scale);
        Mantissa = mantissa;
        Scale = scale;
    }

    public readonly BigInteger Mantissa { get; }

    public readonly int Scale { get; }

    public static ClickHouseDecimal Zero => new(0, 0);

    public static ClickHouseDecimal One => new(1, 0);

    public int Sign => Mantissa.Sign;

    /// <summary>
    /// Removes trailing zeros on the mantissa
    /// </summary>
    private static void Normalize(ref BigInteger mantissa, ref int scale)
    {
        if (mantissa.IsZero)
        {
            scale = 0;
        }
        else
        {
            BigInteger remainder = 0;
            while (remainder == 0 && scale > 0)
            {
                var shortened = BigInteger.DivRem(mantissa, 10, out remainder);
                if (remainder == 0)
                {
                    mantissa = shortened;
                    scale--;
                }
            }
        }
    }

    /// <summary>
    /// Truncate the number to the given precision by removing the least significant digits.
    /// </summary>
    private static void Truncate(ref BigInteger mantissa, ref int scale, int precision)
    {
        // remove the least significant digits, as long as the number of digits is higher than the given Precision
        int digits = NumberOfDigits(mantissa);
        int digitsToRemove = Math.Max(digits - precision, 0);
        digitsToRemove = Math.Min(digitsToRemove, scale);
        mantissa /= BigInteger.Pow(10, digitsToRemove);
        scale -= digitsToRemove;
    }

    public ClickHouseDecimal Truncate(int precision = 0)
    {
        var mantissa = Mantissa;
        var scale = Scale;
        Truncate(ref mantissa, ref scale, precision);
        return new ClickHouseDecimal(mantissa, scale);
    }

    public ClickHouseDecimal Floor()
    {
        return Truncate(NumberOfDigits(Mantissa) - Scale);
    }

    public static int NumberOfDigits(BigInteger value)
    {
        if (value.IsZero)
            return 0;

        var abs = BigInteger.Abs(value);
        // Log10 is a double: near a power of ten, floor(Log10) + 1 can be one too high or too low
        var digits = (int)Math.Floor(BigInteger.Log10(abs)) + 1;
        var lowerBound = BigInteger.Pow(10, digits - 1);
        if (abs < lowerBound)
            return digits - 1;
        if (abs >= lowerBound * 10)
            return digits + 1;
        return digits;
    }

    public static implicit operator ClickHouseDecimal(int value) => new ClickHouseDecimal(value, 0);

    public static implicit operator ClickHouseDecimal(double value)
    {
        var mantissa = (BigInteger)value;
        int scale = 0;
        double scaleFactor = 1;
        while (Math.Abs((value * scaleFactor) - (double)mantissa) > 0)
        {
            scale += 1;
            scaleFactor *= 10;
            mantissa = (BigInteger)(value * scaleFactor);
        }
        return new ClickHouseDecimal(mantissa, scale);
    }

    public static implicit operator ClickHouseDecimal(decimal value)
    {
        return new ClickHouseDecimal(value);
    }

    public static explicit operator double(ClickHouseDecimal value)
    {
        return (double)value.Mantissa / Math.Pow(10, value.Scale);
    }

    public static explicit operator float(ClickHouseDecimal value)
    {
        return Convert.ToSingle((double)value);
    }

    public static explicit operator decimal(ClickHouseDecimal value)
    {
        var mantissa = value.Mantissa;
        var scale = value.Scale;

        bool negative = mantissa < 0;
        if (negative)
        {
            mantissa = BigInteger.Negate(mantissa);
        }

        TrimToDecimalRange(ref mantissa, ref scale);
        if (scale > MaxDecimalScale)
        {
            ThrowDecimalOverflowException();
        }

        var numberBytes = mantissa.ToByteArray();
        switch (numberBytes.Length)
        {
            case 13 when numberBytes[12] == 0:
                break;

            case (> 12):
                ThrowDecimalOverflowException();
                break;

            default:
                break;
        }

        var data = new byte[3 * sizeof(int)];
        Buffer.BlockCopy(numberBytes, 0, data, 0, Math.Min(numberBytes.Length, 12));

        int part0 = BitConverter.ToInt32(data, 0);
        int part1 = BitConverter.ToInt32(data, 4);
        int part2 = BitConverter.ToInt32(data, 8);

        var result = new decimal(part0, part1, part2, negative, (byte)scale);
        return result;
    }

    public static explicit operator int(ClickHouseDecimal value)
    {
        return (int)(value.Mantissa / BigInteger.Pow(10, value.Scale));
    }

    public static explicit operator uint(ClickHouseDecimal value)
    {
        return (uint)(value.Mantissa / BigInteger.Pow(10, value.Scale));
    }

    public static explicit operator long(ClickHouseDecimal value)
    {
        return (long)(value.Mantissa / BigInteger.Pow(10, value.Scale));
    }

    public static explicit operator ulong(ClickHouseDecimal value)
    {
        return (ulong)(value.Mantissa / BigInteger.Pow(10, value.Scale));
    }

    public static ClickHouseDecimal operator +(ClickHouseDecimal left, ClickHouseDecimal right)
    {
        var scale = Math.Max(left.Scale, right.Scale);
        var left_mantissa = ScaleMantissa(left, scale);
        var right_mantissa = ScaleMantissa(right, scale);

        return new ClickHouseDecimal(left_mantissa + right_mantissa, scale);
    }

    public static ClickHouseDecimal operator -(ClickHouseDecimal left, ClickHouseDecimal right)
    {
        var scale = Math.Max(left.Scale, right.Scale);
        var left_mantissa = ScaleMantissa(left, scale);
        var right_mantissa = ScaleMantissa(right, scale);

        return new ClickHouseDecimal(left_mantissa - right_mantissa, scale);
    }

    public static ClickHouseDecimal operator *(ClickHouseDecimal left, ClickHouseDecimal right)
    {
        return new ClickHouseDecimal(left.Mantissa * right.Mantissa, left.Scale + right.Scale);
    }

    public static ClickHouseDecimal operator /(ClickHouseDecimal dividend, ClickHouseDecimal divisor)
        => Divide(dividend, divisor, MaxDivisionPrecision);

    internal static ClickHouseDecimal Divide(ClickHouseDecimal dividend, ClickHouseDecimal divisor, int maxDivisionPrecision)
    {
        var dividend_mantissa = dividend.Mantissa;
        var divisor_mantissa = divisor.Mantissa;

        var bias = maxDivisionPrecision - (NumberOfDigits(dividend_mantissa) - NumberOfDigits(divisor_mantissa));
        bias = Math.Max(0, bias);
        // keep the result scale at 0 or above, so that a quotient wider than MaxDivisionPrecision keeps its integer part
        bias = Math.Max(bias, divisor.Scale - dividend.Scale);

        dividend_mantissa *= BigInteger.Pow(10, bias);

        var result_mantissa = dividend_mantissa / divisor_mantissa;
        var result_scale = dividend.Scale - divisor.Scale + bias;
        Normalize(ref result_mantissa, ref result_scale);
        return new ClickHouseDecimal(result_mantissa, result_scale);
    }

    public static ClickHouseDecimal operator %(ClickHouseDecimal dividend, ClickHouseDecimal divisor)
    {
        var scale = Math.Max(dividend.Scale, divisor.Scale);
        var dividend_mantissa = ScaleMantissa(dividend, scale);
        var divisor_mantissa = ScaleMantissa(divisor, scale);

        return new ClickHouseDecimal(dividend_mantissa % divisor_mantissa, scale);
    }

    public static bool operator ==(ClickHouseDecimal left, ClickHouseDecimal right)
    {
        return left.CompareTo(right) == 0;
    }

    public static bool operator !=(ClickHouseDecimal left, ClickHouseDecimal right)
    {
        return left.CompareTo(right) != 0;
    }

    public static bool operator <(ClickHouseDecimal left, ClickHouseDecimal right)
    {
        return left.CompareTo(right) < 0;
    }

    public static bool operator >(ClickHouseDecimal left, ClickHouseDecimal right)
    {
        return left.CompareTo(right) > 0;
    }

    public static bool operator <=(ClickHouseDecimal left, ClickHouseDecimal right)
    {
        return left.CompareTo(right) <= 0;
    }

    public static bool operator >=(ClickHouseDecimal left, ClickHouseDecimal right)
    {
        return left.CompareTo(right) >= 0;
    }

    public bool Equals(ClickHouseDecimal other)
    {
        var maxScale = Math.Max(Scale, other.Scale);

        return ScaleMantissa(this, maxScale) == ScaleMantissa(other, maxScale);
    }

    public override bool Equals(object obj) => CompareTo(obj) == 0;

    public override int GetHashCode()
    {
        unchecked
        {
            return (Mantissa.GetHashCode() * 397) ^ Scale;
        }
    }

    public int CompareTo(object obj)
    {
        return obj is ClickHouseDecimal cbi ? CompareTo(cbi) : 1;
    }

    public int CompareTo(ClickHouseDecimal other)
    {
        var maxScale = Math.Max(Scale, other.Scale);
        var left_mantissa = ScaleMantissa(this, maxScale);
        var right_mantissa = ScaleMantissa(other, maxScale);

        return left_mantissa.CompareTo(right_mantissa);
    }

    public string ToString(string format, IFormatProvider formatProvider) => ToString(formatProvider);

    /// <summary>
    /// Writes the value as fixed-point text with the decimal separator of <paramref name="provider"/>.
    /// A null provider writes the invariant form.
    /// </summary>
    public string ToString(IFormatProvider provider)
    {
        provider ??= CultureInfo.InvariantCulture;
        var numberFormat = (NumberFormatInfo)provider.GetFormat(typeof(NumberFormatInfo));
        var builder = new StringBuilder();

        var mantissa = Mantissa;
        if (mantissa < 0)
        {
            builder.Append(numberFormat.NegativeSign);
            mantissa = BigInteger.Negate(mantissa);
        }

        if (Scale > 0)
        {
            var factor = BigInteger.Pow(10, Scale);
            var wholePart = mantissa / factor;
            var fractionalPart = mantissa - (wholePart * factor);
            builder.Append(wholePart.ToString(provider));
            builder.Append(numberFormat.NumberDecimalSeparator);
            builder.Append(fractionalPart.ToString(provider).PadLeft(Scale, '0'));
        }
        else
        {
            builder.Append(mantissa.ToString(provider));
        }
        return builder.ToString();
    }

    /// <summary>
    /// Reads the invariant form of the value: an optional sign, digits, an optional '.' and fractional digits.
    /// ',' separates digit groups of three in the integer digits. Leading and trailing whitespace is ignored;
    /// empty or whitespace text returns <see cref="Zero"/>. Text in any other form throws
    /// <see cref="FormatException"/>.
    /// </summary>
    public static ClickHouseDecimal Parse(string input) => Parse(input, CultureInfo.InvariantCulture);

    /// <summary>
    /// Reads text with the sign, the decimal separator and the thousands separator of <paramref name="provider"/>.
    /// A null provider reads the invariant form. The text must be one number in that form: anything else throws
    /// <see cref="FormatException"/>; empty or whitespace text returns <see cref="Zero"/>. The thousands separator
    /// is read only between digit groups of the size the format of <paramref name="provider"/> writes.
    /// </summary>
    public static ClickHouseDecimal Parse(string input, IFormatProvider provider)
    {
        provider ??= CultureInfo.InvariantCulture;
        var numberFormat = (NumberFormatInfo)provider.GetFormat(typeof(NumberFormatInfo));

        if (string.IsNullOrWhiteSpace(input))
        {
            return Zero;
        }

        if (!DecimalText.TryGetDigits(input, numberFormat, out string digits, out int scale))
        {
            throw new FormatException(
                $"Cannot parse '{input}' as a decimal number with '{numberFormat.NumberDecimalSeparator}' as the decimal separator.");
        }

        var mantissa = BigInteger.Parse(digits, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);
        return new ClickHouseDecimal(mantissa, scale);
    }

    /// <summary>
    /// Writes the invariant form of the value. Use <see cref="ToString(IFormatProvider)"/> with a culture
    /// for text that follows the culture of the machine.
    /// </summary>
    public override string ToString() => ToString(CultureInfo.InvariantCulture);

    public TypeCode GetTypeCode() => TypeCode.Object;

    public bool ToBoolean(IFormatProvider provider) => !Mantissa.IsZero;

    public char ToChar(IFormatProvider provider) => checked((char)(int)this);

    public sbyte ToSByte(IFormatProvider provider) => checked((sbyte)(int)this);

    public byte ToByte(IFormatProvider provider) => checked((byte)(int)this);

    public short ToInt16(IFormatProvider provider) => checked((short)(int)this);

    public ushort ToUInt16(IFormatProvider provider) => checked((ushort)(uint)this);

    public int ToInt32(IFormatProvider provider) => (int)this;

    public uint ToUInt32(IFormatProvider provider) => (uint)this;

    public long ToInt64(IFormatProvider provider) => (long)this;

    public ulong ToUInt64(IFormatProvider provider) => (ulong)this;

    public float ToSingle(IFormatProvider provider) => (float)this;

    public double ToDouble(IFormatProvider provider) => (double)this;

    public decimal ToDecimal(IFormatProvider provider) => (decimal)this;

    public DateTime ToDateTime(IFormatProvider provider) => throw new NotSupportedException();

    public object ToType(Type conversionType, IFormatProvider provider)
    {
        ArgumentNullException.ThrowIfNull(conversionType);

        if (conversionType == typeof(BigInteger))
        {
            var mantissa = this.Mantissa;
            var scale = this.Scale;
            Truncate(ref mantissa, ref scale, 0);
            return mantissa;
        }

        if (conversionType == typeof(ClickHouseDecimal) || conversionType == typeof(object))
            return this;

        // Convert.ChangeType calls ToType for every type it does not convert itself, so calling back
        // into it from here recurses without end. An enum reports the TypeCode of its underlying type,
        // but Convert has no conversion to it (the same as for decimal).
        var typeCode = conversionType.IsEnum ? TypeCode.Object : Type.GetTypeCode(conversionType);
        return typeCode switch
        {
            TypeCode.Boolean => ToBoolean(provider),
            TypeCode.Char => ToChar(provider),
            TypeCode.SByte => ToSByte(provider),
            TypeCode.Byte => ToByte(provider),
            TypeCode.Int16 => ToInt16(provider),
            TypeCode.UInt16 => ToUInt16(provider),
            TypeCode.Int32 => ToInt32(provider),
            TypeCode.UInt32 => ToUInt32(provider),
            TypeCode.Int64 => ToInt64(provider),
            TypeCode.UInt64 => ToUInt64(provider),
            TypeCode.Single => ToSingle(provider),
            TypeCode.Double => ToDouble(provider),
            TypeCode.Decimal => ToDecimal(provider),
            TypeCode.DateTime => ToDateTime(provider),
            TypeCode.String => ToString(provider),
            _ => throw new InvalidCastException($"Invalid cast from '{typeof(ClickHouseDecimal).FullName}' to '{conversionType.FullName}'."),
        };
    }

    public int CompareTo(decimal other) => CompareTo((ClickHouseDecimal)other);

    /// <summary>
    /// Drops trailing zeros while the value does not fit <see cref="decimal"/> (a scale above 28 or a
    /// mantissa wider than 96 bits), so a value stored with a wider representation than it needs
    /// converts exactly. The value itself never changes; if it needs more than 28 fractional digits,
    /// nothing is dropped and the caller's range check rejects it.
    /// </summary>
    internal static void TrimToDecimalRange(ref BigInteger mantissa, ref int scale)
    {
        if (scale > MaxDecimalScale)
        {
            var quotient = BigInteger.DivRem(mantissa, BigInteger.Pow(10, scale - MaxDecimalScale), out var remainder);
            if (!remainder.IsZero)
                return;
            mantissa = quotient;
            scale = MaxDecimalScale;
        }

        while (scale > 0 && BigInteger.Abs(mantissa) > MaxDecimalMantissa)
        {
            var quotient = BigInteger.DivRem(mantissa, 10, out var remainder);
            if (!remainder.IsZero)
                return;
            mantissa = quotient;
            scale--;
        }
    }

    internal static BigInteger ScaleMantissa(ClickHouseDecimal value, int scale)
    {
        if (scale == value.Scale)
            return value.Mantissa;
        if (scale < value.Scale)
            return value.Mantissa / BigInteger.Pow(10, value.Scale - scale);
        return value.Mantissa * BigInteger.Pow(10, scale - value.Scale);
    }

    // [DoesNotReturn]
    private static void ThrowDecimalOverflowException()
    {
        throw new OverflowException("Value cannot be represented as System.Decimal");
    }
}
