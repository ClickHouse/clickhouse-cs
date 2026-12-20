using System;
using System.Globalization;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Types.Grammar;
using NodaTime;

namespace ClickHouse.Driver.Types;

internal class DateTimeType : AbstractDateTimeType
{
    public override string Name => "DateTime";

    public override ParameterizedType Parse(SyntaxTreeNode node, Func<SyntaxTreeNode, ClickHouseType> parseClickHouseTypeFunc, TypeSettings settings)
    {
        // The server reads a bare DateTime with a leading integer argument as a precision, not a timezone:
        // DateTime(P[, tz]) is DateTime64(P[, tz]) for P > 0 and DateTime([tz]) for P = 0. Only the
        // "DateTime" name takes an aliased precision; DateTime32 keeps the timezone-only form.
        if (Name == "DateTime"
            && node.ChildNodes.Count > 0
            && int.TryParse(node.ChildNodes[0].Value, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var precision))
        {
            return ResolvePrecisionAlias(node, precision);
        }

        DateTimeZone timeZone = null;
        if (node.ChildNodes.Count > 0)
        {
            var timeZoneName = node.ChildNodes[0].Value.Trim('\'');
            timeZone = ResolveTimezone(timeZoneName);
        }

        return new DateTimeType { TimeZone = timeZone };
    }

    // DateTime(P) with P in 0..9. P = 0 is DateTime (whole seconds, optional timezone); P > 0 is DateTime64(P).
    private static ParameterizedType ResolvePrecisionAlias(SyntaxTreeNode node, int precision)
    {
        if (precision < 0 || precision > 9)
        {
            throw new FormatException($"DateTime precision {precision} is out of the supported range 0..9.");
        }

        DateTimeZone timeZone = null;
        if (node.ChildNodes.Count > 1)
        {
            var timeZoneName = node.ChildNodes[1].Value.Trim('\'');
            timeZone = ResolveTimezone(timeZoneName);
        }

        return precision == 0
            ? new DateTimeType { TimeZone = timeZone }
            : new DateTime64Type { Scale = precision, TimeZone = timeZone };
    }

    protected override DateTime ReadDateTime(ExtendedBinaryReader reader) => ToDateTime(ReadInstant(reader));

    protected override DateTimeOffset ReadDateTimeOffset(ExtendedBinaryReader reader) => ToDateTimeOffset(ReadInstant(reader));

    private static Instant ReadInstant(ExtendedBinaryReader reader) => Instant.FromUnixTimeSeconds(reader.ReadUInt32());

    protected override void WriteChecked<T>(ExtendedBinaryWriter writer, DateTimeOffset dto, T value)
    {
        var seconds = dto.ToUnixTimeSeconds();
        if (seconds < 0L || seconds > uint.MaxValue)
        {
            throw new ArgumentOutOfRangeException(
                nameof(value),
                value,
                $"Value is outside the supported range for ClickHouse {Name} (1970-01-01 00:00:00 UTC to 2106-02-07 06:28:15 UTC).");
        }

        writer.Write((uint)seconds);
    }
}
