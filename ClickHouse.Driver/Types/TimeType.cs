using System;
using System.Globalization;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Types.Grammar;

namespace ClickHouse.Driver.Types;

/// <summary>
/// Represents the ClickHouse Time data type.
/// Time stores a time value with hour, minute, and second components,
/// independent of any calendar date. Internally stored as a signed 32-bit integer
/// representing seconds, with a range of [-999:59:59, 999:59:59].
/// <para>
/// Converted to a <see cref="TimeSpan">TimeSpan</see> type. Note that the ClickHouse Time type has lower precision than TimeSpan.
/// </para>
/// <para>
/// At the moment, the option enable_time_time64_type must be set to 1 to use Time or Time64.
/// </para>
/// </summary>
internal class TimeType : ParameterizedType, ITypedWriter<TimeSpan>, ITypedReader<TimeSpan>
{
    // Range: [-999:59:59, 999:59:59] in seconds
    internal const int MinSeconds = -3599999; // -999:59:59
    internal const int MaxSeconds = 3599999;  // 999:59:59

    public override string Name => "Time";

    // The server reads Time(P) as Time64(P) for P > 0 and as Time for P = 0.
    public override ParameterizedType Parse(SyntaxTreeNode node, Func<SyntaxTreeNode, ClickHouseType> parseClickHouseTypeFunc, TypeSettings settings)
    {
        var precision = int.Parse(node.ChildNodes[0].Value, CultureInfo.InvariantCulture);
        if (precision < 0 || precision > 9)
        {
            throw new FormatException($"Time precision {precision} is out of the supported range 0..9.");
        }

        return precision == 0 ? new TimeType() : new Time64Type { Scale = precision };
    }

    public override Type FrameworkType => typeof(TimeSpan);

    public override string ToString() => "Time";

    public override object Read(ExtendedBinaryReader reader) => ReadValue(reader);

    public TimeSpan ReadValue(ExtendedBinaryReader reader)
    {
        var seconds = reader.ReadInt32();
        return TimeSpan.FromSeconds(seconds);
    }

    public override void Write(ExtendedBinaryWriter writer, object value) => WriteSeconds(writer, CoerceToSeconds(value));

    // Mirrors the TimeSpan branch of CoerceToSeconds, then the shared clamp-and-write core.
    public void WriteValue(ExtendedBinaryWriter writer, TimeSpan value) => WriteSeconds(writer, (int)Math.Round(value.TotalSeconds));

    private static void WriteSeconds(ExtendedBinaryWriter writer, int seconds)
    {
        // Apply saturation to the valid range
        seconds = Math.Max(MinSeconds, Math.Min(MaxSeconds, seconds));

        writer.Write(seconds);
    }

    private static int CoerceToSeconds(object value)
    {
        return value switch
        {
            TimeSpan ts => (int)Math.Round(ts.TotalSeconds),
            TimeOnly to => (int)Math.Round(to.ToTimeSpan().TotalSeconds),
            int i => i,
            _ => throw new NotSupportedException($"Cannot convert {value?.GetType().Name ?? "null"} to Time")
        };
    }

    /// <summary>
    /// Formats a TimeSpan as a time string in the format [-]HHH:MM:SS
    /// </summary>
    public static string FormatTimeString(TimeSpan timeSpan)
    {
        return FormatTimeString((int)Math.Round(timeSpan.TotalSeconds));
    }

    /// <summary>
    /// Formats seconds as a time string in the format [-]HHH:MM:SS
    /// </summary>
    public static string FormatTimeString(int totalSeconds)
    {
        var isNegative = totalSeconds < 0;
        var absSeconds = Math.Abs(totalSeconds);

        var hours = absSeconds / 3600;
        var minutes = (absSeconds % 3600) / 60;
        var seconds = absSeconds % 60;

        return isNegative
            ? $"-{hours}:{minutes:D2}:{seconds:D2}"
            : $"{hours}:{minutes:D2}:{seconds:D2}";
    }
}
