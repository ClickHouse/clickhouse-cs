using ClickHouse.Driver.Formats;
using NodaTime;

namespace ClickHouse.Driver.Types;

/// <summary>
/// Implemented by the date/time types that decode an absolute instant, so a reader can obtain the instant a
/// value was stored as instead of re-deriving it from the decoded wall-clock value. A wall clock inside a DST
/// fall-back hour occurs at two offsets, so that derivation cannot preserve the instant.
/// The date-only types (<c>Date</c>, <c>Date32</c>) encode a day number rather than an instant, so they do
/// not implement this.
/// </summary>
/// <remarks>
/// The read returns the wire count, not the instant, so that a reader can keep the count of each row and
/// convert it only when the instant is asked for. Keeping an <see cref="Instant"/> per row instead costs every
/// row of every date/time column about 10 ns, also when nothing asks for the instant.
/// </remarks>
internal interface IInstantReader
{
    /// <summary>
    /// Reads one value, consuming exactly the bytes <see cref="ClickHouseType.Read(ExtendedBinaryReader)"/>
    /// would, and returns its wire count: seconds for <c>DateTime</c>, units of 10^-scale seconds for
    /// <c>DateTime64</c>, both since the Unix epoch.
    /// </summary>
    long ReadWireValue(ExtendedBinaryReader reader);

    /// <summary>Converts a wire count from <see cref="ReadWireValue"/> to the instant it encodes.</summary>
    Instant ToInstant(long wireValue);
}
