using System.IO;
using System.Text;
using ClickHouse.Driver.Types;

namespace ClickHouse.Driver.Formats;

public class ExtendedBinaryWriter : BinaryWriter
{
    public ExtendedBinaryWriter(Stream stream)
        : base(stream, Encoding.UTF8, false) { }

    public ExtendedBinaryWriter(Stream stream, bool leaveOpen)
        : base(stream, Encoding.UTF8, leaveOpen) { }

    /// <summary>
    /// The stream this writer writes to, without the flush <see cref="BinaryWriter.BaseStream"/>
    /// performs in its getter.
    /// </summary>
    /// <remarks>
    /// Use this to copy a value's bytes straight into the output. This writer leaves nothing pending -
    /// each of its writes, string encoding included, reaches the stream within the call - so writing
    /// to the stream directly cannot reorder or lose anything. Flushing instead costs a compression
    /// block per value, which makes an insert scale with the value count rather than the byte count.
    /// </remarks>
    internal Stream RawStream => OutStream;

    // External tables opt in. Binary inserts keep their existing null conversions and Nothing no-ops.
    internal bool StrictValueValidation { get; init; }

    internal void WriteValue(ClickHouseType type, object value)
    {
        if (StrictValueValidation && value is null or System.DBNull)
            ValidateNull(type);

        type.Write(this, value);
    }

    private static void ValidateNull(ClickHouseType type)
    {
        if (TransparentWrapper.Unwrap(type) is not (NullableType or DynamicType or VariantType))
            throw new System.ArgumentException($"Cannot write null to {type}. Use a Nullable type for null values.");
    }

    public new void Write7BitEncodedInt(int i) => base.Write7BitEncodedInt(i);
}
