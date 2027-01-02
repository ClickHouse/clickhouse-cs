using System;
using ClickHouse.Driver.Formats;

namespace ClickHouse.Driver.Types;

internal class NothingType : ClickHouseType
{
    public override Type FrameworkType => typeof(DBNull);

    public override object Read(ExtendedBinaryReader reader) => DBNull.Value;

    public override string ToString() => "Nothing";

    public override void Write(ExtendedBinaryWriter writer, object value)
    {
        if (writer.StrictValueValidation)
            throw new NotSupportedException("Nothing cannot represent a value. Use null for Nullable(Nothing) or an empty Array(Nothing).");
    }
}
