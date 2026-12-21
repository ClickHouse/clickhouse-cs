using System;
using System.Globalization;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Numerics;

namespace ClickHouse.Driver.Types;

internal class Float32Type : FloatType, ITypedReader<float>, ITypedWriter<float>
{
    public override Type FrameworkType => typeof(float);

    public override object Read(ExtendedBinaryReader reader) => ReadValue(reader);

    public float ReadValue(ExtendedBinaryReader reader) => reader.ReadSingle();

    public override string ToString() => "Float32";

    public override void Write(ExtendedBinaryWriter writer, object value) => WriteValue(
        writer,
        value is string text ? InvariantNumberText.ParseSingle(text) : Convert.ToSingle(value, CultureInfo.InvariantCulture));

    public void WriteValue(ExtendedBinaryWriter writer, float value) => writer.Write(value);
}
