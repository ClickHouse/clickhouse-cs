using System;
using System.Globalization;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Numerics;

namespace ClickHouse.Driver.Types;

internal class Float64Type : FloatType, ITypedReader<double>, ITypedWriter<double>
{
    public override Type FrameworkType => typeof(double);

    public override object Read(ExtendedBinaryReader reader) => ReadValue(reader);

    public double ReadValue(ExtendedBinaryReader reader) => reader.ReadDouble();

    public override string ToString() => "Float64";

    public override void Write(ExtendedBinaryWriter writer, object value) => WriteValue(
        writer,
        value is string text ? InvariantNumberText.ParseDouble(text) : Convert.ToDouble(value, CultureInfo.InvariantCulture));

    public void WriteValue(ExtendedBinaryWriter writer, double value) => writer.Write(value);
}
