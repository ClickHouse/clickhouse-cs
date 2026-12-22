using System;
using System.Globalization;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Types.Grammar;

namespace ClickHouse.Driver.Types;

/// <summary>
/// Represents the ClickHouse QBit type: a quantized vector type for efficient storage.
/// On the wire, QBit is simply an Array of the underlying element type (Float32/Float64/BFloat16).
/// The bit-transpose optimization happens server-side for storage, not in the wire protocol.
/// </summary>
internal class QBitType : ParameterizedType
{
    // Delegate to ArrayType for wire format
    private ArrayType UnderlyingArrayType { get; init; }

    public ClickHouseType ElementType
    {
        get;
        init
        {
            field = value;
            UnderlyingArrayType = new ArrayType
            {
                UnderlyingType = value,
            };
        }
    }

    public int Dimension { get; set; }

    public int Stride { get; set; } = 0;

    public override Type FrameworkType => ElementType.FrameworkType.MakeArrayType();

    public override string Name => "QBit";

    public override ParameterizedType Parse(SyntaxTreeNode node, Func<SyntaxTreeNode, ClickHouseType> parseClickHouseTypeFunc, TypeSettings settings)
    {
        var elementType = parseClickHouseTypeFunc(node.ChildNodes[0]);
        var dimension = int.Parse(node.ChildNodes[1].Value, CultureInfo.InvariantCulture);
        var stride = node.ChildNodes.Count > 2
            ? int.Parse(node.ChildNodes[2].Value, CultureInfo.InvariantCulture)
            : 0;
        return new QBitType
        {
            ElementType = elementType,
            Dimension = dimension,
            Stride = stride,
        };
    }

    public override string ToString()
    {
        if (Stride > 0 && Stride != Dimension)
            return $"{Name}({ElementType}, {Dimension}, {Stride})";
        return $"{Name}({ElementType}, {Dimension})";
    }

    internal override string CacheSignature =>
        Stride > 0 && Stride != Dimension
            ? ComposeCacheSignature(children => $"{Name}({children[0]}, {Dimension}, {Stride})", ElementType)
            : ComposeCacheSignature(children => $"{Name}({children[0]}, {Dimension})", ElementType);

    public override object Read(ExtendedBinaryReader reader)
    {
        // QBit wire format is Array(UnderlyingType)
        var length = reader.Read7BitEncodedInt();
        var data = Array.CreateInstance(ElementType.FrameworkType, Dimension);
        for (var i = 0; i < length; i++)
        {
            var value = ElementType.Read(reader);
            data.SetValue(ClearDBNull(value), i);
        }

        return data;
    }

    public override void Write(ExtendedBinaryWriter writer, object value)
    {
        // QBit wire format is just Array(ElementType)
        UnderlyingArrayType.Write(writer, value);
    }
}
