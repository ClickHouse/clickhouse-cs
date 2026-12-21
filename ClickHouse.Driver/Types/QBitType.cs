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

    /// <summary>
    /// The optional third argument of <c>QBit(T, N, stride)</c>. Null means the canonical two-argument
    /// form <c>QBit(T, N)</c>, which the server also uses when <c>stride</c> equals <c>N</c>.
    /// </summary>
    public int? Stride { get; set; }

    private bool HasStride => Stride is int stride && stride != Dimension;

    public override Type FrameworkType => ElementType.FrameworkType.MakeArrayType();

    public override string Name => "QBit";

    public override ParameterizedType Parse(SyntaxTreeNode node, Func<SyntaxTreeNode, ClickHouseType> parseClickHouseTypeFunc, TypeSettings settings)
    {
        var elementType = parseClickHouseTypeFunc(node.ChildNodes[0]);
        var dimension = int.Parse(node.ChildNodes[1].Value, CultureInfo.InvariantCulture);
        int? stride = null;
        if (node.ChildNodes.Count >= 3)
        {
            var parsedStride = int.Parse(node.ChildNodes[2].Value, CultureInfo.InvariantCulture);
            // The server canonicalizes stride == dimension to the two-argument form.
            if (parsedStride != dimension)
                stride = parsedStride;
        }
        return new QBitType
        {
            ElementType = elementType,
            Dimension = dimension,
            Stride = stride,
        };
    }

    public override string ToString() =>
        HasStride ? $"{Name}({ElementType}, {Dimension}, {Stride.Value})" : $"{Name}({ElementType}, {Dimension})";

    internal override string CacheSignature =>
        ComposeCacheSignature(children => HasStride
            ? $"{Name}({children[0]}, {Dimension}, {Stride.Value})"
            : $"{Name}({children[0]}, {Dimension})", ElementType);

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
