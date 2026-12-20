using System;
using System.Globalization;
using ClickHouse.Driver.Types.Grammar;

namespace ClickHouse.Driver.Types;

internal class Decimal64Type : DecimalType
{
    public Decimal64Type()
    {
        Precision = 18;
    }

    public override int Size => 8;

    public override string Name => "Decimal64";

    public override ParameterizedType Parse(SyntaxTreeNode node, Func<SyntaxTreeNode, ClickHouseType> parseClickHouseTypeFunc, TypeSettings settings)
    {
        var scale = int.Parse(node.SingleChild.Value, CultureInfo.InvariantCulture);
        if (scale is < 0 or > 18)
            throw new FormatException($"Decimal type '{node}' has scale {scale} outside the supported range 0..18.");

        return new Decimal64Type
        {
            Scale = scale,
            UseBigDecimal = settings.useBigDecimal,
        };
    }

    public override string ToString() => $"{Name}({Scale})";
}
