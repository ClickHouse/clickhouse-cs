using System;
using System.Globalization;
using ClickHouse.Driver.Types.Grammar;

namespace ClickHouse.Driver.Types;

internal class Decimal128Type : DecimalType
{
    public Decimal128Type()
    {
        Precision = 38;
    }

    public override int Size => 16;

    public override string Name => "Decimal128";

    public override ParameterizedType Parse(SyntaxTreeNode node, Func<SyntaxTreeNode, ClickHouseType> parseClickHouseTypeFunc, TypeSettings settings)
    {
        var scale = int.Parse(node.SingleChild.Value, CultureInfo.InvariantCulture);
        if (scale is < 0 or > 38)
            throw new FormatException($"Decimal type '{node}' has scale {scale} outside the supported range 0..38.");

        return new Decimal128Type
        {
            Scale = scale,
            UseBigDecimal = settings.useBigDecimal,
        };
    }

    public override string ToString() => $"{Name}({Scale})";
}
