using System;
using System.Globalization;
using ClickHouse.Driver.Types.Grammar;

namespace ClickHouse.Driver.Types;

internal class Decimal32Type : DecimalType
{
    public Decimal32Type()
    {
        Precision = 9;
    }

    public override string Name => "Decimal32";

    public override int Size => 4;

    public override ParameterizedType Parse(SyntaxTreeNode node, Func<SyntaxTreeNode, ClickHouseType> parseClickHouseTypeFunc, TypeSettings settings)
    {
        var scale = int.Parse(node.SingleChild.Value, CultureInfo.InvariantCulture);
        if (scale is < 0 or > 9)
            throw new FormatException($"Decimal type '{node}' has scale {scale} outside the supported range 0..9.");

        return new Decimal32Type
        {
            Scale = scale,
            UseBigDecimal = settings.useBigDecimal,
        };
    }

    public override string ToString() => $"{Name}({Scale})";
}
