using System;
using System.Globalization;
using ClickHouse.Driver.Types.Grammar;

namespace ClickHouse.Driver.Types;

internal class Decimal256Type : DecimalType
{
    public Decimal256Type()
    {
        Precision = 76;
    }

    public override int Size => 32;

    public override string Name => "Decimal256";

    public override ParameterizedType Parse(SyntaxTreeNode node, Func<SyntaxTreeNode, ClickHouseType> parseClickHouseTypeFunc, TypeSettings settings)
    {
        var scale = int.Parse(node.SingleChild.Value, CultureInfo.InvariantCulture);
        if (scale is < 0 or > 76)
            throw new FormatException($"Decimal type '{node}' has scale {scale} outside the supported range 0..76.");

        return new Decimal256Type
        {
            Scale = scale,
            UseBigDecimal = settings.useBigDecimal,
        };
    }

    public override string ToString() => $"{Name}({Scale})";
}
