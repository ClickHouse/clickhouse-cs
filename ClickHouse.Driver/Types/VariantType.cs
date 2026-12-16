using System;
using System.Collections.Generic;
using System.Linq;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Types.Grammar;

namespace ClickHouse.Driver.Types;

internal class VariantType : ParameterizedType
{
    // For 2 types, linear scan beats dictionary lookup. For 3 or more, use the HashMap.
    private const int MinTypesForMap = 3;

    private ClickHouseType[] underlyingTypes;

    // Maps a value's runtime type to the underlying variant candidates that share that FrameworkType,
    // in ascending index order. Lets GetMatchingType do an O(1) hash lookup instead of an O(n) scan.
    // Null for small variants (see MinTypesForMap) — GetMatchingType then uses the linear scan.
    private Dictionary<Type, (int Index, ClickHouseType Type)[]> writeLookup;

    public ClickHouseType[] UnderlyingTypes
    {
        get => underlyingTypes;
        internal set
        {
            underlyingTypes = value;
            writeLookup = BuildWriteLookup(value);
        }
    }

    public override Type FrameworkType => typeof(object);

    public override string Name => "Variant";

    public override ParameterizedType Parse(SyntaxTreeNode node, Func<SyntaxTreeNode, ClickHouseType> parseClickHouseTypeFunc, TypeSettings settings)
    {
        return new VariantType
        {
            UnderlyingTypes = node.ChildNodes.Select(parseClickHouseTypeFunc).ToArray(),
        };
    }

    public override string ToString() => $"{Name}({string.Join(",", UnderlyingTypes.Select(t => t.ToString()))})";

    internal override string CacheSignature =>
        ComposeCacheSignature(children => $"{Name}({string.Join(",", children)})", UnderlyingTypes);

    public override object Read(ExtendedBinaryReader reader)
    {
        var typeIndex = reader.ReadByte();
        if (typeIndex == 0xFF)
            return DBNull.Value;

        var type = UnderlyingTypes[typeIndex];

        return type.Read(reader);
    }

    public (int, ClickHouseType) GetMatchingType(object value)
    {
        // Fast path: a ClickHouseType usually accepts only values whose runtime type equals its
        // FrameworkType (the IPv4/IPv6 pair shares FrameworkType=IPAddress and is disambiguated
        // within its bucket), so such a candidate lives in the bucket keyed by value.GetType(). The
        // bucket is ordered by index, so the first match is the same one the linear scan would
        // return. A candidate accepting a wider set of runtime types (MapType accepts both map
        // representations) is simply missed here and found by the scan below.
        if (value != null && writeLookup != null && writeLookup.TryGetValue(value.GetType(), out var candidates))
        {
            foreach (var (index, type) in candidates)
            {
                if (type.CanWrite(value))
                {
                    return (index, type);
                }
            }
        }

        // Small variants skip the lookup (writeLookup is null), so look for a member of the value's own
        // FrameworkType first, as the lookup does. Otherwise a member whose CanWrite also accepts another
        // representation (String takes byte[]) would win over Array(UInt8) only in a small variant.
        if (value != null && writeLookup == null)
        {
            var valueType = value.GetType();
            for (int i = 0; i < UnderlyingTypes.Length; i++)
            {
                if (UnderlyingTypes[i].FrameworkType == valueType && UnderlyingTypes[i].CanWrite(value))
                {
                    return (i, UnderlyingTypes[i]);
                }
            }
        }

        // The fallback for any type whose CanWrite accepts a value whose runtime type differs from its
        // FrameworkType.
        for (int i = 0; i < UnderlyingTypes.Length; i++)
        {
            if (UnderlyingTypes[i].CanWrite(value))
            {
                return (i, UnderlyingTypes[i]);
            }
        }
        throw new ArgumentException("Could not find matching type for variant", nameof(value));
    }

    private static Dictionary<Type, (int Index, ClickHouseType Type)[]> BuildWriteLookup(ClickHouseType[] types)
    {
        if (types is null || types.Length < MinTypesForMap)
        {
            return null;
        }

        var buckets = new Dictionary<Type, List<(int, ClickHouseType)>>();
        for (int i = 0; i < types.Length; i++)
        {
            var key = types[i].FrameworkType;
            if (key is null)
            {
                continue;
            }

            if (!buckets.TryGetValue(key, out var list))
            {
                list = new List<(int, ClickHouseType)>();
                buckets[key] = list;
            }

            list.Add((i, types[i]));
        }

        return buckets.ToDictionary(kv => kv.Key, kv => kv.Value.ToArray());
    }

    public override void Write(ExtendedBinaryWriter writer, object value)
    {
        if (value is null or DBNull)
        {
            writer.Write((byte)0xFF);
            return;
        }

        var (index, type) = GetMatchingType(value);
        writer.Write((byte)index);
        type.Write(writer, value);
    }
}
