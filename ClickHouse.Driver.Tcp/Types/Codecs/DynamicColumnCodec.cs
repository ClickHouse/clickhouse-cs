using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using ClickHouse.Driver.Tcp.Protocol;
using ClickHouse.Driver.Tcp.Types;

namespace ClickHouse.Driver.Tcp.Types.Codecs;

/// <summary>
/// A codec for the ClickHouse <c>Dynamic</c> column — a column whose per-row value type is discovered at runtime.
/// Unlike <c>Variant</c>, the set of types is not in the type string; it is carried on the wire, in the column's
/// state prefix, and recomputed per block from the data. Only the flattened serialization (version 3) is read or
/// written; it is selected by the query setting
/// <c>output_format_native_use_flattened_dynamic_and_json_serialization = 1</c>, and any other version is
/// rejected as a protocol error.
///
/// <para>
/// The wire layout per non-empty block is: a <c>UInt64</c> version (3), a <c>VarUInt</c> type count, that many
/// type-name strings, each runtime type's own state prefix (empty for leaf types), one discriminator per row
/// (whose width grows with the type count; NULL is the discriminator value equal to the type count), then one
/// dense run per type in wire order holding the values of the rows that selected it. The version and type list
/// are the <em>state prefix</em>; the discriminators and runs are the <em>body</em> — so under an element-
/// flattening composite (<c>Array(Dynamic)</c>) the type list precedes the composite's own framing.
/// </para>
/// </summary>
internal sealed class DynamicColumnCodec : IColumnCodec
{
    /// <summary>
    /// The serialization version that heads a <c>Dynamic</c> column's state prefix in the flattened layout — the
    /// only layout this client reads or writes. It is selected by the query setting
    /// <c>output_format_native_use_flattened_dynamic_and_json_serialization = 1</c>; the non-flat versions
    /// (1, 2, 4) carry an internal/on-disk representation this client rejects.
    /// </summary>
    private const ulong FlattenedVersion = 3;

    /// <summary>
    /// A defensive ceiling on the runtime type count read from the wire, so a corrupt length prefix cannot drive
    /// an unbounded allocation. Far larger than any real <c>Dynamic</c> type set.
    /// </summary>
    private const int MaxTypes = 1_000_000;

    // Builds a flat typed column from boxed values, one cached delegate per element type — the ergonomic write
    // path's per-runtime-type projection, mirroring the variant codec's.
    private static readonly ConcurrentDictionary<Type, Func<string, string, object[], int, IColumn>> FlatBuilders = new();

    private readonly ColumnCodecRegistry registry;
    private readonly ResolveContext context;

    // The runtime type list read by ReadStatePrefixAsync and consumed by the immediately following
    // ReadColumnAsync. A codec instance serves one column of one block (the registry builds a fresh one per
    // resolve), and reads on a connection are sequential, so carrying this between the two phases is safe.
    private string[] prefixTypeNames;
    private IColumnCodec[] prefixChildren;

    private DynamicColumnCodec(string typeName, ColumnCodecRegistry registry, in ResolveContext context)
    {
        TypeName = typeName;
        this.registry = registry;
        this.context = context;
    }

    /// <inheritdoc/>
    public string TypeName { get; }

    /// <inheritdoc/>
    public Type ElementType => typeof(object);

    // A Dynamic is never nested inside Nullable (the server rejects Nullable(Dynamic); NULL rides the
    // discriminator), so this placeholder is a formality the interface requires and is never written.
    /// <inheritdoc/>
    public object NullPlaceholder => null;

    /// <summary>Builds a <c>Dynamic</c> codec.</summary>
    /// <param name="node">The parsed <c>Dynamic</c> node; an optional <c>max_types=N</c> argument bounds the server's tracked type set but does not affect the wire.</param>
    /// <param name="context">The resolution context, captured so runtime child types (e.g. a timezone-bearing <c>DateTime</c>) resolve consistently.</param>
    /// <param name="registry">The registry used to resolve runtime child codecs lazily from the wire/inferred type names.</param>
    /// <returns>The codec.</returns>
    /// <exception cref="FormatException">The node carries an argument that is not the <c>max_types=N</c> form.</exception>
    public static DynamicColumnCodec Create(TypeNode node, in ResolveContext context, ColumnCodecRegistry registry)
    {
        // max_types only bounds the server's tracked type set; it does not change the flattened wire layout, so it
        // is validated for a clear error but otherwise carried only in the type name (node.ToString()).
        foreach (TypeNode argument in node.Arguments)
        {
            if (!TryParseMaxTypes(argument.Name, out _))
            {
                throw new FormatException(
                    $"Dynamic type '{node}' has unsupported argument '{argument.Name}'; only 'max_types=N' is recognized.");
            }
        }

        return new DynamicColumnCodec(node.ToString(), registry, in context);
    }

    // Runtime types that carry an AggregateFunction state are deferred to a placeholder: a type that is merely
    // listed (count 0) must not fail the block, and a non-empty run fails with the owning column name. Only types
    // whose state prefix consumes no bytes on the wire may be deferred — AggregateFunction itself, or one wrapped
    // solely in containers that only delegate their state prefix (Array/Tuple/Map/Nested/Nullable). Containers that
    // read their own bytes (Variant, LowCardinality, JSON) or anything whose prefix cannot be confirmed (unknown
    // types) are never deferred: they keep the prefix-period ClickHouseTcpProtocolException so bytes never drift.
    private IColumnCodec ResolveRuntimeCodec(string name)
    {
        TypeNode node;
        try
        {
            node = TypeParser.Parse(name);
        }
        catch (FormatException)
        {
            throw;
        }

        if (!ContainsAggregateFunctionNode(node) || !IsPrefixFree(node, registry))
        {
            return registry.Resolve(name, in context);
        }

        return new DeferredAggregateFunctionCodec(name);
    }

    // Whether the type tree contains a node whose base name is exactly "AggregateFunction" (not "SimpleAggregateFunction").
    private static bool ContainsAggregateFunctionNode(TypeNode node)
    {
        if (node.Name == "AggregateFunction")
        {
            return true;
        }

        // Tuple/Nested elements may arrive as a single node whose Name glues the element name to the base type
        // name (e.g. "state AggregateFunction"); split them with NamedElementParser to reach the real type.
        if (node.Name is "Tuple" or "Nested")
        {
            foreach ((string _, TypeNode type) in NamedElementParser.Split(node))
            {
                if (ContainsAggregateFunctionNode(type))
                {
                    return true;
                }
            }

            return false;
        }

        foreach (TypeNode argument in node.Arguments)
        {
            if (ContainsAggregateFunctionNode(argument))
            {
                return true;
            }
        }

        return false;
    }

    // Whether the type tree reads no state-prefix bytes on its own: AggregateFunction (deferred, reads nothing) or
    // a container that only delegates to its children, all of which are themselves prefix-free. Containers that
    // read their own bytes, and unknown (unregistered) types whose prefix cannot be confirmed, are not prefix-free.
    private static bool IsPrefixFree(TypeNode node, ColumnCodecRegistry registry)
    {
        if (node.Name == "AggregateFunction")
        {
            return true;
        }

        if (node.Name is "Tuple" or "Nested")
        {
            // Named elements glue the element name to the base type name (e.g. "state AggregateFunction"); split
            // them with NamedElementParser so the real type (and its prefix cost) is evaluated.
            foreach ((string _, TypeNode type) in NamedElementParser.Split(node))
            {
                if (!IsPrefixFree(type, registry))
                {
                    return false;
                }
            }

            return true;
        }

        if (node.Name is "Array" or "Map" or "Nullable")
        {
            foreach (TypeNode argument in node.Arguments)
            {
                if (!IsPrefixFree(argument, registry))
                {
                    return false;
                }
            }

            return true;
        }

        // Containers that consume their own state-prefix bytes: never deferrable.
        if (node.Name is "Variant" or "LowCardinality" or "JSON")
        {
            return false;
        }

        // Types whose own prefix is non-empty (or unknown): never deferrable.
        if (node.Name is "Dynamic" or "Geometry")
        {
            return false;
        }

        if (node.Name == "SimpleAggregateFunction")
        {
            // Matches AggregateFunctionColumnCodecs.CreateSimple: exactly two arguments, the second is the value type.
            if (node.Arguments.Count != 2)
            {
                throw new FormatException(
                    $"SimpleAggregateFunction type '{node}' must have a function name and exactly one inner type argument.");
            }

            return IsPrefixFree(node.Arguments[1], registry);
        }

        // Leaf or unknown type: a registered leaf has no state prefix (default no-op); an unregistered type cannot
        // be confirmed prefix-free, so it disqualifies the whole tree from deferral.
        return registry.KnowsTypeName(node.Name);
    }

    /// <inheritdoc/>
    public async ValueTask ReadStatePrefixAsync(ClickHouseBinaryReader reader, CancellationToken cancellationToken)
    {
        ulong version = await reader.ReadUInt64Async(cancellationToken).ConfigureAwait(false);
        if (version != FlattenedVersion)
        {
            throw new ClickHouseTcpProtocolException(
                $"Dynamic column '{TypeName}' uses serialization version {version}; this client supports only the flattened version {FlattenedVersion}. " +
                "Enable it with the query setting output_format_native_use_flattened_dynamic_and_json_serialization=1.");
        }

        ulong rawTypeCount = await reader.ReadVarUIntAsync(cancellationToken).ConfigureAwait(false);
        if (rawTypeCount > MaxTypes)
        {
            throw new ClickHouseTcpProtocolException(
                $"Dynamic column '{TypeName}' declares {rawTypeCount} runtime types, exceeding the supported maximum of {MaxTypes} (corrupt stream).");
        }

        int typeCount = (int)rawTypeCount;
        var names = new string[typeCount];
        var children = new IColumnCodec[typeCount];
        for (int i = 0; i < typeCount; i++)
        {
            names[i] = await reader.ReadStringAsync(cancellationToken).ConfigureAwait(false);

            // The runtime type names come off the wire, so one this client cannot resolve is a disagreement
            // with the server, not a caller error. Types carrying an AggregateFunction state (possibly nested in
            // a composite) are deferred instead of failing the prefix.
            try
            {
                children[i] = ResolveRuntimeCodec(names[i]);
            }
            catch (Exception e) when (e is FormatException or NotSupportedException)
            {
                throw new ClickHouseTcpProtocolException(
                    $"Dynamic column '{TypeName}' carries runtime type '{names[i]}', which this client cannot read: {e.Message}", e);
            }
        }

        // Each runtime type contributes its own state prefix after the type-name list; a leaf type's is empty, a
        // stateful runtime type (e.g. LowCardinality) reads its version marker here.
        for (int i = 0; i < typeCount; i++)
        {
            await children[i].ReadStatePrefixAsync(reader, cancellationToken).ConfigureAwait(false);
        }

        prefixTypeNames = names;
        prefixChildren = children;
    }

    /// <inheritdoc/>
    public async ValueTask<IColumn> ReadColumnAsync(ClickHouseBinaryReader reader, string columnName, string columnType, int rowCount, CancellationToken cancellationToken)
    {
        if (rowCount == 0)
        {
            // A zero-row Dynamic has no discriminators or runtime-type runs.
            return new DynamicColumn(columnName, columnType, Array.Empty<string>(), Array.Empty<int>(), Array.Empty<IColumn>(), 0, pooledDiscriminators: false, ownsColumns: true);
        }

        string[] names = prefixTypeNames;
        IColumnCodec[] children = prefixChildren;
        prefixTypeNames = null;
        prefixChildren = null;
        if (names is null || children is null)
        {
            throw new ClickHouseTcpProtocolException(
                $"Dynamic column '{columnName}' ({columnType}) has {rowCount} row(s) but its state prefix was not read.");
        }

        int typeCount = children.Length;
        int width = DiscriminatorWidth(typeCount);
        int[] discriminators = ArrayPool<int>.Shared.Rent(rowCount);
        var typeColumns = new IColumn[typeCount];
        int read = 0;
        try
        {
            await ReadDiscriminatorsAsync(reader, discriminators.AsMemory(0, rowCount), width, cancellationToken).ConfigureAwait(false);

            var counts = new int[typeCount];
            for (int row = 0; row < rowCount; row++)
            {
                int d = discriminators[row];
                if (d == typeCount)
                {
                    continue; // NULL: consumes no value from any run.
                }

                if ((uint)d > (uint)typeCount)
                {
                    throw new ClickHouseTcpProtocolException(
                        $"Dynamic column '{columnName}' ({columnType}) has discriminator {d} at row {row}, but the block declares only {typeCount} runtime type(s).");
                }

                counts[d]++;
            }

            for (int i = 0; i < typeCount; i++)
            {
                try
                {
                    typeColumns[i] = await children[i].ReadColumnAsync(reader, columnName, names[i], counts[i], cancellationToken).ConfigureAwait(false);
                }
                catch (NotSupportedException e) when (children[i] is DeferredAggregateFunctionCodec)
                {
                    throw new ClickHouseTcpProtocolException(
                        $"Dynamic column '{columnName}' ({columnType}) carries runtime type '{names[i]}', which this client cannot read: {e.Message}", e);
                }

                read = i + 1;
            }

            return new DynamicColumn(columnName, columnType, names, discriminators, typeColumns, rowCount, pooledDiscriminators: true, ownsColumns: true);
        }
        catch
        {
            ArrayPool<int>.Shared.Return(discriminators);
            for (int i = 0; i < read; i++)
            {
                typeColumns[i].Dispose();
            }

            throw;
        }
    }

    /// <inheritdoc/>
    // The dense DynamicColumn is the zero-copy source; a flat IColumn<object> is scattered by each value's
    // inferred type. A value whose CLR type has no inferred ClickHouse type throws at write time (inference
    // cannot be pre-validated here, since the type set is data-derived).
    //
    // The dense test is the concrete DynamicColumn, not the public IDynamicColumn: the dense planner trusts
    // invariants only that class's constructor establishes — the type-name list matches the child-column count, and
    // every discriminator is a valid type index or the NULL marker. Matching on the public interface would let a
    // caller-supplied implementation reach the planner unchecked. Anything else writable arrives as IColumn<object>
    // and takes the scattered path, which infers and validates per value.
    public bool CanWrite(IColumn column) => column is DynamicColumn or IColumn<object>;

    /// <inheritdoc/>
    public IColumnWriteState BeginWrite(IColumn column, int start, int length) => BuildState(column, start, length);

    /// <inheritdoc/>
    // The state-free path recomputes the write plan for the prefix; the type list it derives is a deterministic
    // function of the data, so it matches the body's plan. The block layer avoids the recompute by threading the
    // BeginWrite state through the state-aware overloads below.
    public void WriteStatePrefix(ClickHouseBinaryWriter writer, IColumn column, int start, int length)
    {
        using DynamicWriteState state = BuildState(column, start, length);
        WriteStatePrefixCore(writer, state);
    }

    /// <inheritdoc/>
    public void WriteStatePrefix(ClickHouseBinaryWriter writer, IColumn column, int start, int length, IColumnWriteState state)
    {
        WriteStatePrefixCore(writer, state.Expect<DynamicWriteState>(TypeName));
    }

    /// <inheritdoc/>
    public void WriteColumn(ClickHouseBinaryWriter writer, IColumn column, int start, int length)
    {
        using DynamicWriteState state = BuildState(column, start, length);
        WriteBodyCore(writer, state);
    }

    /// <inheritdoc/>
    public void WriteColumn(ClickHouseBinaryWriter writer, IColumn column, int start, int length, IColumnWriteState state)
    {
        WriteBodyCore(writer, state.Expect<DynamicWriteState>(TypeName));
    }

    // Writes the state prefix from a computed write plan: version, the runtime type list, then each type's own
    // prefix (empty for a leaf type).
    private static void WriteStatePrefixCore(ClickHouseBinaryWriter writer, DynamicWriteState state)
    {
        writer.WriteUInt64(FlattenedVersion);
        writer.WriteVarUInt((ulong)state.TypeNames.Length);
        foreach (string name in state.TypeNames)
        {
            writer.WriteString(name);
        }

        for (int i = 0; i < state.Children.Length; i++)
        {
            state.Children[i].WriteStatePrefix(writer, state.ChildColumns[i], state.ChildStart[i], state.ChildLength[i], state.ChildStates[i]);
        }
    }

    // Writes the body from a computed write plan: the discriminators, then each type's dense run in wire order.
    private static void WriteBodyCore(ClickHouseBinaryWriter writer, DynamicWriteState state)
    {
        WriteDiscriminators(writer, state.Discriminators.AsSpan(0, state.Length), state.Width);
        for (int i = 0; i < state.Children.Length; i++)
        {
            state.Children[i].WriteColumn(writer, state.ChildColumns[i], state.ChildStart[i], state.ChildLength[i], state.ChildStates[i]);
        }
    }

    /// <summary>
    /// The discriminator width for <paramref name="typeCount"/> runtime types: the smallest unsigned integer that
    /// indexes the types plus the NULL slot (NULL is the value <paramref name="typeCount"/>). One byte up to 255
    /// types, then 2, then 4 — a count is capped at <see cref="MaxTypes"/> and held in an <see cref="int"/>, so it
    /// never needs the wire format's 8-byte width.
    /// </summary>
    /// <param name="typeCount">The number of runtime types.</param>
    /// <returns>The discriminator width in bytes (1, 2, or 4).</returns>
    internal static int DiscriminatorWidth(int typeCount)
        => typeCount <= byte.MaxValue ? 1
            : typeCount <= ushort.MaxValue ? 2
            : 4;

    private static void WriteDiscriminators(ClickHouseBinaryWriter writer, ReadOnlySpan<int> discriminators, int width)
    {
        switch (width)
        {
            case 1:
                foreach (int d in discriminators)
                {
                    writer.WriteByte((byte)d);
                }

                break;
            case 2:
                foreach (int d in discriminators)
                {
                    writer.WriteUInt16((ushort)d);
                }

                break;
            default:
                foreach (int d in discriminators)
                {
                    writer.WriteUInt32((uint)d);
                }

                break;
        }
    }

    // Computes the shared write plan for rows [start, start + length): the runtime type list, the per-row
    // discriminators, and the per-type child column each type's run is written from.
    private DynamicWriteState BuildState(IColumn column, int start, int length)
        => column is DynamicColumn dense ? BuildDenseState(dense, start, length) : BuildScatteredState(column, start, length);

    // The dense path: the type list, discriminators, and per-type child columns already exist. Copy the slice's
    // discriminators and, per type, find its child-column run within the slice (the count before and within it,
    // from the precomputed local indices — the same slicing the variant codec does).
    private DynamicWriteState BuildDenseState(DynamicColumn dense, int start, int length)
    {
        int typeCount = dense.TypeCount;
        var names = new string[typeCount];
        var children = new IColumnCodec[typeCount];
        for (int i = 0; i < typeCount; i++)
        {
            names[i] = dense.TypeNames[i];
            children[i] = registry.Resolve(names[i], in context);
        }

        // Child values are in row order, so a type's in-slice rows make one run. The local index of the first
        // in-slice row of a type is that type's count before the slice — where its run starts — and the loop
        // counts the run length. A NULL row fills no child slot.
        ReadOnlySpan<int> discriminators = dense.Discriminators;
        ReadOnlySpan<int> localIndices = dense.LocalIndices;
        var before = new int[typeCount];
        var within = new int[typeCount];
        for (int i = start; i < start + length; i++)
        {
            int d = discriminators[i];
            if (d == typeCount)
            {
                continue; // NULL
            }

            if (within[d] == 0)
            {
                before[d] = localIndices[i];
            }

            within[d]++;
        }

        // Rent only once the fallible indexing above is done. This loop and the per-type walk both index by
        // discriminator, so renting first would leak the buffer if either ever faulted — nothing between the rent
        // and the try below would return it.
        int[] slice = ArrayPool<int>.Shared.Rent(length);
        for (int i = 0; i < length; i++)
        {
            slice[i] = discriminators[start + i];
        }

        var childColumns = new IColumn[typeCount];
        var childStates = new IColumnWriteState[typeCount];
        int statesBuilt = 0;
        try
        {
            for (int i = 0; i < typeCount; i++)
            {
                childColumns[i] = dense.GetTypeColumn(i);
                childStates[i] = children[i].BeginWrite(childColumns[i], before[i], within[i]);
                statesBuilt = i + 1;
            }
        }
        catch
        {
            // A child BeginWrite throwing mid-loop would otherwise leak the rented slice and the states already
            // built (each may hold its own rented buffers).
            ArrayPool<int>.Shared.Return(slice);
            for (int i = 0; i < statesBuilt; i++)
            {
                childStates[i]?.Dispose();
            }

            throw;
        }

        return new DynamicWriteState
        {
            TypeNames = names,
            Children = children,
            ChildColumns = childColumns,
            ChildStart = before,
            ChildLength = within,
            ChildStates = childStates,
            Discriminators = slice,
            Length = length,
            Width = DiscriminatorWidth(typeCount),
        };
    }

    // The ergonomic path: infer each value's type, build the deterministic (name-sorted) type list, then scatter
    // the values into per-type buckets and project each into a typed child column.
    private DynamicWriteState BuildScatteredState(IColumn column, int start, int length)
    {
        string[] rowTypes = ArrayPool<string>.Shared.Rent(length);

        // The value coerced to its inferred codec's element type (e.g. a DateTimeOffset becomes the raw Int64
        // nanosecond count DateTime64(9) writes), so the per-type bucket holds what that codec writes.
        object[] rowValues = ArrayPool<object>.Shared.Rent(length);
        try
        {
            var distinct = new SortedSet<string>(StringComparer.Ordinal);
            for (int row = 0; row < length; row++)
            {
                object value = column.GetValue(start + row);
                if (value is null)
                {
                    rowTypes[row] = null;
                    continue;
                }

                (string typeName, object canonical) = DynamicTypeInference.Infer(value);
                rowTypes[row] = typeName;
                rowValues[row] = canonical;
                distinct.Add(typeName);
            }

            int typeCount = distinct.Count;
            var names = new string[typeCount];
            distinct.CopyTo(names);
            var typeIndex = new Dictionary<string, int>(typeCount, StringComparer.Ordinal);
            var children = new IColumnCodec[typeCount];
            for (int i = 0; i < typeCount; i++)
            {
                typeIndex[names[i]] = i;
                children[i] = registry.Resolve(names[i], in context);
            }

            var counts = new int[typeCount];
            for (int row = 0; row < length; row++)
            {
                if (rowTypes[row] is string t)
                {
                    counts[typeIndex[t]]++;
                }
            }

            int[] discriminators = ArrayPool<int>.Shared.Rent(length);
            var buckets = new object[typeCount][];
            var filled = new int[typeCount];
            for (int i = 0; i < typeCount; i++)
            {
                buckets[i] = ArrayPool<object>.Shared.Rent(counts[i]);
            }

            // Declared before the try so the catch can dispose the child states already built (each may hold its
            // own rented buffers) and return the discriminators buffer if a child BeginWrite throws mid-loop.
            var childStates = new IColumnWriteState[typeCount];
            int statesBuilt = 0;
            try
            {
                for (int row = 0; row < length; row++)
                {
                    string t = rowTypes[row];
                    if (t is null)
                    {
                        discriminators[row] = typeCount; // NULL
                        continue;
                    }

                    int d = typeIndex[t];
                    discriminators[row] = d;
                    buckets[d][filled[d]++] = rowValues[row];
                }

                var childColumns = new IColumn[typeCount];
                var childStart = new int[typeCount];
                var childLength = new int[typeCount];
                for (int i = 0; i < typeCount; i++)
                {
                    childLength[i] = filled[i];

                    // Build each per-type bucket's typed column; the child codec's WriteColumn writes it
                    // ergonomically, so no separate densify step is needed here.
                    IColumn built = FlatBuilderFor(children[i].ElementType)(column.Name, children[i].TypeName, buckets[i], filled[i]);
                    childColumns[i] = built;
                    childStates[i] = children[i].BeginWrite(childColumns[i], 0, filled[i]);
                    statesBuilt = i + 1;
                }

                return new DynamicWriteState
                {
                    TypeNames = names,
                    Children = children,
                    ChildColumns = childColumns,
                    ChildStart = childStart,
                    ChildLength = childLength,
                    ChildStates = childStates,
                    Discriminators = discriminators,
                    Length = length,
                    Width = DiscriminatorWidth(typeCount),
                };
            }
            catch
            {
                ArrayPool<int>.Shared.Return(discriminators);
                for (int i = 0; i < statesBuilt; i++)
                {
                    childStates[i]?.Dispose();
                }

                throw;
            }
            finally
            {
                for (int i = 0; i < buckets.Length; i++)
                {
                    ArrayPool<object>.Shared.Return(buckets[i], clearArray: true);
                }
            }
        }
        finally
        {
            ArrayPool<string>.Shared.Return(rowTypes, clearArray: true);
            ArrayPool<object>.Shared.Return(rowValues, clearArray: true);
        }
    }

    private static Func<string, string, object[], int, IColumn> FlatBuilderFor(Type elementType)
        => FlatBuilders.GetOrAdd(elementType, static type => (Func<string, string, object[], int, IColumn>)
            (typeof(DynamicColumnCodec)
                .GetMethod(nameof(BuildFlatColumn), BindingFlags.NonPublic | BindingFlags.Static)
                    ?? throw new InvalidOperationException($"Method '{nameof(BuildFlatColumn)}' was not found."))
                .MakeGenericMethod(type)
                .CreateDelegate(typeof(Func<string, string, object[], int, IColumn>)));

    private static IColumn BuildFlatColumn<T>(string name, string typeName, object[] boxed, int count)
    {
        var values = new T[count];
        for (int i = 0; i < count; i++)
        {
            values[i] = (T)boxed[i];
        }

        return new ArrayColumn<T>(name, typeName, values);
    }

    // Reads rowCount discriminators of the given width into dest, widening each to int. Width 1 (the common case,
    // up to 255 runtime types) bulk-reads the bytes; the wider widths read per row.
    private static async ValueTask ReadDiscriminatorsAsync(ClickHouseBinaryReader reader, Memory<int> dest, int width, CancellationToken cancellationToken)
    {
        int rowCount = dest.Length;
        if (width == 1)
        {
            byte[] raw = ArrayPool<byte>.Shared.Rent(rowCount);
            try
            {
                await reader.ReadBytesAsync(raw.AsMemory(0, rowCount), cancellationToken).ConfigureAwait(false);
                Span<int> destination = dest.Span;
                for (int i = 0; i < rowCount; i++)
                {
                    destination[i] = raw[i];
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(raw);
            }

            return;
        }

        if (width == 2)
        {
            for (int i = 0; i < rowCount; i++)
            {
                ushort value = await reader.ReadUInt16Async(cancellationToken).ConfigureAwait(false);
                dest.Span[i] = value;
            }

            return;
        }

        for (int i = 0; i < rowCount; i++)
        {
            uint value = await reader.ReadUInt32Async(cancellationToken).ConfigureAwait(false);
            dest.Span[i] = checked((int)value);
        }
    }

    // Parses a max_types=N argument. Returns true (with the parsed N) for that form and false for anything else.
    private static bool TryParseMaxTypes(string argument, out int maxTypes)
    {
        maxTypes = 0;
        int equals = argument.IndexOf('=');
        if (equals < 0)
        {
            return false;
        }

        return string.Equals(argument.Substring(0, equals).Trim(), "max_types", StringComparison.Ordinal)
            && int.TryParse(argument.AsSpan(equals + 1).Trim(), System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out maxTypes);
    }

    // A placeholder for an AggregateFunction runtime type inside a Dynamic: it reads nothing for an empty run and
    // refuses (with a message naming the owning column) only when a non-empty run is requested, so a type that is
    // merely listed does not fail the block.
    private sealed class DeferredAggregateFunctionCodec : IColumnCodec
    {
        public DeferredAggregateFunctionCodec(string typeName)
        {
            TypeName = typeName;
        }

        public string TypeName { get; }

        public Type ElementType => typeof(object);

        public object NullPlaceholder => null;

        public bool CanWrite(IColumn column) => false;

        public ValueTask ReadStatePrefixAsync(ClickHouseBinaryReader reader, CancellationToken cancellationToken) => default;

        public ValueTask<IColumn> ReadColumnAsync(ClickHouseBinaryReader reader, string columnName, string columnType, int rowCount, CancellationToken cancellationToken)
        {
            if (rowCount > 0)
            {
                throw new NotSupportedException(
                    $"Column type '{TypeName}' holds the intermediate states of an aggregate function, whose encoding is the " +
                    $"function's own; this client cannot decode it. Merge the state in the query instead — " +
                    $"'SELECT finalizeAggregation({columnName}) ...' — which returns an ordinary column.");
            }

            return new ValueTask<IColumn>(new ArrayColumn<object>(columnName, columnType, Array.Empty<object>()));
        }

        public IColumnWriteState BeginWrite(IColumn column, int start, int length) => null;

        public void WriteColumn(ClickHouseBinaryWriter writer, IColumn column, int start, int length)
        {
        }
    }

    // The write plan for one slice, computed once by BeginWrite and shared across the prefix and body phases: the
    // runtime type list, the per-row discriminators, and each type's child column plus the slice within it.
    private sealed class DynamicWriteState : IColumnWriteState
    {
        public string[] TypeNames;
        public IColumnCodec[] Children;
        public IColumn[] ChildColumns;
        public int[] ChildStart;
        public int[] ChildLength;
        public IColumnWriteState[] ChildStates;
        public int[] Discriminators;
        public int Length;
        public int Width;

        public void Dispose()
        {
            if (ChildStates is not null)
            {
                foreach (IColumnWriteState state in ChildStates)
                {
                    state?.Dispose();
                }
            }

            if (Discriminators is not null)
            {
                ArrayPool<int>.Shared.Return(Discriminators);
                Discriminators = null;
            }
        }
    }
}
