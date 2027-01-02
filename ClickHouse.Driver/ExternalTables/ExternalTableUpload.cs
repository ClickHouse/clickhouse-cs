using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Runtime.ExceptionServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using ClickHouse.Driver.ADO;
using ClickHouse.Driver.Formats;

namespace ClickHouse.Driver.ExternalTables;

internal sealed class ExternalTableUpload
{
    private readonly TableWriter[] writers;
    private ExceptionDispatchInfo serializationError;

    private ExternalTableUpload(TableWriter[] writers) => this.writers = writers;

    internal ExceptionDispatchInfo SerializationError => Volatile.Read(ref serializationError);

    internal static ExternalTableUpload Prepare(IReadOnlyList<ClickHouseExternalTable> tables, ClickHouseUriBuilder builder, string sql, TypeSettings typeSettings)
    {
        ArgumentNullException.ThrowIfNull(sql);

        var settings = builder.CommandQueryStringParameters == null
            ? new Dictionary<string, object>(StringComparer.Ordinal)
            : new Dictionary<string, object>(builder.CommandQueryStringParameters, StringComparer.Ordinal);

        EnsureNoActiveSession(builder, settings);
        DisableQueryCache(settings, sql);

        // The server looks up multipart metadata without regard to case.
        var reservedKeys = new HashSet<string>(settings.Keys, StringComparer.OrdinalIgnoreCase);
        if (builder.ConnectionQueryStringParameters != null)
            reservedKeys.UnionWith(builder.ConnectionQueryStringParameters.Keys);

        var writers = new TableWriter[tables.Count];
        for (var i = 0; i < writers.Length; i++)
        {
            var table = tables[i] ?? throw new ArgumentException("External tables cannot contain null entries.", nameof(tables));
            var name = table.Name;
            Reserve(name);
            Reserve(name + "_format");
            Reserve(name + "_structure");
            Reserve(name + "_types");

            writers[i] = BuildTableWriter(table, typeSettings, out var structure);
            settings[name + "_format"] = "RowBinary";
            settings[name + "_structure"] = structure;
        }

        builder.CommandQueryStringParameters = settings;

        return new ExternalTableUpload(writers);

        void Reserve(string key)
        {
            if (!reservedKeys.Add(key))
                throw new ArgumentException($"External table name or metadata key '{key}' conflicts with another table or HTTP setting.", nameof(tables));
        }
    }

    private static void EnsureNoActiveSession(ClickHouseUriBuilder builder, Dictionary<string, object> settings)
    {
        Dictionary<string, string> sessionKeys = null;
        if (!string.IsNullOrEmpty(builder.SessionId))
            (sessionKeys ??= new Dictionary<string, string>(StringComparer.Ordinal))["session_id"] = builder.SessionId;

        ApplySessionKeys(builder.ConnectionQueryStringParameters, ref sessionKeys);
        ApplySessionKeys(settings, ref sessionKeys);

        if (sessionKeys == null)
            return;

        foreach (var value in sessionKeys.Values)
        {
            if (!string.IsNullOrEmpty(value))
            {
                throw new InvalidOperationException(
                    "External tables can append rows to a temporary table in an HTTP session. Disable UseSession and remove session_id.");
            }
        }
    }

    private static void ApplySessionKeys(IDictionary<string, object> source, ref Dictionary<string, string> sessionKeys)
    {
        if (source == null)
            return;

        foreach (var (key, value) in source)
        {
            if (string.Equals(key, "session_id", StringComparison.OrdinalIgnoreCase))
                (sessionKeys ??= new Dictionary<string, string>(StringComparer.Ordinal))[key] = Convert.ToString(value, CultureInfo.InvariantCulture);
        }
    }

    private static void DisableQueryCache(Dictionary<string, object> settings, string sql)
    {
        // The query cache key does not account for the uploaded rows. SQL SETTINGS can override the URL.
        settings["use_query_cache"] = 0;
        if (sql.Contains("SETTINGS", StringComparison.OrdinalIgnoreCase) && sql.Contains("use_query_cache", StringComparison.OrdinalIgnoreCase))
        {
            settings["enable_reads_from_query_cache"] = 0;
            settings["enable_writes_to_query_cache"] = 0;
            // The disk cache has separate switches that older servers do not recognize.
            settings["query_cache_tag"] = Guid.NewGuid().ToString("N");
        }
    }

    private static TableWriter BuildTableWriter(ClickHouseExternalTable table, TypeSettings typeSettings, out string structure)
    {
        var structureBuilder = new StringBuilder();
        var columns = new Action<ExtendedBinaryWriter, int>[table.Columns.Count];
        for (var i = 0; i < columns.Length; i++)
        {
            var column = table.Columns[i];
            var type = ExternalColumnType.Parse(column, typeSettings);
            columns[i] = column.CreateWriter(type);
            if (i > 0)
                structureBuilder.Append(", ");

            var escaped = column.Name.Replace("\\", "\\\\", StringComparison.Ordinal).Replace("`", "\\`", StringComparison.Ordinal);
            structureBuilder.Append('`').Append(escaped).Append("` ").Append(column.TypeName.Trim());
        }

        structure = structureBuilder.ToString();

        return new TableWriter(table, columns);
    }

    internal void AddFiles(MultipartFormDataContent content, CancellationToken token)
    {
        foreach (var writer in writers)
        {
            var file = new StreamCallbackContent(
                (stream, transportToken) => WriteAsync(writer, stream, transportToken.CanBeCanceled ? transportToken : token),
                CancellationToken.None);
            file.Headers.ContentType = new MediaTypeHeaderValue("application/octet-stream");
            content.Add(file, writer.Table.Name, writer.Table.Name);
        }
    }

    private async Task WriteAsync(TableWriter writer, Stream destination, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var table = writer.Table;
        if (!writer.TryBeginWrite())
        {
            var error = new InvalidOperationException(
                $"External table '{table.Name}' cannot be serialized more than once for the same HTTP request.");
            Interlocked.CompareExchange(ref serializationError, ExceptionDispatchInfo.Capture(error), null);
            throw error;
        }

        var rows = table.Columns[0].RowCount;
        if (rows == 0)
            return;

        var pool = ClickHouseClient.CommonMemoryStreamManager;
        var blockSize = pool.Settings.BlockSize;
        using var buffer = pool.GetStream();
        using var binary = new ExtendedBinaryWriter(buffer, leaveOpen: true) { StrictValueValidation = true };
        for (var row = 0; row < rows; row++)
        {
            token.ThrowIfCancellationRequested();
            var index = 0;
            try
            {
                for (; index < writer.Columns.Length; index++)
                    writer.Columns[index](binary, row);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                var column = table.Columns[index];
                var error = new InvalidOperationException(
                    FormattableString.Invariant($"Cannot write external table '{table.Name}', column '{column.Name}' ({column.TypeName}), row index {row}."), ex);
                Interlocked.CompareExchange(ref serializationError, ExceptionDispatchInfo.Capture(error), null);
                throw error;
            }

            if (buffer.Length >= blockSize || row == rows - 1)
            {
                buffer.Position = 0;
                await buffer.CopyToAsync(destination, blockSize, token).ConfigureAwait(false);
                buffer.SetLength(0);
                buffer.Position = 0;
            }
        }
    }

    private sealed class TableWriter(ClickHouseExternalTable table, Action<ExtendedBinaryWriter, int>[] columns)
    {
        private int started;

        internal ClickHouseExternalTable Table { get; } = table;

        internal Action<ExtendedBinaryWriter, int>[] Columns { get; } = columns;

        internal bool TryBeginWrite() => Interlocked.Exchange(ref started, 1) == 0;
    }
}
