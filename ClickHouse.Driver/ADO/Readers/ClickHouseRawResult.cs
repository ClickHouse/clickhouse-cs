using System;
using System.IO;
using System.Linq;
using System.Net.Http;
using System.Threading.Tasks;
using ClickHouse.Driver.Formats;
using ClickHouse.Driver.Http;

namespace ClickHouse.Driver.ADO;

/// <summary>
/// Represents the raw HTTP response from a ClickHouse query executed with a custom FORMAT clause.
/// </summary>
/// <remarks>
/// <para>
/// This class provides direct access to the response content without any parsing,
/// allowing you to handle custom output formats (e.g., FORMAT JSON, FORMAT CSV) yourself.
/// </para>
/// <para>
/// <b>Consume the body through one member.</b> A raw result is fetched with
/// <see cref="HttpCompletionOption.ResponseHeadersRead"/>, so the content is not buffered up front and the
/// stream members — <see cref="ReadAsStreamAsync"/>, <see cref="CopyToAsync"/> and
/// <see cref="ReadDecompressedStreamAsync"/> — read it where the last reader left off. Mixing them after a
/// partial read gives a wrong answer: a decode over a part-consumed body usually throws, while raw bytes
/// taken after a partial decode are silently short, since the decoder reads ahead.
/// <see cref="ReadAsByteArrayAsync"/> and <see cref="ReadAsStringAsync"/> buffer the whole body, so they
/// can safely be followed by another read. Not safe for concurrent use.
/// </para>
/// <para>
/// <b>Errors after the start of the result.</b> When the query fails after the server has started to send the result,
/// the server writes its error into the body. Reading a body that is not transport-compressed, or reading through
/// <see cref="ReadDecompressedStreamAsync"/>, then gives the data before the error and throws the
/// <see cref="ClickHouseServerException"/>. <see cref="ReadAsStreamAsync"/>, <see cref="ReadAsByteArrayAsync"/>,
/// <see cref="ReadAsStringAsync"/> and <see cref="CopyToAsync"/> give a compressed body as it is: they cannot find the
/// error in the compressed bytes, and fail with the transport's exception where the server broke the body.
/// </para>
/// </remarks>
public class ClickHouseRawResult : IDisposable
{
    private readonly HttpResponseMessage response;

    /// <summary>
    /// The X-ClickHouse-Exception-Tag of the response, or <see langword="null"/>.
    /// </summary>
    private readonly string exceptionTag;

    /// <summary>
    /// For a body that the members check for the server's error (<see cref="ChecksPlaintext"/>): the stream over the
    /// content that does the check. All members read through this one stream, as they read through the one content stream
    /// of the response when there is nothing to check.
    /// </summary>
    private Stream checkingStream;

    /// <summary>
    /// Set when a member gave the checking stream to the caller or copied it: as for HttpContent, the members that read
    /// the whole body cannot read it again.
    /// </summary>
    private bool checkingStreamUsed;

    /// <summary>
    /// Set when <see cref="CopyToAsync"/> copied the checking stream: as for HttpContent, no member can read the body again.
    /// </summary>
    private bool checkingStreamCopied;

    /// <summary>
    /// For a body that the members check: the whole body, after <see cref="ReadAsByteArrayAsync"/> or
    /// <see cref="ReadAsStringAsync"/> read and checked it. The members read it again from here.
    /// </summary>
    private MemoryStream checkedBody;

    /// <summary>
    /// The decoder <see cref="ReadDecompressedStreamAsync"/> inserted over the content stream, if any.
    /// Kept so repeated calls hand back the same decoder rather than stacking a second one over an
    /// already-partly-consumed body, and so <see cref="Dispose"/> releases it — a decoder holds pooled
    /// buffers and has no finalizer to fall back on.
    /// </summary>
    private Stream decompressedStream;

    internal ClickHouseRawResult(HttpResponseMessage response)
    {
        this.response = response;
        exceptionTag = ExceptionTagAwareStream.GetExceptionTag(response);
    }

    /// <summary>
    /// HTTP <c>Content-Encoding</c> the response body is encoded with (e.g. <c>"zstd"</c>,
    /// <c>"gzip"</c>), or <see langword="null"/> when the body is not transport-compressed.
    /// </summary>
    /// <remarks>
    /// <para>
    /// When a caller-supplied <see cref="HttpClient"/> has <c>AutomaticDecompression</c> enabled for the
    /// negotiated algorithm, the framework strips <c>Content-Encoding</c> after decompressing, so this
    /// property will be <see langword="null"/> even though compression was used on the wire. The handler
    /// the driver builds for itself leaves that mask off, so it does not happen there.
    /// </para>
    /// <para>
    /// The HTTP-standard <c>identity</c> token (meaning "no encoding") is normalized to
    /// <see langword="null"/> so callers don't have to special-case it.
    /// </para>
    /// </remarks>
    public string ContentEncoding
    {
        get
        {
            var value = response.Content.Headers.ContentEncoding.FirstOrDefault();
            return string.Equals(value, "identity", StringComparison.OrdinalIgnoreCase) ? null : value;
        }
    }

    /// <summary>
    /// Reads the response content as a stream.
    /// </summary>
    /// <returns>A task that resolves to the response content stream.</returns>
    public async Task<Stream> ReadAsStreamAsync()
        => ChecksPlaintext ? await ReadCheckedAsStreamAsync().ConfigureAwait(false) : await response.Content.ReadAsStreamAsync().ConfigureAwait(false);

    /// <summary>
    /// Reads the response content as a stream, transparently decoding it when the response is
    /// transport-compressed — unlike <see cref="ReadAsStreamAsync"/>, which is a verbatim pass-through of
    /// the raw bytes. The codec is taken from the response's <c>Content-Encoding</c>: absent or
    /// <c>identity</c> returns the raw stream unchanged, and <c>lz4</c>, <c>zstd</c>, <c>gzip</c>,
    /// <c>deflate</c> and <c>br</c> are decoded.
    /// </summary>
    /// <returns>A task that resolves to a plaintext stream over the response content.</returns>
    /// <exception cref="NotSupportedException">
    /// The response uses a codec this client cannot decode (e.g. <c>snappy</c>); the message names it.
    /// </exception>
    /// <remarks>
    /// Disposing this <see cref="ClickHouseRawResult"/> is always sufficient — it releases the response and
    /// any decoder inserted here. Disposing the returned stream is safe too, but note that with nothing to
    /// decode it <i>is</i> the content stream (or the stream that checks it for the server's error, which
    /// disposes it), so that ends the response body. Repeated sequential calls return the same stream rather
    /// than stacking a decoder over a partly-consumed body; after <see cref="ReadAsByteArrayAsync"/> or
    /// <see cref="ReadAsStringAsync"/> checked the body, each call gives a new stream over that body. Not safe
    /// for concurrent use.
    /// </remarks>
    public async Task<Stream> ReadDecompressedStreamAsync()
    {
        if (decompressedStream != null)
            return decompressedStream;

        // Nothing to decode: the same stream as ReadAsStreamAsync.
        if (ChecksPlaintext)
            return await ReadCheckedAsStreamAsync().ConfigureAwait(false);

        var rawStream = await response.Content.ReadAsStreamAsync().ConfigureAwait(false);

        // Throws for a codec we cannot decode, before anything has been read — so the body is left intact
        // for a caller who wants to decode it themselves, through any read member. Nothing leaks either:
        // rawStream is owned by `response` and released by Dispose().
        var wrapped = ResponseDecompression.Wrap(rawStream, response, leaveOpen: true);

        // The server writes its error into the body before compression, so the check goes above the decoder.
        if (!string.IsNullOrEmpty(exceptionTag))
            wrapped = new ExceptionTagAwareStream(wrapped, exceptionTag);

        // Only a stream we inserted is ours to dispose.
        if (!ReferenceEquals(wrapped, rawStream))
            decompressedStream = wrapped;

        return wrapped;
    }

    /// <summary>
    /// Reads the response content as a byte array.
    /// </summary>
    /// <returns>A task that resolves to the response content as bytes.</returns>
    public async Task<byte[]> ReadAsByteArrayAsync()
        => ChecksPlaintext ? (await ReadCheckedBodyAsync().ConfigureAwait(false)).ToArray() : await response.Content.ReadAsByteArrayAsync().ConfigureAwait(false);

    /// <summary>
    /// Reads the response content as a string.
    /// </summary>
    /// <returns>A task that resolves to the response content as a string.</returns>
    public async Task<string> ReadAsStringAsync()
    {
        if (!ChecksPlaintext)
            return await response.Content.ReadAsStringAsync().ConfigureAwait(false);

        var body = await ReadCheckedBodyAsync().ConfigureAwait(false);
        var bytes = body.GetBuffer().AsSpan(0, (int)body.Length);

        // As HttpContent does: a byte order mark of the encoding is not part of the text.
        var encoding = ClickHouseClient.GetCharsetEncoding(response);
        var preamble = encoding.GetPreamble();
        return encoding.GetString(bytes.StartsWith(preamble) ? bytes.Slice(preamble.Length) : bytes);
    }

    /// <summary>
    /// Copies the response content to the specified stream.
    /// </summary>
    /// <param name="stream">The destination stream to copy the content to.</param>
    /// <returns>A task that completes when the copy operation is finished.</returns>
    public async Task CopyToAsync(Stream stream)
    {
        if (!ChecksPlaintext)
        {
            await response.Content.CopyToAsync(stream).ConfigureAwait(false);
            return;
        }

        await (await ReadCheckedAsStreamAsync(copy: true).ConfigureAwait(false)).CopyToAsync(stream).ConfigureAwait(false);
    }

    // Tells if the members must check the body for the server's error. Only a body that is not compressed has the error
    // as the server wrote it; ReadDecompressedStreamAsync checks a compressed body after it decodes it.
    private bool ChecksPlaintext => !string.IsNullOrEmpty(exceptionTag) && ContentEncoding == null;

    private async Task<Stream> GetCheckingStreamAsync()
        => checkingStream ??= new ExceptionTagAwareStream(await response.Content.ReadAsStreamAsync().ConfigureAwait(false), exceptionTag);

    // For the members that give (copy false) or copy the body as a stream. Until a member keeps the whole body, as for
    // HttpContent: a member that gives the stream gives the same stream again, and a copy must be the only read of it.
    private async Task<Stream> ReadCheckedAsStreamAsync(bool copy = false)
    {
        if (checkedBody != null)
            return new MemoryStream(checkedBody.GetBuffer(), 0, (int)checkedBody.Length, writable: false);

        if (copy || checkingStreamCopied)
            ThrowIfCheckingStreamUsed();
        checkingStreamUsed = true;
        checkingStreamCopied |= copy;
        return await GetCheckingStreamAsync().ConfigureAwait(false);
    }

    // For the members that read the whole body: reads it through the check once.
    private async Task<MemoryStream> ReadCheckedBodyAsync()
    {
        if (checkedBody != null)
            return checkedBody;

        // After the server's error, the checking stream throws it again on each read.
        ThrowIfCheckingStreamUsed();
        var body = new MemoryStream();
        await (await GetCheckingStreamAsync().ConfigureAwait(false)).CopyToAsync(body).ConfigureAwait(false);
        return checkedBody = body;
    }

    private void ThrowIfCheckingStreamUsed()
    {
        if (checkingStreamUsed)
            throw new InvalidOperationException("The stream was already consumed. It cannot be read again.");
    }

    public void Dispose()
    {
        // Decoder first (it reads from the content stream), then the response that owns that stream.
        // Nulled so a second Dispose() does not release a decoder's pooled buffers twice.
        var decoder = decompressedStream;
        decompressedStream = null;
        decoder?.Dispose();

        response?.Dispose();
        GC.SuppressFinalize(this);
    }
}
