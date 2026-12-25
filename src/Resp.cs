using System.Globalization;
using System.Text;

namespace codecrafters_redis;

/// <summary>An error that is reported to the client; the message includes its code, e.g. <c>ERR</c>.</summary>
class RedisException(string message) : Exception(message);

/// <summary>Input that breaks the RESP protocol, after which the connection cannot be used.</summary>
class ProtocolException(string message) : Exception(message);

/// <summary>
/// Reads RESP commands from a byte stream. Bytes are stored through <see cref="GetMemory"/> and
/// <see cref="Advance"/>, so a command may arrive in any number of pieces and one read may
/// hold several commands. Parsing resumes where it stopped instead of starting again.
/// </summary>
/// <remarks>Strings hold one char per byte (Latin-1), which keeps every value binary-safe.</remarks>
sealed class RespReader
{
    private const int InitialSize = 16 * 1024;
    private const int MaxLineLength = 64 * 1024;
    private const int MaxArguments = 1024 * 1024;
    private const int MaxBulkLength = 512 * 1024 * 1024;

    private byte[] _buffer = new byte[InitialSize];
    private int _start, _end;

    private readonly List<string> _args = [];
    private int _missingArgs;
    private int _bulkLength = -1;
    private int _size;

    private ReadOnlySpan<byte> Unread => _buffer.AsSpan(_start, _end - _start);

    /// <summary>Returns free space to receive into.</summary>
    public Memory<byte> GetMemory()
    {
        if (_start == _end)
        {
            _start = _end = 0;
            if (_buffer.Length > 1024 * 1024) _buffer = new byte[InitialSize];
        }
        else if (_end == _buffer.Length)
        {
            byte[] target = _start >= _buffer.Length / 2 ? _buffer : new byte[_buffer.Length * 2];
            Unread.CopyTo(target);
            (_buffer, _start, _end) = (target, 0, _end - _start);
        }
        return _buffer.AsMemory(_end);
    }

    /// <summary>Records that <paramref name="count"/> bytes were received.</summary>
    public void Advance(int count) => _end += count;

    /// <summary>
    /// Takes the next complete command, if there is one, and its encoded size in bytes.
    /// </summary>
    public bool TryReadCommand(out string[] command, out int size)
    {
        command = [];
        size = 0;
        while (true)
        {
            if (_missingArgs == 0)
            {
                if (!TryReadLength('*', MaxArguments, out int count)) return false;
                if (count <= 0) { _size = 0; continue; }
                _missingArgs = count;
            }

            if (_bulkLength < 0)
            {
                if (!TryReadLength('$', MaxBulkLength, out _bulkLength)) return false;
                if (_bulkLength < 0) throw new ProtocolException("invalid bulk length");
            }

            if (_end - _start < _bulkLength + 2) return false;
            if (Unread[_bulkLength] != '\r' || Unread[_bulkLength + 1] != '\n')
                throw new ProtocolException("bulk string does not match its length");

            _args.Add(Encoding.Latin1.GetString(Unread[.._bulkLength]));
            Consume(_bulkLength + 2);
            _bulkLength = -1;

            if (--_missingArgs == 0)
            {
                command = [.. _args];
                size = _size;
                _args.Clear();
                _size = 0;
                return true;
            }
        }
    }

    /// <summary>Takes the next line, without its ending.</summary>
    public bool TryReadLine(out string line)
    {
        int length = Unread.IndexOf("\r\n"u8);
        if (length < 0 && Unread.Length > MaxLineLength) throw new ProtocolException("line is too long");
        line = length < 0 ? "" : Encoding.Latin1.GetString(Unread[..length]);
        if (length >= 0) Consume(length + 2);
        return length >= 0;
    }

    /// <summary>Takes exactly <paramref name="count"/> bytes.</summary>
    public bool TryReadBytes(int count, out byte[] bytes)
    {
        bool ready = _end - _start >= count;
        bytes = ready ? Unread[..count].ToArray() : [];
        if (ready) Consume(count);
        return ready;
    }

    private bool TryReadLength(char prefix, int max, out int length)
    {
        length = -1;
        if (Unread.Length > 0 && Unread[0] != prefix)
            throw new ProtocolException($"expected '{prefix}'");
        if (!TryReadLine(out string line)) return false;
        if (!int.TryParse(line.AsSpan(1), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out length)
            || length > max)
            throw new ProtocolException("invalid length");
        return true;
    }

    private void Consume(int count)
    {
        _start += count;
        _size += count;
    }
}

/// <summary>Builds RESP replies.</summary>
static class Reply
{
    public const string Ok = "+OK\r\n";
    public const string Nil = "$-1\r\n";
    public const string NilArray = "*-1\r\n";

    public static string Simple(string value) => $"+{value}\r\n";
    public static string Integer(long value) => $":{value}\r\n";
    public static string Bulk(string? value) => value == null ? Nil : $"${value.Length}\r\n{value}\r\n";

    public static string Error(string message) =>
        $"-{message.Replace('\r', ' ').Replace('\n', ' ')}\r\n";

    /// <summary>An array of replies that are already encoded.</summary>
    public static string Array(IReadOnlyCollection<string> replies) =>
        $"*{replies.Count}\r\n{string.Concat(replies)}";

    /// <summary>An array of bulk strings, which is also how commands are encoded.</summary>
    public static string BulkArray(IReadOnlyCollection<string> values)
    {
        var sb = new StringBuilder().Append('*').Append(values.Count).Append("\r\n");
        foreach (string value in values)
            sb.Append('$').Append(value.Length).Append("\r\n").Append(value).Append("\r\n");
        return sb.ToString();
    }

    /// <summary>Formats a score as Redis does.</summary>
    public static string Number(double value)
    {
        if (double.IsInfinity(value)) return value > 0 ? "inf" : "-inf";
        return Math.Abs(value) < 1e17 && value == Math.Floor(value)
            ? ((long)value).ToString(CultureInfo.InvariantCulture)
            : value.ToString("R", CultureInfo.InvariantCulture).Replace('E', 'e');
    }
}
