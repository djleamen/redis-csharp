using System.Net.Sockets;
using System.Text;

namespace codecrafters_redis;

partial class RedisServer
{
    private const string BitOffsetError = "-ERR bit offset is not an integer or out of range\r\n";
    private const string BitValueError = "-ERR bit is not an integer or out of range\r\n";
    private const long MaxBitOffset = (512L * 1024 * 1024 * 8) - 1;

    private string HandleSetBit(Socket client, string[] parts)
    {
        string result = SetBit(parts[1], parts[2], parts[3]);
        if (result[0] == ':')
            NotifyKeyModified(parts[1], client);
        return result;
    }

    private string HandleBitOp(Socket client, string[] parts)
    {
        string result = BitOp(parts);
        if (result[0] == ':')
            NotifyKeyModified(parts[2], client);
        return result;
    }

    /// <summary>
    /// Implements <c>BITOP AND|OR|XOR|NOT destkey srckey [srckey ...]</c>. Missing source keys
    /// count as empty strings, and shorter sources are zero-padded to the longest one.
    /// Stores the result at destkey (deleting it if the result is empty) and returns its length in bytes.
    /// </summary>
    private string BitOp(string[] parts)
    {
        string op = parts[1].ToUpper();
        if (op is not ("AND" or "OR" or "XOR" or "NOT"))
            return "-ERR syntax error\r\n";
        if (op == "NOT" && parts.Length != 4)
            return "-ERR BITOP NOT must be called with a single source key.\r\n";

        string destKey = parts[2];
        long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var sources = new List<string>();
        for (int i = 3; i < parts.Length; i++)
        {
            if (!_dataStore.TryGetValue(parts[i], out StoredValue? sv)
                || (sv.ExpiryMs.HasValue && now > sv.ExpiryMs.Value))
            {
                sources.Add(string.Empty);
                continue;
            }
            if (sv.Value == null)
                return WrongTypeError;
            sources.Add(sv.Value);
        }

        int length = sources.Max(s => s.Length);
        if (length == 0)
        {
            _dataStore.TryRemove(destKey, out _);
            return ":0\r\n";
        }

        var result = new char[length];
        for (int i = 0; i < length; i++)
        {
            int acc = ByteAt(sources[0], i);
            if (op == "NOT")
                acc = ~acc;
            for (int s = 1; s < sources.Count; s++)
            {
                int b = ByteAt(sources[s], i);
                acc = op switch { "AND" => acc & b, "OR" => acc | b, _ => acc ^ b };
            }
            result[i] = (char)(acc & 0xFF);
        }

        _dataStore[destKey] = new StoredValue(new string(result));
        return $":{length}\r\n";
    }

    private static int ByteAt(string s, int index) => index < s.Length ? s[index] : 0;

    /// <summary>
    /// Counts set bits in the string stored at <c>parts[1]</c>, optionally limited to
    /// <c>start end [BYTE|BIT]</c>. Indexes are inclusive and may be negative (counted from the end);
    /// the unit defaults to BYTE.
    /// </summary>
    private string BitCount(string[] parts)
    {
        string key = parts[1];
        bool hasRange = parts.Length >= 4;
        if (parts.Length == 3 || parts.Length > 5)
            return "-ERR syntax error\r\n";

        long start = 0, end = 0;
        bool bitUnit = false;
        if (hasRange)
        {
            if (!long.TryParse(parts[2], out start) || !long.TryParse(parts[3], out end))
                return "-ERR value is not an integer or out of range\r\n";
            if (parts.Length == 5)
            {
                string unit = parts[4].ToUpper();
                if (unit == "BIT") bitUnit = true;
                else if (unit != "BYTE") return "-ERR syntax error\r\n";
            }
        }

        if (!_dataStore.TryGetValue(key, out StoredValue? sv))
            return ":0\r\n";
        if (sv.ExpiryMs.HasValue && DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() > sv.ExpiryMs.Value)
        {
            _dataStore.TryRemove(key, out _);
            return ":0\r\n";
        }
        if (sv.Value == null)
            return WrongTypeError;

        string bytes = sv.Value;
        long total = bitUnit ? bytes.Length * 8L : bytes.Length;
        if (!hasRange) { start = 0; end = total - 1; }
        if (start < 0) start = Math.Max(0, start + total);
        if (end < 0) end = Math.Max(0, end + total);
        if (end >= total) end = total - 1;
        if (total == 0 || start > end)
            return ":0\r\n";

        long firstBit = bitUnit ? start : start * 8;
        long lastBit = bitUnit ? end : (end * 8) + 7;

        long count = 0;
        for (long bit = firstBit; bit <= lastBit;)
        {
            int byteIndex = (int)(bit >> 3);
            int bitInByte = (int)(bit & 7);
            if (bitInByte == 0 && bit + 7 <= lastBit)
            {
                count += System.Numerics.BitOperations.PopCount((uint)bytes[byteIndex]);
                bit += 8;
            }
            else
            {
                if ((bytes[byteIndex] & (0x80 >> bitInByte)) != 0) count++;
                bit++;
            }
        }
        return $":{count}\r\n";
    }

    /// <summary>
    /// Returns the length in bytes of the string stored at <paramref name="key"/>, or 0 if it does not exist.
    /// Strings hold one char per byte (see <see cref="SetBit"/>), so the char count is the byte count.
    /// </summary>
    private string StrLen(string key)
    {
        if (!_dataStore.TryGetValue(key, out StoredValue? sv))
            return ":0\r\n";
        if (sv.ExpiryMs.HasValue && DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() > sv.ExpiryMs.Value)
        {
            _dataStore.TryRemove(key, out _);
            return ":0\r\n";
        }
        return sv.Value != null ? $":{sv.Value.Length}\r\n" : WrongTypeError;
    }

    /// <summary>
    /// Returns the bit at <paramref name="offsetStr"/> in the string stored at <paramref name="key"/>.
    /// Missing keys and offsets past the end of the string read as 0.
    /// </summary>
    private string GetBit(string key, string offsetStr)
    {
        if (!long.TryParse(offsetStr, out long offset) || offset < 0 || offset > MaxBitOffset)
            return BitOffsetError;

        if (!_dataStore.TryGetValue(key, out StoredValue? sv))
            return ":0\r\n";
        if (sv.ExpiryMs.HasValue && DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() > sv.ExpiryMs.Value)
        {
            _dataStore.TryRemove(key, out _);
            return ":0\r\n";
        }
        if (sv.Value == null)
            return WrongTypeError;

        long byteIndex = offset >> 3;
        if (byteIndex >= sv.Value.Length)
            return ":0\r\n";

        int mask = 0x80 >> (int)(offset & 7);
        return (sv.Value[(int)byteIndex] & mask) != 0 ? ":1\r\n" : ":0\r\n";
    }

    /// <summary>
    /// Sets or clears the bit at <paramref name="offsetStr"/> in the string stored at
    /// <paramref name="key"/>, growing the string with zero bytes as needed.
    /// Bitmaps are stored as strings with one char per byte (0–255); bit 0 is the
    /// most significant bit of the first byte. Returns the bit's previous value.
    /// </summary>
    private string SetBit(string key, string offsetStr, string bitStr)
    {
        if (!long.TryParse(offsetStr, out long offset) || offset < 0 || offset > MaxBitOffset)
            return BitOffsetError;
        if (bitStr != "0" && bitStr != "1")
            return BitValueError;

        string current = string.Empty;
        long? expiryMs = null;
        if (_dataStore.TryGetValue(key, out StoredValue? sv))
        {
            bool expired = sv.ExpiryMs.HasValue && DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() > sv.ExpiryMs.Value;
            if (!expired)
            {
                if (sv.Value == null)
                    return WrongTypeError;
                current = sv.Value;
                expiryMs = sv.ExpiryMs;
            }
        }

        int byteIndex = (int)(offset >> 3);
        int mask = 0x80 >> (int)(offset & 7);

        var bytes = new StringBuilder(current, Math.Max(current.Length, byteIndex + 1));
        if (bytes.Length <= byteIndex)
            bytes.Append('\0', byteIndex + 1 - bytes.Length);

        int oldByte = bytes[byteIndex];
        int oldBit = (oldByte & mask) != 0 ? 1 : 0;
        int newByte = bitStr == "1" ? oldByte | mask : oldByte & ~mask;
        bytes[byteIndex] = (char)newByte;

        _dataStore[key] = new StoredValue(bytes.ToString(), expiryMs);
        return $":{oldBit}\r\n";
    }
}
