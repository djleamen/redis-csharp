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
