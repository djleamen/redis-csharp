using System.Numerics;

namespace codecrafters_redis;

/// <summary>Bitmap commands. Bit 0 is the most significant bit of the first byte.</summary>
sealed partial class RedisServer
{
    private const long MaxBitOffset = (512L * 1024 * 1024 * 8) - 1;

    private static long ParseBitOffset(string value)
    {
        const string invalid = "ERR bit offset is not an integer or out of range";
        long offset = ParseLong(value, invalid);
        return offset is >= 0 and <= MaxBitOffset ? offset : throw new RedisException(invalid);
    }

    /// <summary>Sets or clears a bit, adding zero bytes if needed, and returns its previous value.</summary>
    private string SetBit(Connection client, string[] args)
    {
        string key = args[1];
        long offset = ParseBitOffset(args[2]);
        if (args[3] is not ("0" or "1")) throw new RedisException("ERR bit is not an integer or out of range");

        byte[] bytes = Find<byte[]>(key) ?? [];
        int index = (int)(offset >> 3);
        int mask = 0x80 >> (int)(offset & 7);
        if (index >= bytes.Length)
        {
            Array.Resize(ref bytes, index + 1);
            _data[key] = new StoredValue(bytes, Lookup(key)?.ExpiryMs);
        }

        bool wasSet = (bytes[index] & mask) != 0;
        bytes[index] = (byte)(args[3] == "1" ? bytes[index] | mask : bytes[index] & ~mask);
        Changed(key, args);
        return Reply.Integer(wasSet ? 1 : 0);
    }

    /// <summary>Returns a bit. Missing keys and offsets past the end read as 0.</summary>
    private string GetBit(Connection client, string[] args)
    {
        long offset = ParseBitOffset(args[2]);
        byte[] bytes = Find<byte[]>(args[1]) ?? [];
        bool isSet = offset >> 3 < bytes.Length && (bytes[offset >> 3] & (0x80 >> (int)(offset & 7))) != 0;
        return Reply.Integer(isSet ? 1 : 0);
    }

    /// <summary>
    /// Implements <c>BITCOUNT key [start end [BYTE|BIT]]</c>. The range is inclusive and
    /// negative positions count from the end.
    /// </summary>
    private string BitCount(Connection client, string[] args)
    {
        if (args.Length == 3) throw new RedisException(SyntaxError);
        string unit = args.Length == 5 ? args[4].ToUpperInvariant() : "BYTE";
        if (unit is not ("BYTE" or "BIT")) throw new RedisException(SyntaxError);

        byte[] bytes = Find<byte[]>(args[1]) ?? [];
        long first = 0, end = bytes.Length * 8L;
        if (args.Length > 3)
        {
            long unitBits = unit == "BIT" ? 1 : 8;
            long total = end / unitBits;
            long start = ParseLong(args[2]), stop = ParseLong(args[3]);
            if (start < 0) start = Math.Max(0, start + total);
            if (stop < 0) stop += total;
            first = Math.Min(start, total) * unitBits;
            end = (Math.Min(stop, total - 1) + 1) * unitBits;
        }
        if (first >= end) return Reply.Integer(0);

        // Count whole bytes, then take off the bits outside the range at either end.
        ReadOnlySpan<byte> range = bytes.AsSpan((int)(first >> 3), (int)((end + 7) >> 3) - (int)(first >> 3));
        long count = 0;
        foreach (byte b in range) count += BitOperations.PopCount(b);
        count -= BitOperations.PopCount((uint)(range[0] & ~(0xFF >> (int)(first & 7))));
        if ((end & 7) != 0) count -= BitOperations.PopCount((uint)(range[^1] & (0xFF >> (int)(end & 7))));
        return Reply.Integer(count);
    }

    /// <summary>
    /// Implements <c>BITOP AND|OR|XOR|NOT destination source [source ...]</c>. Missing keys count
    /// as empty, and shorter sources are padded with zero bytes. An empty result deletes the destination.
    /// </summary>
    private string BitOp(Connection client, string[] args)
    {
        string operation = args[1].ToUpperInvariant();
        if (operation is not ("AND" or "OR" or "XOR" or "NOT")) throw new RedisException(SyntaxError);
        if (operation == "NOT" && args.Length != 4)
            throw new RedisException("ERR BITOP NOT must be called with a single source key.");

        List<byte[]> sources = [.. args.Skip(3).Select(key => Find<byte[]>(key) ?? [])];
        var result = new byte[sources.Max(source => source.Length)];
        sources[0].CopyTo(result, 0);
        if (operation == "NOT")
            for (int i = 0; i < result.Length; i++) result[i] = (byte)~result[i];

        foreach (byte[] source in sources.Skip(1))
        {
            for (int i = 0; i < result.Length; i++)
            {
                byte other = i < source.Length ? source[i] : (byte)0;
                result[i] = operation switch
                {
                    "AND" => (byte)(result[i] & other),
                    "OR" => (byte)(result[i] | other),
                    _ => (byte)(result[i] ^ other)
                };
            }
        }

        string destination = args[2];
        if (result.Length > 0)
        {
            _data[destination] = new StoredValue(result);
            Changed(destination, args);
        }
        else if (Lookup(destination) != null)
        {
            Delete(destination);
        }
        return Reply.Integer(result.Length);
    }
}
