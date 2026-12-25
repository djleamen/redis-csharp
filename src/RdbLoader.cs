using System.Buffers.Binary;
using System.Globalization;
using System.Text;

namespace codecrafters_redis;

/// <summary>Reads the string keys in a Redis Database (RDB) snapshot. Other types are not supported.</summary>
static class RdbLoader
{
    /// <summary>Adds the keys in <paramref name="rdb"/> to <paramref name="data"/>.</summary>
    /// <exception cref="InvalidDataException">The data is damaged or has a value of another type.</exception>
    public static void Load(byte[] rdb, Dictionary<string, StoredValue> data)
    {
        try
        {
            new Reader(rdb).Load(data);
        }
        catch (Exception e) when (e is IndexOutOfRangeException or ArgumentException or OverflowException)
        {
            throw new InvalidDataException("the RDB data is damaged");
        }
    }

    private sealed class Reader(byte[] data)
    {
        private const int HeaderLength = 9; // "REDIS" and a four-digit version
        private int _position;

        public void Load(Dictionary<string, StoredValue> target)
        {
            if (!Take(HeaderLength).StartsWith("REDIS"u8)) throw new InvalidDataException("not an RDB file");

            long? expiryMs = null;
            while (true)
            {
                byte opcode = Take(1)[0];
                switch (opcode)
                {
                    case 0xFF: // end
                        return;
                    case 0xFE: // database number
                        ReadLength();
                        break;
                    case 0xFD: // expiry of the next key, in seconds
                        expiryMs = BinaryPrimitives.ReadUInt32LittleEndian(Take(4)) * 1000L;
                        break;
                    case 0xFC: // expiry of the next key, in milliseconds
                        expiryMs = BinaryPrimitives.ReadInt64LittleEndian(Take(8));
                        break;
                    case 0xFB: // number of keys, and of keys that expire
                        ReadLength();
                        ReadLength();
                        break;
                    case 0xFA: // metadata name and value
                        ReadString();
                        ReadString();
                        break;
                    case 0xF9: // how often the next key was used
                        Take(1);
                        break;
                    case 0xF8: // how long the next key was idle
                        ReadLength();
                        break;
                    case 0: // string
                        string key = Encoding.Latin1.GetString(ReadString());
                        target[key] = new StoredValue(ReadString(), expiryMs);
                        expiryMs = null;
                        break;
                    default:
                        throw new InvalidDataException($"unsupported RDB value type {opcode}; only strings can be loaded");
                }
            }
        }

        private ReadOnlySpan<byte> Take(int count)
        {
            var bytes = data.AsSpan(_position, count);
            _position += count;
            return bytes;
        }

        private int ReadLength()
        {
            byte first = Take(1)[0];
            return (first >> 6) switch
            {
                0 => first & 0x3F,
                1 => ((first & 0x3F) << 8) | Take(1)[0],
                2 when first == 0x80 => checked((int)BinaryPrimitives.ReadUInt32BigEndian(Take(4))),
                2 => checked((int)BinaryPrimitives.ReadUInt64BigEndian(Take(8))),
                _ => throw new InvalidDataException("the RDB data is damaged")
            };
        }

        private byte[] ReadString()
        {
            byte first = data[_position];
            if (first >> 6 != 3) return Take(ReadLength()).ToArray();

            _position++;
            return (first & 0x3F) switch
            {
                0 => Number((sbyte)Take(1)[0]),
                1 => Number(BinaryPrimitives.ReadInt16LittleEndian(Take(2))),
                2 => Number(BinaryPrimitives.ReadInt32LittleEndian(Take(4))),
                3 => ReadCompressed(),
                _ => throw new InvalidDataException("the RDB data is damaged")
            };
        }

        private static byte[] Number(int value) => Encoding.ASCII.GetBytes(value.ToString(CultureInfo.InvariantCulture));

        /// <summary>Reads a string compressed with LZF, which Redis uses for longer values.</summary>
        private byte[] ReadCompressed()
        {
            int compressedLength = ReadLength();
            var output = new byte[ReadLength()];
            ReadOnlySpan<byte> input = Take(compressedLength);
            int i = 0, o = 0;
            while (i < input.Length)
            {
                int control = input[i++];
                if (control < 32)
                {
                    int literal = control + 1;
                    input.Slice(i, literal).CopyTo(output.AsSpan(o));
                    i += literal;
                    o += literal;
                    continue;
                }

                int length = control >> 5;
                if (length == 7) length += input[i++];
                int from = o - ((control & 0x1F) << 8) - input[i++] - 1;
                // The two ranges may overlap, so copy one byte at a time.
                for (int end = o + length + 2; o < end; o++) output[o] = output[from++];
            }
            if (o != output.Length) throw new InvalidDataException("the RDB data is damaged");
            return output;
        }
    }
}
