using System.Globalization;

namespace codecrafters_redis;

sealed partial class RedisServer
{
    /// <summary>Implements <c>SET key value [NX|XX] [GET] [EX|PX|EXAT|PXAT time | KEEPTTL]</c>.</summary>
    private string Set(Connection client, string[] args)
    {
        string key = args[1];
        bool nx = false, xx = false, get = false, keepTtl = false;
        long? expiryMs = null;
        for (int i = 3; i < args.Length; i++)
        {
            string option = args[i].ToUpperInvariant();
            if (option == "NX") nx = true;
            else if (option == "XX") xx = true;
            else if (option == "GET") get = true;
            else if (option == "KEEPTTL") keepTtl = true;
            else if (option is "EX" or "PX" or "EXAT" or "PXAT" && expiryMs == null && i + 1 < args.Length)
                expiryMs = ParseExpiry(option, args[++i]);
            else throw new RedisException(SyntaxError);
        }
        if ((nx && xx) || (keepTtl && expiryMs != null)) throw new RedisException(SyntaxError);

        StoredValue? old = Lookup(key);
        string? previous = get && Find<byte[]>(key) is { } bytes ? ToText(bytes) : null;
        if ((nx && old != null) || (xx && old == null)) return Reply.Bulk(previous);

        if (keepTtl) expiryMs = old?.ExpiryMs;
        _data[key] = new StoredValue(ToBytes(args[2]), expiryMs);

        // The expiry is logged as a point in time, so that replaying it later does not extend it.
        if (expiryMs is long ms) Changed(key, "SET", key, args[2], "PXAT", ms.ToString(CultureInfo.InvariantCulture));
        else Changed(key, "SET", key, args[2]);
        return get ? Reply.Bulk(previous) : Reply.Ok;
    }

    private static long ParseExpiry(string option, string value)
    {
        const string invalid = "ERR invalid expire time in 'set' command";
        long time = ParseLong(value);
        long now = option is "EX" or "PX" ? DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() : 0;
        long unit = option is "EX" or "EXAT" ? 1000 : 1;
        if (time <= 0 || time > (long.MaxValue - now) / unit) throw new RedisException(invalid);
        return now + time * unit;
    }

    private string Get(Connection client, string[] args) =>
        Find<byte[]>(args[1]) is { } value ? Reply.Bulk(ToText(value)) : Reply.Nil;

    private string Incr(Connection client, string[] args)
    {
        string key = args[1];
        byte[]? current = Find<byte[]>(key);
        long value = current == null ? 0 : ParseLong(ToText(current));
        if (value == long.MaxValue) throw new RedisException("ERR increment or decrement would overflow");

        value++;
        _data[key] = new StoredValue(ToBytes(value.ToString(CultureInfo.InvariantCulture)), Lookup(key)?.ExpiryMs);
        Changed(key, args);
        return Reply.Integer(value);
    }

    private string StrLen(Connection client, string[] args) => Reply.Integer(Find<byte[]>(args[1])?.Length ?? 0);
}
