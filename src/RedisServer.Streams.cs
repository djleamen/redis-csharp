using System.Globalization;

namespace codecrafters_redis;

sealed partial class RedisServer
{
    private const string InvalidStreamId = "ERR Invalid stream ID specified as stream command argument";

    /// <summary>Implements <c>XADD key id field value [field value ...]</c>.</summary>
    private string XAdd(Connection client, string[] args)
    {
        if (args.Length % 2 == 0) throw new RedisException("ERR wrong number of arguments for 'xadd' command");

        string key = args[1];
        StreamId last = Find<StreamValue>(key)?.LastId ?? default;
        StreamId id = NextStreamId(args[2], last);
        if (id == default) throw new RedisException("ERR The ID specified in XADD must be greater than 0-0");
        if (id.CompareTo(last) <= 0)
            throw new RedisException("ERR The ID specified in XADD is equal or smaller than the target stream top item");

        FindOrCreate<StreamValue>(key).Entries.Add(new StreamEntry(id, args[3..]));
        Changed(key, [args[0], key, id.ToString(), .. args.AsSpan(3)]);
        return Reply.Bulk(id.ToString());
    }

    /// <summary>Works out the ID for a new entry, which may be given as <c>*</c>, <c>ms-*</c> or in full.</summary>
    private static StreamId NextStreamId(string text, StreamId last)
    {
        if (text == "*")
        {
            var now = new StreamId((ulong)DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), 0);
            return now.CompareTo(last) > 0 ? now : last with { Seq = last.Seq + 1 };
        }
        if (!text.EndsWith("-*")) return ParseStreamId(text, 0);

        ulong ms = ParseStreamId(text[..^2], 0).Ms;
        return new StreamId(ms, ms == last.Ms ? last.Seq + 1 : 0);
    }

    /// <summary>Parses <c>ms-seq</c>, or <c>ms</c> with <paramref name="defaultSeq"/>.</summary>
    private static StreamId ParseStreamId(string text, ulong defaultSeq)
    {
        int dash = text.IndexOf('-');
        string ms = dash < 0 ? text : text[..dash];
        ulong seq = defaultSeq;
        if (!ulong.TryParse(ms, NumberStyles.None, CultureInfo.InvariantCulture, out ulong parsedMs)
            || (dash >= 0 && !ulong.TryParse(text.AsSpan(dash + 1), NumberStyles.None, CultureInfo.InvariantCulture, out seq)))
            throw new RedisException(InvalidStreamId);
        return new StreamId(parsedMs, seq);
    }

    /// <summary>Like <see cref="ParseStreamId"/>, but accepts <c>-</c> and <c>+</c> for the lowest and highest ID.</summary>
    private static StreamId ParseRangeId(string text, ulong defaultSeq) => text switch
    {
        "-" => default,
        "+" => StreamId.Max,
        _ => ParseStreamId(text, defaultSeq)
    };

    /// <summary>Implements <c>XRANGE key start end [COUNT count]</c>.</summary>
    private string XRange(Connection client, string[] args)
    {
        StreamId first = ParseRangeId(args[2], 0), last = ParseRangeId(args[3], ulong.MaxValue);
        int count = int.MaxValue;
        if (args.Length > 4)
        {
            if (args.Length != 6 || !args[4].Equals("COUNT", StringComparison.OrdinalIgnoreCase))
                throw new RedisException(SyntaxError);
            count = (int)Math.Clamp(ParseLong(args[5]), 0, int.MaxValue);
        }
        return EncodeEntries(Find<StreamValue>(args[1])?.Range(first, last, count) ?? []);
    }

    /// <summary>
    /// Implements <c>XREAD [COUNT count] [BLOCK milliseconds] STREAMS key [key ...] id [id ...]</c>.
    /// The ID <c>$</c> stands for the last entry at the time of the call.
    /// </summary>
    private string? XRead(Connection client, string[] args)
    {
        int count = int.MaxValue;
        TimeSpan? timeout = null;
        int i = 1;
        for (; i + 1 < args.Length && !args[i].Equals("STREAMS", StringComparison.OrdinalIgnoreCase); i += 2)
        {
            long value = ParseLong(args[i + 1]);
            switch (args[i].ToUpperInvariant())
            {
                case "COUNT": count = value > 0 ? (int)Math.Min(value, int.MaxValue) : int.MaxValue; break;
                case "BLOCK": timeout = ParseTimeout(value); break;
                default: throw new RedisException(SyntaxError);
            }
        }

        string[] rest = i < args.Length ? args[(i + 1)..] : [];
        if (rest.Length == 0) throw new RedisException(SyntaxError);
        if (rest.Length % 2 != 0)
            throw new RedisException("ERR Unbalanced 'xread' list of streams: for each stream key an ID or '$' must be specified.");

        string[] keys = rest[..(rest.Length / 2)];
        StreamId[] after = [.. keys.Zip(rest[keys.Length..], (key, id) =>
        {
            StreamId last = Find<StreamValue>(key)?.LastId ?? default;
            return id == "$" ? last : ParseStreamId(id, 0);
        })];
        return ReplyOrWait(client, keys, () => ReadStreams(keys, after, count), timeout);
    }

    /// <summary>Returns the entries that come after the given IDs, or null if there are none.</summary>
    private string? ReadStreams(string[] keys, StreamId[] after, int count)
    {
        var streams = new List<string>();
        for (int i = 0; i < keys.Length; i++)
        {
            if (after[i] == StreamId.Max || Lookup(keys[i])?.Data is not StreamValue stream) continue;
            StreamId first = after[i].Seq == ulong.MaxValue
                ? new StreamId(after[i].Ms + 1, 0)
                : after[i] with { Seq = after[i].Seq + 1 };
            List<StreamEntry> entries = stream.Range(first, StreamId.Max, count);
            if (entries.Count > 0) streams.Add(Reply.Array([Reply.Bulk(keys[i]), EncodeEntries(entries)]));
        }
        return streams.Count > 0 ? Reply.Array(streams) : null;
    }

    private static string EncodeEntries(List<StreamEntry> entries) =>
        Reply.Array([.. entries.Select(e => Reply.Array([Reply.Bulk(e.Id.ToString()), Reply.BulkArray(e.Fields)]))]);
}
