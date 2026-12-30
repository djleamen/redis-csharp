namespace codecrafters_redis;

sealed partial class RedisServer
{
    /// <summary>Implements RPUSH and LPUSH.</summary>
    private string Push(Connection client, string[] args)
    {
        var list = FindOrCreate<Deque<string>>(args[1]);
        bool toFront = args[0].Equals("LPUSH", StringComparison.OrdinalIgnoreCase);
        foreach (string item in args.AsSpan(2))
        {
            if (toFront) list.PushFront(item);
            else list.PushBack(item);
        }
        Changed(args[1], args);
        return Reply.Integer(list.Count);
    }

    private string LPop(Connection client, string[] args)
    {
        string key = args[1];
        long count = args.Length > 2 ? ParseLong(args[2]) : 1;
        if (count < 0) throw new RedisException("ERR value is out of range, must be positive");
        if (Find<Deque<string>>(key) is not { } list) return args.Length > 2 ? Reply.NilArray : Reply.Nil;

        var popped = new string[Math.Min(count, list.Count)];
        for (int i = 0; i < popped.Length; i++) popped[i] = list.PopFront();
        if (list.Count == 0) _data.Remove(key);
        if (popped.Length > 0) Changed(key, args);
        return args.Length > 2 ? Reply.BulkArray(popped) : Reply.Bulk(popped[0]);
    }

    /// <summary>Implements <c>BLPOP key [key ...] timeout</c>, with the timeout in seconds.</summary>
    private string? BLPop(Connection client, string[] args)
    {
        TimeSpan timeout = ParseTimeout(ParseDouble(args[^1], "ERR timeout is not a float or out of range") * 1000);
        string[] keys = args[1..^1];
        foreach (string key in keys)
        {
            // Reports a wrong type at once, but only if no earlier key can be served.
            if (Find<Deque<string>>(key) != null) break;
        }
        return ReplyOrWait(client, keys, () => PopFirst(keys), timeout);
    }

    private string? PopFirst(string[] keys)
    {
        foreach (string key in keys)
        {
            if (Lookup(key)?.Data is not Deque<string> list) continue;
            string item = list.PopFront();
            if (list.Count == 0) _data.Remove(key);
            Changed(key, "LPOP", key);
            return Reply.BulkArray([key, item]);
        }
        return null;
    }

    private string LRange(Connection client, string[] args)
    {
        var list = Find<Deque<string>>(args[1]);
        var (start, length) = ParseRange(args[2], args[3], list?.Count ?? 0);
        return Reply.BulkArray([.. Enumerable.Range(start, length).Select(i => list![i])]);
    }

    private string LLen(Connection client, string[] args) =>
        Reply.Integer(Find<Deque<string>>(args[1])?.Count ?? 0);
}
