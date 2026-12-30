namespace codecrafters_redis;

sealed partial class RedisServer
{
    /// <summary>Implements <c>ZADD key score member [score member ...]</c>.</summary>
    private string ZAdd(Connection client, string[] args)
    {
        if (args.Length % 2 != 0) throw new RedisException(SyntaxError);
        var members = new List<(string, double)>();
        for (int i = 2; i < args.Length; i += 2) members.Add((args[i + 1], ParseDouble(args[i])));
        return AddMembers(args, members);
    }

    /// <summary>Adds members that were already checked, and returns how many are new.</summary>
    private string AddMembers(string[] args, List<(string Member, double Score)> members)
    {
        var set = FindOrCreate<SortedSetValue>(args[1]);
        int added = members.Count(m => set.Set(m.Member, m.Score));
        Changed(args[1], args);
        return Reply.Integer(added);
    }

    private string ZRem(Connection client, string[] args)
    {
        string key = args[1];
        if (Find<SortedSetValue>(key) is not { } set) return Reply.Integer(0);
        int removed = args.Skip(2).Count(set.Remove);
        if (set.Count == 0) _data.Remove(key);
        if (removed > 0) Changed(key, args);
        return Reply.Integer(removed);
    }

    private string ZRank(Connection client, string[] args) =>
        Find<SortedSetValue>(args[1])?.Rank(args[2]) is int rank ? Reply.Integer(rank) : Reply.Nil;

    private string ZScore(Connection client, string[] args) =>
        Find<SortedSetValue>(args[1])?.Score(args[2]) is double score ? Reply.Bulk(Reply.Number(score)) : Reply.Nil;

    private string ZCard(Connection client, string[] args) =>
        Reply.Integer(Find<SortedSetValue>(args[1])?.Count ?? 0);

    /// <summary>Implements ZRANGE by index.</summary>
    private string ZRange(Connection client, string[] args)
    {
        var set = Find<SortedSetValue>(args[1]);
        var (start, length) = ParseRange(args[2], args[3], set?.Count ?? 0);
        return Reply.BulkArray([.. Enumerable.Range(start, length).Select(rank => set![rank].Member)]);
    }
}
