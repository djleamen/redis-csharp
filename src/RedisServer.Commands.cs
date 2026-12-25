namespace codecrafters_redis;

[Flags]
enum CommandFlags
{
    None = 0,
    /// <summary>Changes data, so clients of a replica may not use it.</summary>
    Write = 1,
    /// <summary>Allowed before authentication.</summary>
    NoAuth = 2,
    /// <summary>Allowed while subscribed to channels.</summary>
    PubSub = 4,
    /// <summary>Runs at once inside MULTI instead of being queued.</summary>
    Transaction = 8,
    /// <summary>Not allowed inside MULTI.</summary>
    NoMulti = 16
}

/// <summary>A command. The argument limits include the command name.</summary>
sealed record Command(Func<Connection, string[], string?> Run, int MinArgs, int MaxArgs, CommandFlags Flags)
{
    public bool Has(CommandFlags flag) => (Flags & flag) != 0;
}

sealed partial class RedisServer
{
    private readonly Dictionary<string, Command> _commands;

    /// <summary>
    /// The single list of supported commands, used for clients, EXEC, replication and the append-only file.
    /// </summary>
    private Dictionary<string, Command> CreateCommands()
    {
        const int any = int.MaxValue;
        const CommandFlags read = CommandFlags.None, write = CommandFlags.Write;
        var commands = new Dictionary<string, Command>();

        void Add(string name, int min, int max, CommandFlags flags, Func<Connection, string[], string?> run) =>
            commands.Add(name, new Command(run, min, max, flags));

        // Connection and server
        Add("PING", 1, 2, CommandFlags.PubSub, Ping);
        Add("ECHO", 2, 2, read, (_, a) => Reply.Bulk(a[1]));
        Add("QUIT", 1, any, CommandFlags.NoAuth | CommandFlags.PubSub | CommandFlags.Transaction, Quit);
        Add("RESET", 1, 1, CommandFlags.NoAuth | CommandFlags.PubSub | CommandFlags.Transaction, Reset);
        Add("SELECT", 2, 2, read, Select);
        Add("INFO", 1, any, read, Info);
        Add("CONFIG", 2, any, read, Config);
        Add("AUTH", 2, 3, CommandFlags.NoAuth | CommandFlags.NoMulti, Auth);
        Add("ACL", 2, any, read, Acl);

        // Keys
        Add("DEL", 2, any, write, Del);
        Add("TYPE", 2, 2, read, Type);
        Add("KEYS", 2, 2, read, Keys);
        Add("FLUSHALL", 1, 2, write, FlushAll);

        // Strings and bitmaps
        Add("SET", 3, any, write, Set);
        Add("GET", 2, 2, read, Get);
        Add("INCR", 2, 2, write, Incr);
        Add("STRLEN", 2, 2, read, StrLen);
        Add("SETBIT", 4, 4, write, SetBit);
        Add("GETBIT", 3, 3, read, GetBit);
        Add("BITCOUNT", 2, 5, read, BitCount);
        Add("BITOP", 4, any, write, BitOp);

        // Lists
        Add("RPUSH", 3, any, write, Push);
        Add("LPUSH", 3, any, write, Push);
        Add("LPOP", 2, 3, write, LPop);
        Add("BLPOP", 3, any, write, BLPop);
        Add("LRANGE", 4, 4, read, LRange);
        Add("LLEN", 2, 2, read, LLen);

        // Sorted sets and geospatial
        Add("ZADD", 4, any, write, ZAdd);
        Add("ZREM", 3, any, write, ZRem);
        Add("ZRANK", 3, 3, read, ZRank);
        Add("ZRANGE", 4, 4, read, ZRange);
        Add("ZCARD", 2, 2, read, ZCard);
        Add("ZSCORE", 3, 3, read, ZScore);
        Add("GEOADD", 5, any, write, GeoAdd);
        Add("GEOPOS", 2, any, read, GeoPos);
        Add("GEODIST", 4, 5, read, GeoDist);
        Add("GEOSEARCH", 8, 8, read, GeoSearch);

        // Streams
        Add("XADD", 5, any, write, XAdd);
        Add("XRANGE", 4, 6, read, XRange);
        Add("XREAD", 4, any, read, XRead);

        // Transactions
        Add("MULTI", 1, 1, CommandFlags.Transaction, Multi);
        Add("EXEC", 1, 1, CommandFlags.Transaction, Exec);
        Add("DISCARD", 1, 1, CommandFlags.Transaction, Discard);
        Add("WATCH", 2, any, CommandFlags.Transaction, Watch);
        Add("UNWATCH", 1, 1, read, (client, _) => { Unwatch(client); return Reply.Ok; });

        // Publish/subscribe
        Add("PUBLISH", 3, 3, read, Publish);
        Add("SUBSCRIBE", 2, any, CommandFlags.PubSub | CommandFlags.NoMulti, Subscribe);
        Add("UNSUBSCRIBE", 1, any, CommandFlags.PubSub | CommandFlags.NoMulti, Unsubscribe);

        // Replication
        Add("REPLCONF", 1, any, CommandFlags.NoMulti, ReplConf);
        Add("PSYNC", 3, 3, CommandFlags.NoMulti, PSync);
        Add("WAIT", 3, 3, read, Wait);

        return commands;
    }

    private static string Ping(Connection client, string[] args)
    {
        string? message = args.Length > 1 ? args[1] : null;
        if (client.Channels.Count > 0) return Reply.BulkArray(["pong", message ?? ""]);
        return message == null ? Reply.Simple("PONG") : Reply.Bulk(message);
    }

    private static string Quit(Connection client, string[] args)
    {
        client.ShouldClose = true;
        return Reply.Ok;
    }

    private string Reset(Connection client, string[] args)
    {
        client.Transaction = null;
        Unwatch(client);
        UnsubscribeAll(client);
        client.IsAuthenticated = _noPassword;
        return Reply.Simple("RESET");
    }

    private static string Select(Connection client, string[] args) =>
        ParseLong(args[1]) == 0 ? Reply.Ok : throw new RedisException("ERR DB index is out of range");

    private string Info(Connection client, string[] args)
    {
        if (args.Length > 1 && args[1].ToLowerInvariant() is not ("replication" or "default" or "all" or "everything"))
            return Reply.Bulk("");
        return Reply.Bulk($"# Replication\r\nrole:{(IsReplica ? "slave" : "master")}\r\n" +
                          $"connected_slaves:{_replicas.Count}\r\n" +
                          $"master_replid:{ReplicationId}\r\nmaster_repl_offset:{_replicationOffset}\r\n");
    }

    private string Config(Connection client, string[] args)
    {
        if (!args[1].Equals("GET", StringComparison.OrdinalIgnoreCase) || args.Length < 3)
            throw new RedisException("ERR only CONFIG GET is supported");

        (string Name, string Value)[] settings =
        [
            ("port", _options.Port.ToString()),
            ("dir", _options.Dir),
            ("dbfilename", _options.DbFilename),
            ("appendonly", _options.AppendOnly ? "yes" : "no"),
            ("appenddirname", _options.AppendDirName),
            ("appendfilename", _options.AppendFilename),
            ("appendfsync", _options.AppendFsync)
        ];
        return Reply.BulkArray([.. settings
            .Where(s => args.Skip(2).Any(pattern => Glob.IsMatch(pattern.ToLowerInvariant(), s.Name)))
            .SelectMany(s => new[] { s.Name, ToText(System.Text.Encoding.UTF8.GetBytes(s.Value)) })]);
    }

    private string Del(Connection client, string[] args)
    {
        string[] existing = [.. args.Skip(1).Distinct().Where(key => Lookup(key) != null)];
        foreach (string key in existing) Delete(key);
        return Reply.Integer(existing.Length);
    }

    private string Type(Connection client, string[] args) => Reply.Simple(Lookup(args[1])?.Data switch
    {
        null => "none",
        byte[] => "string",
        Deque<string> => "list",
        SortedSetValue => "zset",
        _ => "stream"
    });

    private string Keys(Connection client, string[] args) => Reply.BulkArray(
        [.. _data.Keys.Where(key => Glob.IsMatch(args[1], key)).ToList().Where(key => Lookup(key) != null)]);

    private string FlushAll(Connection client, string[] args)
    {
        foreach (Connection watcher in _data.Keys.Where(_watchers.ContainsKey).SelectMany(key => _watchers[key]))
            watcher.WatchedKeyChanged = true;
        _data.Clear();
        Log("FLUSHALL");
        return Reply.Ok;
    }
}
