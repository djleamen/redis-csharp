namespace codecrafters_redis;

sealed partial class RedisServer
{
    private readonly Dictionary<string, HashSet<Connection>> _watchers = [];

    private string Multi(Connection client, string[] args)
    {
        if (client.Transaction != null) throw new RedisException("ERR MULTI calls can not be nested");
        client.Transaction = [];
        client.TransactionFailed = false;
        return Reply.Ok;
    }

    private string Exec(Connection client, string[] args)
    {
        if (client.Transaction is not { } queued) throw new RedisException("ERR EXEC without MULTI");

        // Looking a key up deletes it if it expired, which also counts as a change.
        foreach (string key in client.WatchedKeys.ToList()) Lookup(key);
        bool changed = client.WatchedKeyChanged;
        client.Transaction = null;
        Unwatch(client);

        if (client.TransactionFailed)
            throw new RedisException("EXECABORT Transaction discarded because of previous errors.");
        if (changed) return Reply.NilArray;

        _transactionLog = [];
        try
        {
            return Reply.Array([.. queued.Select(command =>
                Run(_commands[command[0].ToUpperInvariant()], client, command) ?? Reply.Nil)]);
        }
        finally
        {
            List<string[]> log = _transactionLog;
            _transactionLog = null;
            LogTransaction(log);
        }
    }

    private string Discard(Connection client, string[] args)
    {
        if (client.Transaction == null) throw new RedisException("ERR DISCARD without MULTI");
        client.Transaction = null;
        Unwatch(client);
        return Reply.Ok;
    }

    private string Watch(Connection client, string[] args)
    {
        if (client.Transaction != null) throw new RedisException("ERR WATCH inside MULTI is not allowed");
        foreach (string key in args.Skip(1))
        {
            Lookup(key);
            if (!client.WatchedKeys.Add(key)) continue;
            if (!_watchers.TryGetValue(key, out HashSet<Connection>? watchers)) _watchers[key] = watchers = [];
            watchers.Add(client);
        }
        return Reply.Ok;
    }

    private void Unwatch(Connection client)
    {
        foreach (string key in client.WatchedKeys)
            if (_watchers[key].Remove(client) && _watchers[key].Count == 0)
                _watchers.Remove(key);
        client.WatchedKeys.Clear();
        client.WatchedKeyChanged = false;
    }
}
