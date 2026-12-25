using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;

namespace codecrafters_redis;

/// <summary>
/// A Redis-compatible in-memory server. Each connection is read by its own task, but commands
/// run one at a time under <see cref="_lock"/>, so every command and every EXEC is atomic.
/// </summary>
/// <remarks>
/// This file holds the connection loop, command dispatch and access to keys. The other
/// <c>RedisServer.*.cs</c> files hold the commands, grouped by area.
/// </remarks>
sealed partial class RedisServer
{
    private const string NotAnInteger = "ERR value is not an integer or out of range";
    private const string NotAFloat = "ERR value is not a valid float";
    private const string SyntaxError = "ERR syntax error";

    private readonly RedisServerOptions _options;
    private readonly Lock _lock = new();
    private readonly Dictionary<string, StoredValue> _data = [];
    private readonly Dictionary<string, List<Waiter>> _waiters = [];
    private readonly Queue<string> _keysToServe = new();

    /// <summary>The connection whose command is running.</summary>
    private Connection _client = new(null);

    private bool IsReplica => _options.ReplicaOf != null;

    public RedisServer(RedisServerOptions options)
    {
        _options = options;
        _commands = CreateCommands();
        LoadData();
    }

    /// <summary>Accepts connections until the process ends.</summary>
    public async Task RunAsync()
    {
        var listener = new TcpListener(IPAddress.Any, _options.Port);
        listener.Start();

        if (_options.ReplicaOf is var (host, port))
            _ = Task.Run(() => FollowMasterAsync(host, port));

        while (true)
        {
            try
            {
                Socket socket = await listener.AcceptSocketAsync();
                socket.NoDelay = true;
                _ = Task.Run(() => ServeClientAsync(new Connection(socket) { IsAuthenticated = _noPassword }));
            }
            catch (SocketException e)
            {
                // For example, too many open files. Existing clients are unaffected.
                Console.Error.WriteLine($"Cannot accept a connection: {e.Message}");
                await Task.Delay(100);
            }
        }
    }

    private async Task ServeClientAsync(Connection client)
    {
        try
        {
            while (!client.ShouldClose && await client.ReceiveAsync())
            {
                while (!client.ShouldClose && client.Reader.TryReadCommand(out string[] args, out _))
                {
                    Handle(client, args);
                    if (client.Waiter != null) await WaitForReplyAsync(client, client.Waiter);
                }
            }
        }
        catch (ProtocolException e)
        {
            client.Send(Reply.Error($"ERR Protocol error: {e.Message}"));
        }
        catch (Exception e) when (e is SocketException or ObjectDisposedException)
        {
            // The client disconnected.
        }
        finally
        {
            lock (_lock)
            {
                Unwatch(client);
                UnsubscribeAll(client);
                _replicas.Remove(client);
            }
            await client.CloseAsync();
        }
    }

    // ── Running commands ─────────────────────────────────────────────────────

    /// <summary>Runs one command from a connection and sends the reply.</summary>
    private void Handle(Connection client, string[] args)
    {
        lock (_lock)
        {
            string? reply = Execute(client, args);
            // Queued under the lock so that, for example, a published message cannot
            // overtake the reply to SUBSCRIBE.
            if (reply != null && !client.IsTrusted && !client.IsReplica) client.Send(reply);
            ServeWaiters();
        }
    }

    /// <summary>
    /// Checks and runs a command, or queues it inside MULTI. Returns the reply, or null if there
    /// is none (yet). The caller holds the lock.
    /// </summary>
    private string? Execute(Connection client, string[] args)
    {
        _client = client;
        string name = args[0].ToUpperInvariant();
        string? error = null;

        if (!_commands.TryGetValue(name, out Command? command))
            error = $"ERR unknown command '{Shorten(args[0])}'";
        else if (args.Length < command.MinArgs || args.Length > command.MaxArgs)
            error = $"ERR wrong number of arguments for '{name.ToLowerInvariant()}' command";
        else if (!client.IsTrusted)
        {
            if (!client.IsAuthenticated && !command.Has(CommandFlags.NoAuth))
                error = "NOAUTH Authentication required.";
            else if (client.Channels.Count > 0 && !command.Has(CommandFlags.PubSub))
                error = $"ERR Can't execute '{name.ToLowerInvariant()}': only SUBSCRIBE / UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context";
            else if (IsReplica && command.Has(CommandFlags.Write))
                error = "READONLY You can't write against a read only replica.";
        }

        if (client.Transaction != null && command?.Has(CommandFlags.Transaction) != true)
        {
            if (error == null && command!.Has(CommandFlags.NoMulti))
                error = "ERR Command not allowed inside a transaction";
            if (error == null)
            {
                client.Transaction.Add(args);
                return Reply.Simple("QUEUED");
            }
            client.TransactionFailed = true;
        }

        return error != null ? Reply.Error(error) : Run(command!, client, args);
    }

    private static string? Run(Command command, Connection client, string[] args)
    {
        try
        {
            return command.Run(client, args);
        }
        catch (RedisException e)
        {
            return Reply.Error(e.Message);
        }
    }

    private static string Shorten(string value) => value.Length <= 128 ? value : value[..128];

    // ── Keys ─────────────────────────────────────────────────────────────────

    /// <summary>
    /// Returns the value of a key, deleting it if it has expired. As in Redis, only the master
    /// expires keys: replicas and the append-only file receive a DEL, so all copies stay equal.
    /// </summary>
    private StoredValue? Lookup(string key)
    {
        if (!_data.TryGetValue(key, out StoredValue? value)) return null;
        if (!value.IsExpired || _loading || _client.IsTrusted) return value;
        if (!IsReplica) Delete(key);
        return null;
    }

    /// <summary>Returns the value of a key as <typeparamref name="T"/>, or null if there is no such key.</summary>
    private T? Find<T>(string key) where T : class
    {
        StoredValue? value = Lookup(key);
        if (value == null) return null;
        return value.Data as T
            ?? throw new RedisException("WRONGTYPE Operation against a key holding the wrong kind of value");
    }

    /// <summary>Like <see cref="Find{T}"/>, but creates the value if there is no such key.</summary>
    private T FindOrCreate<T>(string key) where T : class, new()
    {
        if (Find<T>(key) is T found) return found;
        var created = new T();
        _data[key] = new StoredValue(created);
        return created;
    }

    private void Delete(string key)
    {
        _data.Remove(key);
        Changed(key, "DEL", key);
    }

    /// <summary>
    /// Must be called for every write. Aborts transactions that watch the key, and passes on
    /// <paramref name="command"/>, which must have the same effect whenever it is replayed.
    /// </summary>
    private void Changed(string key, params string[] command)
    {
        if (_watchers.TryGetValue(key, out HashSet<Connection>? watchers))
            foreach (Connection watcher in watchers) watcher.WatchedKeyChanged = true;
        if (_waiters.ContainsKey(key)) _keysToServe.Enqueue(key);
        Log(command);
    }

    // ── Blocking commands ────────────────────────────────────────────────────

    /// <summary>
    /// Returns the reply if it is available, and otherwise makes the client wait for one of
    /// <paramref name="keys"/> to change. Commands inside EXEC never wait.
    /// </summary>
    private string? ReplyOrWait(Connection client, string[] keys, Func<string?> tryServe, TimeSpan? timeout)
    {
        if (tryServe() is string reply) return reply;
        if (timeout == null || _transactionLog != null) return Reply.NilArray;

        client.Waiter = new Waiter(client, [.. keys.Distinct()], tryServe, timeout.Value, () => Reply.NilArray);
        foreach (string key in client.Waiter.Keys)
        {
            if (!_waiters.TryGetValue(key, out List<Waiter>? waiting)) _waiters[key] = waiting = [];
            waiting.Add(client.Waiter);
        }
        return null;
    }

    private void ServeWaiters()
    {
        while (_keysToServe.TryDequeue(out string? key))
            if (_waiters.TryGetValue(key, out List<Waiter>? waiting))
                Serve([.. waiting]);
    }

    /// <summary>Replies to each waiter that can be served, in the order in which they started waiting.</summary>
    private void Serve(List<Waiter> waiting)
    {
        foreach (Waiter waiter in waiting)
        {
            if (waiter.TryServe() is not string reply) continue;
            Remove(waiter);
            waiter.Client.Send(reply);
            waiter.Done.SetResult();
        }
    }

    private void Remove(Waiter waiter)
    {
        waiter.Client.Waiter = null;
        _ackWaiters.Remove(waiter);
        foreach (string key in waiter.Keys)
            if (_waiters.TryGetValue(key, out List<Waiter>? waiting) && waiting.Remove(waiter) && waiting.Count == 0)
                _waiters.Remove(key);
    }

    private async Task WaitForReplyAsync(Connection client, Waiter waiter)
    {
        using var cancel = new CancellationTokenSource();
        Task disconnected = client.WaitForDisconnectAsync(cancel.Token);
        await Task.WhenAny(waiter.Done.Task, Task.Delay(waiter.Timeout, cancel.Token), disconnected);
        bool isGone = disconnected.IsCompletedSuccessfully;
        await cancel.CancelAsync();
        await disconnected.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

        lock (_lock)
        {
            if (waiter.Done.Task.IsCompleted) return;
            Remove(waiter);
            if (isGone) client.ShouldClose = true;
            else client.Send(waiter.OnTimeout());
        }
    }

    // ── Parsing arguments ────────────────────────────────────────────────────

    /// <summary>Parses an integer. Like Redis, rejects forms such as <c>+1</c> and <c>007</c>.</summary>
    private static long ParseLong(string value, string error = NotAnInteger) =>
        long.TryParse(value, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long result)
        && result.ToString(CultureInfo.InvariantCulture) == value
            ? result
            : throw new RedisException(error);

    private static double ParseDouble(string value, string error = NotAFloat)
    {
        string text = value.ToLowerInvariant();
        if (text is "inf" or "+inf") return double.PositiveInfinity;
        if (text == "-inf") return double.NegativeInfinity;
        return double.TryParse(text, NumberStyles.AllowLeadingSign | NumberStyles.AllowDecimalPoint | NumberStyles.AllowExponent,
                   CultureInfo.InvariantCulture, out double result) && double.IsFinite(result)
            ? result
            : throw new RedisException(error);
    }

    /// <summary>Converts a timeout, where 0 means forever.</summary>
    private static TimeSpan ParseTimeout(double milliseconds)
    {
        if (milliseconds < 0) throw new RedisException("ERR timeout is negative");
        if (milliseconds > int.MaxValue) throw new RedisException("ERR timeout is out of range");
        return milliseconds == 0 ? Timeout.InfiniteTimeSpan : TimeSpan.FromMilliseconds(Math.Ceiling(milliseconds));
    }

    /// <summary>
    /// Converts an inclusive range, in which negative indexes count from the end, to a start
    /// and a length that lie within <paramref name="count"/> items.
    /// </summary>
    private static (int Start, int Length) ParseRange(string startArg, string stopArg, long count)
    {
        long start = ParseLong(startArg), stop = ParseLong(stopArg);
        if (start < 0) start = Math.Max(0, start + count);
        if (stop < 0) stop += count;
        stop = Math.Min(stop, count - 1);
        return start > stop ? (0, 0) : ((int)start, (int)(stop - start + 1));
    }

    private static byte[] ToBytes(string value) => Encoding.Latin1.GetBytes(value);
    private static string ToText(byte[] value) => Encoding.Latin1.GetString(value);
}
