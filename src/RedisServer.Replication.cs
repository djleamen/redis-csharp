using System.Globalization;
using System.Net.Sockets;

namespace codecrafters_redis;

sealed partial class RedisServer
{
    private const string ReplicationId = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
    /// <summary>A snapshot without keys. The checksum is 0, which tells Redis not to verify it.</summary>
    private static readonly byte[] EmptyRdb = [.. "REDIS0009"u8, 0xFF, .. new byte[8]];

    private readonly List<Connection> _replicas = [];
    private readonly List<Waiter> _ackWaiters = [];

    /// <summary>Bytes of writes sent to replicas (on a master) or received (on a replica).</summary>
    private long _replicationOffset;

    // ── Master ───────────────────────────────────────────────────────────────

    private string? ReplConf(Connection client, string[] args)
    {
        if (args.Length < 3 || !args[1].Equals("ACK", StringComparison.OrdinalIgnoreCase)) return Reply.Ok;
        client.ReplicaAcked = ParseLong(args[2]);
        Serve([.. _ackWaiters]);
        return null;
    }

    /// <summary>
    /// Starts replication. The replica gets an empty RDB file, then the existing data as commands,
    /// and then every later write. All of this happens under the lock, so no write is missed.
    /// </summary>
    private string? PSync(Connection client, string[] args)
    {
        client.Send($"+FULLRESYNC {ReplicationId} 0\r\n${EmptyRdb.Length}\r\n");
        client.Send(EmptyRdb);
        client.IsReplica = true;
        _replicas.Add(client);
        foreach (string[] command in Snapshot()) SendToReplica(client, ToBytes(Reply.BulkArray(command)));
        return null;
    }

    private static void SendToReplica(Connection replica, byte[] bytes)
    {
        replica.Send(bytes);
        replica.ReplicaSent += bytes.Length;
    }

    private void SendToReplicas(byte[] bytes)
    {
        if (_replicas.Count == 0) return;
        foreach (Connection replica in _replicas) SendToReplica(replica, bytes);
        if (!IsReplica) _replicationOffset += bytes.Length;
    }

    /// <summary>
    /// Implements <c>WAIT replicas milliseconds</c>: waits until enough replicas have confirmed
    /// everything sent so far, and returns how many have.
    /// </summary>
    private string? Wait(Connection client, string[] args)
    {
        long wanted = ParseLong(args[1]);
        TimeSpan timeout = ParseTimeout(ParseLong(args[2], "ERR timeout is not an integer or out of range"));

        // Replicas join at different times, so each has its own offset to reach.
        List<(Connection Replica, long Offset)> targets = [.. _replicas.Select(r => (r, r.ReplicaSent))];
        int CountAcked() => targets.Count(t => t.Replica.ReplicaAcked >= t.Offset);

        if (CountAcked() >= wanted || _transactionLog != null) return Reply.Integer(CountAcked());

        byte[] getAck = ToBytes(Reply.BulkArray(["REPLCONF", "GETACK", "*"]));
        foreach (Connection replica in _replicas) SendToReplica(replica, getAck);

        client.Waiter = new Waiter(client, [], () => CountAcked() >= wanted ? Reply.Integer(CountAcked()) : null,
            timeout, () => Reply.Integer(CountAcked()));
        _ackWaiters.Add(client.Waiter);
        return null;
    }

    // ── Replica ──────────────────────────────────────────────────────────────

    /// <summary>Follows the master, and connects again whenever the connection fails.</summary>
    private async Task FollowMasterAsync(string host, int port)
    {
        string? lastError = null;
        while (true)
        {
            try
            {
                await ReplicateAsync(host, port);
            }
            catch (Exception e) when (e is SocketException or IOException or InvalidDataException or ProtocolException)
            {
                if (e.Message != lastError) Console.Error.WriteLine($"Replication from {host}:{port} stopped: {e.Message}");
                lastError = e.Message;
            }
            await Task.Delay(TimeSpan.FromSeconds(1));
        }
    }

    private async Task ReplicateAsync(string host, int port)
    {
        using var tcp = new TcpClient { NoDelay = true };
        await tcp.ConnectAsync(host, port);
        var master = new Connection(tcp.Client, isTrusted: true);
        try
        {
            await AskAsync(master, "PING");
            await AskAsync(master, "REPLCONF", "listening-port", _options.Port.ToString(CultureInfo.InvariantCulture));
            await AskAsync(master, "REPLCONF", "capa", "psync2");
            string[] resync = (await AskAsync(master, "PSYNC", "?", "-1")).Split(' ');
            if (resync.Length != 3 || resync[0] != "+FULLRESYNC" || !long.TryParse(resync[2], out long offset))
                throw new IOException("unexpected reply to PSYNC");

            LoadFromMaster(await ReceiveRdbAsync(master), offset);

            do
            {
                while (master.Reader.TryReadCommand(out string[] args, out int size)) Apply(master, args, size);
            } while (await master.ReceiveAsync());
            throw new IOException("the master closed the connection");
        }
        finally
        {
            await master.CloseAsync();
        }
    }

    private void Apply(Connection master, string[] args, int size)
    {
        if (args.Length > 1 && args[0].Equals("REPLCONF", StringComparison.OrdinalIgnoreCase)
            && args[1].Equals("GETACK", StringComparison.OrdinalIgnoreCase))
        {
            // The reported offset does not include the GETACK command itself.
            master.Send(Reply.BulkArray(["REPLCONF", "ACK", _replicationOffset.ToString(CultureInfo.InvariantCulture)]));
        }
        else
        {
            Handle(master, args);
        }
        lock (_lock) _replicationOffset += size;
    }

    /// <summary>Replaces all data with the snapshot that the master sent.</summary>
    private void LoadFromMaster(byte[] rdb, long offset)
    {
        var received = new Dictionary<string, StoredValue>();
        RdbLoader.Load(rdb, received);
        lock (_lock)
        {
            if (_data.Count > 0) FlushAll(_client, []);
            foreach (var (key, value) in received) _data[key] = value;
            foreach (string[] command in Snapshot()) Log(command);
            _replicationOffset = offset;
        }
    }

    private static async Task<string> AskAsync(Connection master, params string[] command)
    {
        master.Send(Reply.BulkArray(command));
        string reply = await ReceiveLineAsync(master);
        return reply.StartsWith('-') ? throw new IOException($"the master replied {reply}") : reply;
    }

    private static async Task<string> ReceiveLineAsync(Connection master)
    {
        string line;
        while (!master.Reader.TryReadLine(out line))
            if (!await master.ReceiveAsync()) throw new IOException("the master closed the connection");
        // While Redis prepares a snapshot, it sends newlines to keep the connection open.
        return line.TrimStart('\n');
    }

    private static async Task<byte[]> ReceiveRdbAsync(Connection master)
    {
        string header = await ReceiveLineAsync(master);
        if (!header.StartsWith('$') || !int.TryParse(header.AsSpan(1), out int length) || length < 0)
            throw new IOException("unexpected snapshot from the master");
        byte[] rdb;
        while (!master.Reader.TryReadBytes(length, out rdb))
            if (!await master.ReceiveAsync()) throw new IOException("the master closed the connection");
        return rdb;
    }
}
