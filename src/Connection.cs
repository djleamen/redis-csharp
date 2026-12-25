using System.Net.Sockets;
using System.Text;
using System.Threading.Channels;

namespace codecrafters_redis;

/// <summary>
/// One client connection and its state. Replies go through a queue that a single task sends, so
/// one slow client cannot hold up the server. Everything except the queue is guarded by the server lock.
/// </summary>
sealed class Connection
{
    private const long MaxUnsentReplies = 1024 * 1024;
    private const long MaxUnsentTotal = 256 * 1024 * 1024;

    private readonly Socket? _socket;
    private readonly Channel<byte[]> _outgoing = Channel.CreateUnbounded<byte[]>(new() { SingleReader = true });
    private readonly Task _sending = Task.CompletedTask;
    private long _unsent;

    public RespReader Reader { get; } = new();

    /// <summary>True for commands that come from the master or the append-only file.</summary>
    public bool IsTrusted { get; }
    public bool IsAuthenticated { get; set; }
    public bool ShouldClose { get; set; }

    /// <summary>Commands queued since MULTI, or null outside a transaction.</summary>
    public List<string[]>? Transaction { get; set; }
    public bool TransactionFailed { get; set; }
    public HashSet<string> WatchedKeys { get; } = [];
    public bool WatchedKeyChanged { get; set; }

    public HashSet<string> Channels { get; } = [];

    /// <summary>Set when the last command has to wait for its reply.</summary>
    public Waiter? Waiter { get; set; }

    public bool IsReplica { get; set; }
    public long ReplicaSent { get; set; }
    public long ReplicaAcked { get; set; }

    public Connection(Socket? socket, bool isTrusted = false)
    {
        _socket = socket;
        IsTrusted = isTrusted;
        if (socket != null) _sending = Task.Run(SendQueuedAsync);
    }

    public void Send(string reply) => Send(Encoding.Latin1.GetBytes(reply));

    public void Send(byte[] data)
    {
        if (_socket == null || data.Length == 0) return;
        if (Interlocked.Add(ref _unsent, data.Length) > MaxUnsentTotal) _socket.Close();
        _outgoing.Writer.TryWrite(data);
    }

    /// <summary>Receives more input. Returns false once the peer has closed the connection.</summary>
    public async Task<bool> ReceiveAsync()
    {
        while (Interlocked.Read(ref _unsent) > MaxUnsentReplies && !_sending.IsCompleted)
            await Task.Delay(5);

        int count = await _socket!.ReceiveAsync(Reader.GetMemory());
        Reader.Advance(count);
        return count > 0;
    }

    /// <summary>Completes if the peer disconnects before sending anything else.</summary>
    public async Task WaitForDisconnectAsync(CancellationToken cancel)
    {
        try
        {
            if (await _socket!.ReceiveAsync(new byte[1], SocketFlags.Peek, cancel) == 0) return;
        }
        catch (SocketException) { return; }
        await Task.Delay(Timeout.Infinite, cancel);
    }

    /// <summary>Sends what is queued, for at most a few seconds, and closes the socket.</summary>
    public async Task CloseAsync()
    {
        _outgoing.Writer.TryComplete();
        await Task.WhenAny(_sending, Task.Delay(TimeSpan.FromSeconds(5)));
        _socket?.Dispose();
    }

    private async Task SendQueuedAsync()
    {
        var batch = new List<ArraySegment<byte>>();
        try
        {
            while (await _outgoing.Reader.WaitToReadAsync())
            {
                batch.Clear();
                long size = 0;
                while (batch.Count < 512 && _outgoing.Reader.TryRead(out byte[]? data))
                {
                    batch.Add(data);
                    size += data.Length;
                }
                await _socket!.SendAsync(batch);
                Interlocked.Add(ref _unsent, -size);
            }
        }
        catch (Exception e) when (e is SocketException or ObjectDisposedException)
        {
            // The peer has gone; the receiving side notices and cleans up.
        }
    }
}

/// <summary>
/// A command waiting for its reply. <paramref name="TryServe"/> returns the reply once it is
/// available. It runs under the server lock, so an element is never taken for a client that timed out.
/// </summary>
sealed record Waiter(Connection Client, string[] Keys, Func<string?> TryServe, TimeSpan Timeout, Func<string> OnTimeout)
{
    public TaskCompletionSource Done { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
}
