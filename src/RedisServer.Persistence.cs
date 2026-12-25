using System.Globalization;

namespace codecrafters_redis;

sealed partial class RedisServer
{
    private FileStream? _aof;
    private Timer? _aofTimer;
    private volatile bool _aofNeedsFlush;

    /// <summary>True while saved data is loaded, when nothing must be logged or expired.</summary>
    private bool _loading;

    /// <summary>Collects the writes of a running EXEC, which are logged together.</summary>
    private List<string[]>? _transactionLog;

    // ── Loading ──────────────────────────────────────────────────────────────

    private void LoadData()
    {
        _loading = true;
        string rdb = Path.Combine(_options.Dir, _options.DbFilename);
        if (File.Exists(rdb)) LoadRdb(rdb);
        if (_options.AppendOnly) OpenAof();
        _loading = false;
    }

    private void LoadRdb(string path)
    {
        try
        {
            RdbLoader.Load(File.ReadAllBytes(path), _data);
        }
        catch (InvalidDataException e)
        {
            throw new InvalidDataException($"{path}: {e.Message}");
        }
    }

    /// <summary>Replays the files listed in the manifest and opens the last one for new writes.</summary>
    private void OpenAof()
    {
        string directory = Path.Combine(_options.Dir, _options.AppendDirName);
        Directory.CreateDirectory(directory);

        string manifest = Path.Combine(directory, $"{_options.AppendFilename}.manifest");
        if (!File.Exists(manifest))
            File.WriteAllText(manifest, $"file {_options.AppendFilename}.1.incr.aof seq 1 type i\n");

        // Lines have the form "file <name> seq <number> type <b|i|h>"; h marks files that are no longer used.
        List<string[]> entries = [.. File.ReadLines(manifest).Select(line => line.Split(' '))
            .Where(e => e.Length >= 6 && e[0] == "file" && e[5] is "b" or "i")];
        if (entries.Count == 0 || entries[^1][5] != "i")
            throw new InvalidDataException($"{manifest} does not list an incremental file");

        foreach (string[] entry in entries)
        {
            string path = Path.Combine(directory, entry[1]);
            bool isLast = entry == entries[^1];
            if (!File.Exists(path) && !isLast) throw new InvalidDataException($"{path} is missing");
            if (path.EndsWith(".rdb")) LoadRdb(path);
            else if (File.Exists(path)) ReplayAof(path, isLast);
        }

        _aof = new FileStream(Path.Combine(directory, entries[^1][1]), FileMode.Append, FileAccess.Write,
            FileShare.ReadWrite, bufferSize: 0);
        if (_options.AppendFsync == "everysec")
            _aofTimer = new Timer(_ => FlushAof(), null, TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1));
    }

    /// <summary>
    /// Runs the commands in a file. A crash can leave the last command or transaction incomplete;
    /// if <paramref name="repair"/> is set, that part is cut off so that new writes follow valid data.
    /// </summary>
    private void ReplayAof(string path, bool repair)
    {
        using var file = new FileStream(path, FileMode.Open, repair ? FileAccess.ReadWrite : FileAccess.Read);
        var source = new Connection(null, isTrusted: true);
        long position = 0, complete = 0;
        try
        {
            int read;
            while ((read = file.Read(source.Reader.GetMemory().Span)) > 0)
            {
                source.Reader.Advance(read);
                while (source.Reader.TryReadCommand(out string[] args, out int size))
                {
                    string? reply = Execute(source, args);
                    if (reply?.StartsWith('-') == true)
                        throw new InvalidDataException($"{path}: command at byte {position} failed: {reply.Trim()}");
                    position += size;
                    if (source.Transaction == null) complete = position;
                }
            }
        }
        catch (ProtocolException e)
        {
            throw new InvalidDataException($"{path}: damaged after byte {position}: {e.Message}");
        }

        if (complete == file.Length) return;
        if (!repair) throw new InvalidDataException($"{path}: incomplete after byte {complete}");
        Console.Error.WriteLine($"{path}: removed an incomplete command after byte {complete}");
        file.SetLength(complete);
    }

    // ── Logging writes ───────────────────────────────────────────────────────

    /// <summary>Passes a write on to the append-only file and the replicas.</summary>
    private void Log(params string[] command)
    {
        if (_loading) return;
        if (_transactionLog != null) _transactionLog.Add(command);
        else Emit(Reply.BulkArray(command));
    }

    /// <summary>Logs the writes of one EXEC as a unit, so that a crash cannot leave half of them.</summary>
    private void LogTransaction(List<string[]> commands)
    {
        if (commands.Count == 1) Log(commands[0]);
        else if (commands.Count > 1 && !_loading)
            Emit(string.Concat(commands.Prepend(["MULTI"]).Append(["EXEC"]).Select(Reply.BulkArray)));
    }

    private void Emit(string encoded)
    {
        if (_aof == null && _replicas.Count == 0) return;
        byte[] bytes = ToBytes(encoded);
        if (_aof != null) AppendToAof(bytes);
        SendToReplicas(bytes);
    }

    private void AppendToAof(byte[] bytes)
    {
        try
        {
            _aof!.Write(bytes);
            _aofNeedsFlush = true;
            if (_options.AppendFsync == "always") FlushAof();
        }
        catch (IOException e)
        {
            // The client must not be told that a write is safe when it is not.
            Console.Error.WriteLine($"Cannot write the append-only file, stopping: {e.Message}");
            Environment.Exit(1);
        }
    }

    private void FlushAof()
    {
        if (!_aofNeedsFlush) return;
        _aofNeedsFlush = false;
        try
        {
            RandomAccess.FlushToDisk(_aof!.SafeFileHandle);
        }
        catch (IOException e)
        {
            Console.Error.WriteLine($"Cannot save the append-only file, stopping: {e.Message}");
            Environment.Exit(1);
        }
    }

    /// <summary>Returns commands that recreate the current data.</summary>
    private IEnumerable<string[]> Snapshot()
    {
        foreach (var (key, value) in _data)
        {
            switch (value.Data)
            {
                case byte[] bytes when value.ExpiryMs is long expiryMs:
                    yield return ["SET", key, ToText(bytes), "PXAT", expiryMs.ToString(CultureInfo.InvariantCulture)];
                    break;
                case byte[] bytes:
                    yield return ["SET", key, ToText(bytes)];
                    break;
                case Deque<string> list:
                    foreach (int[] chunk in Enumerable.Range(0, list.Count).Chunk(1000))
                        yield return ["RPUSH", key, .. chunk.Select(i => list[i])];
                    break;
                case SortedSetValue set:
                    foreach (int[] chunk in Enumerable.Range(0, set.Count).Chunk(1000))
                        yield return ["ZADD", key, .. chunk.SelectMany(i => new[] { Reply.Number(set[i].Score), set[i].Member })];
                    break;
                case StreamValue stream:
                    foreach (StreamEntry entry in stream.Entries)
                        yield return ["XADD", key, entry.Id.ToString(), .. entry.Fields];
                    break;
            }
        }
    }
}
