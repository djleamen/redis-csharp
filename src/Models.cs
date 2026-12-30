namespace codecrafters_redis;

/// <summary>
/// The value of a key: <c>byte[]</c> (string), <see cref="Deque{T}"/> (list),
/// <see cref="SortedSetValue"/> or <see cref="StreamValue"/>.
/// </summary>
sealed record StoredValue(object Data, long? ExpiryMs = null)
{
    public bool IsExpired => ExpiryMs <= DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
}

/// <summary>The ID of a stream entry: a millisecond timestamp and a sequence number.</summary>
readonly record struct StreamId(ulong Ms, ulong Seq) : IComparable<StreamId>
{
    public static readonly StreamId Max = new(ulong.MaxValue, ulong.MaxValue);

    public int CompareTo(StreamId other) => (Ms, Seq).CompareTo((other.Ms, other.Seq));
    public override string ToString() => $"{Ms}-{Seq}";
}

/// <summary>A stream entry. <paramref name="Fields"/> alternates names and values.</summary>
record StreamEntry(StreamId Id, string[] Fields);

/// <summary>A stream: entries in ascending ID order.</summary>
sealed class StreamValue
{
    public List<StreamEntry> Entries { get; } = [];
    public StreamId LastId => Entries.Count > 0 ? Entries[^1].Id : default;

    /// <summary>Returns up to <paramref name="count"/> entries from <paramref name="first"/> to <paramref name="last"/>.</summary>
    public List<StreamEntry> Range(StreamId first, StreamId last, int count = int.MaxValue)
    {
        int low = 0, high = Entries.Count;
        while (low < high)
        {
            int middle = (low + high) / 2;
            if (Entries[middle].Id.CompareTo(first) < 0) low = middle + 1;
            else high = middle;
        }

        var result = new List<StreamEntry>();
        for (int i = low; i < Entries.Count && result.Count < count && Entries[i].Id.CompareTo(last) <= 0; i++)
            result.Add(Entries[i]);
        return result;
    }
}

/// <summary>
/// A sorted set: scores by member, plus the members ordered by score and then by name.
/// Both score lookups and rank lookups avoid scanning the set.
/// </summary>
sealed class SortedSetValue
{
    private static readonly Comparer<(double Score, string Member)> Order = Comparer<(double Score, string Member)>.Create(
        (a, b) => a.Score.CompareTo(b.Score) is var c && c != 0 ? c : string.CompareOrdinal(a.Member, b.Member));

    private readonly Dictionary<string, double> _scores = [];
    private readonly List<(double Score, string Member)> _ordered = [];

    public int Count => _ordered.Count;
    public (double Score, string Member) this[int rank] => _ordered[rank];
    public double? Score(string member) => _scores.TryGetValue(member, out double score) ? score : null;

    /// <summary>Adds or moves a member. Returns whether it is new.</summary>
    public bool Set(string member, double score)
    {
        bool isNew = !Remove(member);
        _scores[member] = score;
        _ordered.Insert(~_ordered.BinarySearch((score, member), Order), (score, member));
        return isNew;
    }

    public bool Remove(string member)
    {
        if (Rank(member) is not int rank) return false;
        _ordered.RemoveAt(rank);
        return _scores.Remove(member);
    }

    public int? Rank(string member) =>
        _scores.TryGetValue(member, out double score) ? _ordered.BinarySearch((score, member), Order) : null;
}

/// <summary>A list that adds and removes at both ends in constant time.</summary>
sealed class Deque<T>
{
    private T[] _items = new T[4];
    private int _head;

    public int Count { get; private set; }
    public T this[int index] => _items[(_head + index) % _items.Length];

    public void PushBack(T item)
    {
        Grow();
        _items[(_head + Count++) % _items.Length] = item;
    }

    public void PushFront(T item)
    {
        Grow();
        _head = (_head + _items.Length - 1) % _items.Length;
        _items[_head] = item;
        Count++;
    }

    public T PopFront()
    {
        T item = _items[_head];
        _items[_head] = default!;
        _head = (_head + 1) % _items.Length;
        Count--;
        return item;
    }

    private void Grow()
    {
        if (Count < _items.Length) return;
        var items = new T[_items.Length * 2];
        for (int i = 0; i < Count; i++) items[i] = this[i];
        (_items, _head) = (items, 0);
    }
}

/// <summary>Server settings, named after the Redis options that set them.</summary>
record RedisServerOptions
{
    public int Port { get; init; } = 6379;
    public string Dir { get; init; } = Directory.GetCurrentDirectory();
    public string DbFilename { get; init; } = "dump.rdb";
    public (string Host, int Port)? ReplicaOf { get; init; }
    public bool AppendOnly { get; init; }
    public string AppendDirName { get; init; } = "appendonlydir";
    public string AppendFilename { get; init; } = "appendonly.aof";
    public string AppendFsync { get; init; } = "everysec";
}
