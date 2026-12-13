using System.Text;

namespace codecrafters_redis;

partial class RedisServer
{
    /// <summary>
    /// Adds or updates each score/member pair of <c>ZADD key score member [score member ...]</c>
    /// in the sorted set stored at <c>parts[1]</c>, creating the set if it does not already exist.
    /// Every score is checked before anything is written, and the reply is the number of
    /// members that were new.
    /// </summary>
    private string ZAdd(string[] parts)
    {
        if (parts.Length < 4 || (parts.Length - 2) % 2 != 0)
            return "-ERR syntax error\r\n";

        string key = parts[1];
        int pairCount = (parts.Length - 2) / 2;
        var scores = new double[pairCount];
        for (int i = 0; i < pairCount; i++)
        {
            if (!double.TryParse(parts[2 + 2 * i], System.Globalization.NumberStyles.Float,
                System.Globalization.CultureInfo.InvariantCulture, out scores[i]))
            {
                return "-ERR value is not a valid float\r\n";
            }
        }

        List<SortedSetEntry> set;
        if (_dataStore.TryGetValue(key, out StoredValue? sv))
        {
            if (sv.SortedSet == null)
                return WrongTypeError;
            set = sv.SortedSet;
        }
        else
        {
            set = new List<SortedSetEntry>();
            _dataStore[key] = new StoredValue(set);
        }

        int added = 0;
        for (int i = 0; i < pairCount; i++)
        {
            string member = parts[3 + 2 * i];
            int index = set.FindIndex(e => e.Member == member);
            if (index >= 0)
                set.RemoveAt(index);
            else
                added++;
            set.Add(new SortedSetEntry(member, scores[i]));
        }

        set.Sort();
        return $":{added}\r\n";
    }

    /// <summary>
    /// Returns the rank (zero-based index) of <paramref name="member"/> in the sorted set
    /// at <paramref name="key"/>, ordered by ascending score.
    /// </summary>
    private string ZRank(string key, string member)
    {
        if (!_dataStore.TryGetValue(key, out StoredValue? sv))
            return "$-1\r\n";

        if (sv.SortedSet == null)
            return WrongTypeError;

        for (int i = 0; i < sv.SortedSet.Count; i++)
            if (sv.SortedSet[i].Member == member)
                return $":{i}\r\n";

        return "$-1\r\n";
    }

    /// <summary>
    /// Returns the members in the sorted set at <paramref name="key"/> within the
    /// specified inclusive index range, ordered by ascending score.
    /// </summary>
    private string ZRange(string key, string startStr, string stopStr)
    {
        if (!int.TryParse(startStr, out int start) || !int.TryParse(stopStr, out int stop))
            return "-ERR value is not an integer or out of range\r\n";

        if (!_dataStore.TryGetValue(key, out StoredValue? sv))
            return "*0\r\n";

        if (sv.SortedSet == null)
            return WrongTypeError;

        int count = sv.SortedSet.Count;
        if (start < 0) start = Math.Max(0, count + start);
        if (stop < 0) stop = Math.Max(0, count + stop);

        if (start >= count || start > stop)
            return "*0\r\n";

        stop = Math.Min(stop, count - 1);

        var sb = new StringBuilder();
        sb.Append($"*{stop - start + 1}\r\n");
        for (int i = start; i <= stop; i++)
            sb.Append($"${Encoding.UTF8.GetByteCount(sv.SortedSet[i].Member)}\r\n{sv.SortedSet[i].Member}\r\n");

        return sb.ToString();
    }

    /// <summary>
    /// Returns the number of members in the sorted set at <paramref name="key"/>.
    /// </summary>
    private string ZCard(string key)
    {
        if (!_dataStore.TryGetValue(key, out StoredValue? sv))
            return ":0\r\n";

        return sv.SortedSet == null
            ? WrongTypeError
            : $":{sv.SortedSet.Count}\r\n";
    }

    /// <summary>
    /// Returns the score of <paramref name="member"/> in the sorted set at <paramref name="key"/>.
    /// </summary>
    private string ZScore(string key, string member)
    {
        if (!_dataStore.TryGetValue(key, out StoredValue? sv))
            return "$-1\r\n";

        if (sv.SortedSet == null)
            return WrongTypeError;

        var entry = sv.SortedSet.FirstOrDefault(e => e.Member == member);
        if (entry == null) return "$-1\r\n";

        string scoreStr = entry.Score.ToString(System.Globalization.CultureInfo.InvariantCulture);
        return $"${Encoding.UTF8.GetByteCount(scoreStr)}\r\n{scoreStr}\r\n";
    }

    /// <summary>
    /// Removes <paramref name="member"/> from the sorted set at <paramref name="key"/>.
    /// Returns 1 if the member was removed, 0 if it did not exist.
    /// </summary>
    private string ZRem(string key, string member)
    {
        if (!_dataStore.TryGetValue(key, out StoredValue? sv))
            return ":0\r\n";

        if (sv.SortedSet == null)
            return WrongTypeError;

        var entry = sv.SortedSet.FirstOrDefault(e => e.Member == member);
        if (entry == null) return ":0\r\n";

        sv.SortedSet.Remove(entry);
        return ":1\r\n";
    }
}
