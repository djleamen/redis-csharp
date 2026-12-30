namespace codecrafters_redis;

sealed partial class RedisServer
{
    private readonly Dictionary<string, HashSet<Connection>> _subscribers = [];

    private string Publish(Connection client, string[] args)
    {
        if (!_subscribers.TryGetValue(args[1], out HashSet<Connection>? subscribers)) return Reply.Integer(0);
        byte[] message = ToBytes(Reply.BulkArray(["message", args[1], args[2]]));
        foreach (Connection subscriber in subscribers) subscriber.Send(message);
        return Reply.Integer(subscribers.Count);
    }

    /// <summary>Sends one confirmation for each channel.</summary>
    private string Subscribe(Connection client, string[] args) => string.Concat(args.Skip(1).Select(channel =>
    {
        client.Channels.Add(channel);
        if (!_subscribers.TryGetValue(channel, out HashSet<Connection>? subscribers))
            _subscribers[channel] = subscribers = [];
        subscribers.Add(client);
        return Reply.Array([Reply.Bulk("subscribe"), Reply.Bulk(channel), Reply.Integer(client.Channels.Count)]);
    }));

    /// <summary>Leaves the given channels, or all of them if none are given.</summary>
    private string Unsubscribe(Connection client, string[] args)
    {
        string?[] channels = args.Length > 1 ? args[1..] : [.. client.Channels];
        if (channels.Length == 0) channels = [null];
        return string.Concat(channels.Select(channel =>
        {
            if (channel != null) Leave(client, channel);
            return Reply.Array([Reply.Bulk("unsubscribe"), Reply.Bulk(channel), Reply.Integer(client.Channels.Count)]);
        }));
    }

    private void UnsubscribeAll(Connection client)
    {
        foreach (string channel in client.Channels.ToList()) Leave(client, channel);
    }

    private void Leave(Connection client, string channel)
    {
        if (!client.Channels.Remove(channel)) return;
        _subscribers[channel].Remove(client);
        if (_subscribers[channel].Count == 0) _subscribers.Remove(channel);
    }
}
