/**
 * Redis - A Redis-compatible server in C#
 * From CodeCrafters.io build-your-own-redis (C#)
 *
 * Entry point: parses command-line arguments and starts the server.
 */

using System.Net.Sockets;
using codecrafters_redis;

try
{
    await new RedisServer(ParseOptions(args)).RunAsync();
    return 0;
}
catch (Exception e) when (e is ArgumentException or InvalidDataException or IOException
                              or UnauthorizedAccessException or SocketException)
{
    Console.Error.WriteLine($"Cannot start: {e.Message}");
    return 1;
}

static RedisServerOptions ParseOptions(string[] args)
{
    var options = new RedisServerOptions();
    for (int i = 0; i < args.Length;)
    {
        string name = args[i++];
        var values = new List<string>();
        while (i < args.Length && !args[i].StartsWith("--")) values.Add(args[i++]);
        string value = string.Join(' ', values);

        options = name switch
        {
            "--port" => options with { Port = ParsePort(value) },
            "--replicaof" => options with { ReplicaOf = ParseReplicaOf(value) },
            "--dir" => options with { Dir = value },
            "--dbfilename" => options with { DbFilename = value },
            "--appendonly" => options with { AppendOnly = OneOf(name, value, "yes", "no") == "yes" },
            "--appenddirname" => options with { AppendDirName = value },
            "--appendfilename" => options with { AppendFilename = value },
            "--appendfsync" => options with { AppendFsync = OneOf(name, value, "always", "everysec", "no") },
            _ => Ignore(options, name)
        };
    }
    return options;
}

static RedisServerOptions Ignore(RedisServerOptions options, string name)
{
    Console.Error.WriteLine($"Ignoring unknown option '{name}'");
    return options;
}

static int ParsePort(string value) =>
    ushort.TryParse(value, out ushort port) ? port : throw new ArgumentException($"invalid port '{value}'");

static (string, int) ParseReplicaOf(string value)
{
    string[] parts = value.Split(' ', StringSplitOptions.RemoveEmptyEntries);
    return parts.Length == 2
        ? (parts[0], ParsePort(parts[1]))
        : throw new ArgumentException("--replicaof needs a host and a port");
}

static string OneOf(string name, string value, params string[] allowed) =>
    allowed.Contains(value.ToLowerInvariant())
        ? value.ToLowerInvariant()
        : throw new ArgumentException($"{name} must be one of: {string.Join(", ", allowed)}");
