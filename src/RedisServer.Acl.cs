using System.Security.Cryptography;

namespace codecrafters_redis;

sealed partial class RedisServer
{
    private const string DefaultUser = "default";

    private readonly HashSet<string> _passwordHashes = [];
    private volatile bool _noPassword = true;

    private string Auth(Connection client, string[] args)
    {
        if (args.Length == 2 && _noPassword)
            throw new RedisException("ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?");

        string user = args.Length == 3 ? args[1] : DefaultUser;
        if (user != DefaultUser || !(_noPassword || _passwordHashes.Contains(HashPassword(args[^1]))))
            throw new RedisException("WRONGPASS invalid username-password pair or user is disabled.");
        client.IsAuthenticated = true;
        return Reply.Ok;
    }

    private string Acl(Connection client, string[] args) => args[1].ToUpperInvariant() switch
    {
        "WHOAMI" => Reply.Bulk(DefaultUser),
        "GETUSER" when args.Length == 3 => GetUser(args[2]),
        "SETUSER" when args.Length >= 3 => SetUser(args),
        _ => throw new RedisException("ERR unknown ACL subcommand or wrong number of arguments")
    };

    private string GetUser(string user)
    {
        if (user != DefaultUser) return Reply.NilArray;
        return Reply.Array(
        [
            Reply.Bulk("flags"), Reply.BulkArray(_noPassword ? ["nopass"] : []),
            Reply.Bulk("passwords"), Reply.BulkArray(_passwordHashes)
        ]);
    }

    private string SetUser(string[] args)
    {
        if (args[2] != DefaultUser) throw new RedisException("ERR only the default user is supported");

        // Check every rule first, so that a bad one changes nothing.
        string[] rules = args[3..];
        foreach (string rule in rules)
            if (!rule.StartsWith('>') && rule.ToLowerInvariant() is not
                    ("nopass" or "resetpass" or "on" or "~*" or "allkeys" or "&*" or "allchannels" or "+@all" or "allcommands"))
                throw new RedisException($"ERR Error in ACL SETUSER modifier '{Shorten(rule)}': not supported");

        foreach (string rule in rules)
        {
            if (rule.StartsWith('>'))
            {
                _passwordHashes.Add(HashPassword(rule[1..]));
                _noPassword = false;
            }
            else if (rule.ToLowerInvariant() is "nopass" or "resetpass")
            {
                _passwordHashes.Clear();
                _noPassword = rule.Equals("nopass", StringComparison.OrdinalIgnoreCase);
            }
        }
        return Reply.Ok;
    }

    /// <summary>Hashes a password as Redis does; ACL GETUSER returns these hashes.</summary>
    private static string HashPassword(string password) =>
        Convert.ToHexStringLower(SHA256.HashData(ToBytes(password)));
}
