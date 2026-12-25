using System.Globalization;

namespace codecrafters_redis;

/// <summary>Geospatial commands. Positions are stored as sorted set scores.</summary>
sealed partial class RedisServer
{
    /// <summary>Implements <c>GEOADD key longitude latitude member [...]</c>.</summary>
    private string GeoAdd(Connection client, string[] args)
    {
        if ((args.Length - 2) % 3 != 0) throw new RedisException(SyntaxError);
        var members = new List<(string, double)>();
        for (int i = 2; i < args.Length; i += 3)
        {
            var (longitude, latitude) = ParsePosition(args[i], args[i + 1]);
            members.Add((args[i + 2], GeoUtils.EncodeGeoHash(longitude, latitude)));
        }
        return AddMembers(args, members);
    }

    private static (double Longitude, double Latitude) ParsePosition(string longitudeArg, string latitudeArg)
    {
        double longitude = ParseDouble(longitudeArg), latitude = ParseDouble(latitudeArg);
        if (Math.Abs(longitude) > 180 || Math.Abs(latitude) > GeoUtils.MaxLatitude)
            throw new RedisException(string.Create(CultureInfo.InvariantCulture,
                $"ERR invalid longitude,latitude pair {longitude:F6},{latitude:F6}"));
        return (longitude, latitude);
    }

    private static double ParseUnit(string unit) => unit.ToLowerInvariant() switch
    {
        "m" => 1,
        "km" => 1000,
        "mi" => 1609.34,
        "ft" => 0.3048,
        _ => throw new RedisException("ERR unsupported unit provided. please use M, KM, FT, MI")
    };

    private string GeoPos(Connection client, string[] args)
    {
        var set = Find<SortedSetValue>(args[1]);
        return Reply.Array([.. args.Skip(2).Select(member =>
        {
            if (set?.Score(member) is not double score) return Reply.NilArray;
            var (longitude, latitude) = GeoUtils.DecodeGeoHash((long)score);
            return Reply.BulkArray([Reply.Number(longitude), Reply.Number(latitude)]);
        })]);
    }

    /// <summary>Implements <c>GEODIST key member member [M|KM|FT|MI]</c>.</summary>
    private string GeoDist(Connection client, string[] args)
    {
        double unit = args.Length > 4 ? ParseUnit(args[4]) : 1;
        var set = Find<SortedSetValue>(args[1]);
        if (set?.Score(args[2]) is not double from || set.Score(args[3]) is not double to) return Reply.Nil;
        double distance = GeoUtils.DistanceMeters(GeoUtils.DecodeGeoHash((long)from), GeoUtils.DecodeGeoHash((long)to));
        return Reply.Bulk((distance / unit).ToString("F4", CultureInfo.InvariantCulture));
    }

    /// <summary>Implements <c>GEOSEARCH key FROMLONLAT longitude latitude BYRADIUS radius unit</c>.</summary>
    private string GeoSearch(Connection client, string[] args)
    {
        if (!args[2].Equals("FROMLONLAT", StringComparison.OrdinalIgnoreCase)
            || !args[5].Equals("BYRADIUS", StringComparison.OrdinalIgnoreCase))
            throw new RedisException("ERR only GEOSEARCH with FROMLONLAT and BYRADIUS is supported");

        var center = ParsePosition(args[3], args[4]);
        double radius = ParseDouble(args[6]) * ParseUnit(args[7]);
        if (radius < 0) throw new RedisException("ERR radius cannot be negative");

        var matches = new List<string>();
        var set = Find<SortedSetValue>(args[1]);
        for (int i = 0; i < (set?.Count ?? 0); i++)
        {
            var (score, member) = set![i];
            if (GeoUtils.DistanceMeters(center, GeoUtils.DecodeGeoHash((long)score)) <= radius) matches.Add(member);
        }
        return Reply.BulkArray(matches);
    }
}
