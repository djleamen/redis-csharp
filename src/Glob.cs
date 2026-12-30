namespace codecrafters_redis;

/// <summary>Redis glob patterns: <c>*</c>, <c>?</c>, <c>[a-z]</c>, <c>[^x]</c> and backslash escapes.</summary>
static class Glob
{
    public static bool IsMatch(string pattern, string text)
    {
        int p = 0, t = 0;
        int afterStar = -1, starText = 0;
        while (t < text.Length)
        {
            if (p < pattern.Length && pattern[p] == '*')
            {
                (afterStar, starText) = (++p, t);
            }
            else if (p < pattern.Length && MatchOne(pattern, ref p, text[t]))
            {
                t++;
            }
            else if (afterStar >= 0)
            {
                // Let the last star take one more character. Earlier stars never need to change.
                (p, t) = (afterStar, ++starText);
            }
            else
            {
                return false;
            }
        }
        while (p < pattern.Length && pattern[p] == '*') p++;
        return p == pattern.Length;
    }

    /// <summary>Matches one character and moves <paramref name="p"/> past the pattern element used.</summary>
    private static bool MatchOne(string pattern, ref int p, char c)
    {
        char current = pattern[p++];
        if (current == '?') return true;
        if (current == '\\' && p < pattern.Length) return pattern[p++] == c;
        if (current != '[') return current == c;

        bool negate = p < pattern.Length && pattern[p] == '^';
        if (negate) p++;
        bool found = false;
        while (p < pattern.Length && pattern[p] != ']')
        {
            if (pattern[p] == '\\' && p + 1 < pattern.Length) p++;
            char low = pattern[p++], high = low;
            if (p + 1 < pattern.Length && pattern[p] == '-' && pattern[p + 1] != ']')
            {
                high = pattern[p + 1];
                p += 2;
            }
            if (low > high) (low, high) = (high, low);
            found |= c >= low && c <= high;
        }
        if (p < pattern.Length) p++;
        return found != negate;
    }
}
