package io.github.pukarpuri17.redis;

/** Redis-style glob: * ? [abc] [^a] [a-z] and \ to escape. */
final class Glob {
    private Glob() { }

    static boolean matches(String pattern, String s) {
        return match(pattern, 0, s, 0);
    }

    private static boolean match(String p, int pi, String s, int si) {
        while (pi < p.length()) {
            char c = p.charAt(pi);
            switch (c) {
                case '*' -> {
                    while (pi < p.length() && p.charAt(pi) == '*') pi++;
                    if (pi == p.length()) return true;
                    for (int k = si; k <= s.length(); k++) {
                        if (match(p, pi, s, k)) return true;
                    }
                    return false;
                }
                case '?' -> {
                    if (si >= s.length()) return false;
                    pi++;
                    si++;
                }
                case '[' -> {
                    if (si >= s.length()) return false;
                    int end = classEnd(p, pi);
                    if (end < 0) {   // no closing ']': treat '[' literally
                        if (s.charAt(si) != '[') return false;
                        pi++;
                        si++;
                        continue;
                    }
                    if (!inClass(p, pi + 1, end, s.charAt(si))) return false;
                    pi = end + 1;
                    si++;
                }
                case '\\' -> {
                    if (pi + 1 < p.length()) pi++;
                    if (si >= s.length() || p.charAt(pi) != s.charAt(si)) return false;
                    pi++;
                    si++;
                }
                default -> {
                    if (si >= s.length() || c != s.charAt(si)) return false;
                    pi++;
                    si++;
                }
            }
        }
        return si == s.length();
    }

    private static int classEnd(String p, int open) {
        int i = open + 1;
        if (i < p.length() && p.charAt(i) == '^') i++;
        for (; i < p.length(); i++) {
            char c = p.charAt(i);
            if (c == '\\') i++;
            else if (c == ']') return i;
        }
        return -1;
    }

    private static boolean inClass(String p, int from, int to, char ch) {
        boolean negate = from < to && p.charAt(from) == '^';
        if (negate) from++;
        boolean hit = false;
        for (int i = from; i < to; i++) {
            char c = p.charAt(i);
            if (c == '\\' && i + 1 < to) {
                if (p.charAt(++i) == ch) hit = true;
            } else if (i + 2 < to && p.charAt(i + 1) == '-') {
                char lo = c, hi = p.charAt(i + 2);
                if (lo > hi) { char t = lo; lo = hi; hi = t; }
                if (ch >= lo && ch <= hi) hit = true;
                i += 2;
            } else if (c == ch) {
                hit = true;
            }
        }
        return hit != negate;
    }
}
