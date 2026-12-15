package io.github.pukarpuri17.redis;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertEquals;

class GlobTest {

    @ParameterizedTest(name = "{0} vs {1} -> {2}")
    @CsvSource({
            "*,anything,true",
            "user:*,user:42,true",
            "user:*,session:42,false",
            "h?llo,hello,true",
            "h?llo,hllo,false",
            "h[ae]llo,hallo,true",
            "h[ae]llo,hillo,false",
            "h[^e]llo,hallo,true",
            "h[^e]llo,hello,false",
            "key[0-9],key7,true",
            "key[0-9],keyx,false",
            "a*b*c,axxbyyc,true",
            "a*b*c,axxbyy,false",
            "\\*,*,true",
            "\\*,x,false",
            "[abc,[abc,true",
            "'',x,false",
    })
    void matchesLikeRedis(String pattern, String s, boolean expected) {
        assertEquals(expected, Glob.matches(pattern, s));
    }
}
