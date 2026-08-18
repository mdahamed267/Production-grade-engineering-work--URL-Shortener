package com.mdahamed.urlshortener.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

class Base62EncoderTest {

    @Test
    void encodesZeroAsFirstAlphabetCharacter() {
        assertThat(Base62Encoder.encode(0)).isEqualTo("0");
    }

    @Test
    void encodeThenDecodeRoundTrips() {
        long[] values = {1, 61, 62, 63, 12345, 999999999L, Long.MAX_VALUE / 2};
        for (long v : values) {
            String encoded = Base62Encoder.encode(v);
            assertThat(Base62Encoder.decode(encoded)).isEqualTo(v);
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {1L, 2L, 100L, 100000L})
    void distinctInputsProduceDistinctCodes(long value) {
        String a = Base62Encoder.encode(value);
        String b = Base62Encoder.encode(value + 1);
        assertThat(a).isNotEqualTo(b);
    }

    @Test
    void producesUrlSafeCharactersOnly() {
        String encoded = Base62Encoder.encode(123456789L);
        assertThat(encoded).matches("[0-9A-Za-z]+");
    }
}
