package com.mdahamed.urlshortener.service;

/**
 * Collision-safe short code generation: Base62 encoding of a monotonically
 * increasing DB sequence value (short_urls_id_seq). Because the input is a
 * unique sequence value, the output is guaranteed unique without needing a
 * random-retry-on-collision loop.
 */
public final class Base62Encoder {

    private static final String ALPHABET = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    private static final int BASE = ALPHABET.length();

    private Base62Encoder() {
    }

    public static String encode(long value) {
        if (value == 0) {
            return String.valueOf(ALPHABET.charAt(0));
        }
        StringBuilder sb = new StringBuilder();
        long v = value;
        while (v > 0) {
            int rem = (int) (v % BASE);
            sb.append(ALPHABET.charAt(rem));
            v /= BASE;
        }
        return sb.reverse().toString();
    }

    public static long decode(String code) {
        long result = 0;
        for (char c : code.toCharArray()) {
            int digit = ALPHABET.indexOf(c);
            if (digit < 0) {
                throw new IllegalArgumentException("Invalid base62 character: " + c);
            }
            result = result * BASE + digit;
        }
        return result;
    }
}
