package io.github.susongyan.redisops.worker.protocol;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * Hand-rolled RDB bytes for the parser tests: a stream builder with the length and string
 * primitives the parser reads, and ziplist / listpack blobs in the encodings of the Redis
 * reference implementations.
 */
final class RdbTestInput {
    private RdbTestInput() {
    }

    /** Hand-rolled RDB byte stream builder with the length/string primitives the parser reads. */
    static final class Rdb {
        private final ByteArrayOutputStream out = new ByteArrayOutputStream();

        Rdb() {
            this(9);
        }

        /** An RDB of {@code rdbVersion} (the number in the header, e.g. 10 for Redis 7.0). */
        Rdb(int rdbVersion) {
            out.writeBytes(String.format("REDIS%04d", rdbVersion).getBytes(StandardCharsets.US_ASCII));
            out.write(254);
            out.write(0); // SELECTDB 0
        }

        byte[] bytes() {
            out.write(255);
            out.writeBytes(new byte[8]); // zero checksum is accepted
            return out.toByteArray();
        }

        /** The bytes written behind the header and the {@code SELECTDB} marker, with no trailer. */
        byte[] raw() {
            byte[] all = out.toByteArray();
            return Arrays.copyOfRange(all, 11, all.length);
        }

        /** Same as {@link #bytes()} but with a real trailer CRC the parser validates. */
        byte[] bytesWithCrc() {
            byte[] all = bytes();
            long crc = RedisCrc64.calculate(Arrays.copyOf(all, all.length - 8));
            for (int i = 0; i < 8; i++)
                all[all.length - 8 + i] = (byte) ((crc >>> (8 * i)) & 0xff);
            return all;
        }

        void expire(long millis) {
            out.write(252);
            writeLongLe(millis);
        }

        @FunctionalInterface
        interface Value {
            void write(Rdb rdb);
        }

        void key(String key, int type, Value value) {
            out.write(type);
            string(key);
            value.write(this);
        }

        void length(long value) {
            if (value < 0)
                throw new IllegalArgumentException();
            if (value < 64) {
                out.write((int) value);
            } else if (value < 16384) {
                out.write(0x40 | (int) (value >> 8));
                out.write((int) (value & 0xFF));
            } else { // 0x80 and then the 32-bit big-endian length
                out.write(0x80);
                writeIntBe((int) value);
            }
        }

        void string(byte[] bytes) {
            length(bytes.length);
            out.writeBytes(bytes);
        }

        void string(String value) {
            string(value.getBytes(StandardCharsets.US_ASCII));
        }

        void writeIntEncodedMember(byte value) {
            out.write(0xC0); // encoded kind 0 = int8
            out.write(value);
        }

        void writeLzfMember(String value) {
            byte[] plain = value.getBytes(StandardCharsets.US_ASCII);
            // literal-only LZF: [control = len-1][bytes] (valid for len <= 32)
            if (plain.length > 32)
                throw new IllegalArgumentException("test LZF only supports short literals");
            out.write(0xC0 | 3); // encoded kind 3 = LZF
            length(plain.length + 1);
            length(plain.length);
            out.write(plain.length - 1);
            out.writeBytes(plain);
        }

        /** Writes {@code plain} as an LZF-encoded string of literal chunks of at most 32 bytes. */
        void writeLzfBlob(byte[] plain) {
            var lzf = new ByteArrayOutputStream();
            for (int i = 0; i < plain.length; i += 32) {
                int take = Math.min(32, plain.length - i);
                lzf.write(take - 1);
                lzf.writeBytes(Arrays.copyOfRange(plain, i, i + take));
            }
            out.write(0xC0 | 3); // encoded kind 3 = LZF
            length(lzf.size());
            length(plain.length);
            out.writeBytes(lzf.toByteArray());
        }

        void write(int b) {
            out.write(b);
        }

        void writeDoubleLe(long bits) {
            writeLongLe(bits);
        }

        void writeLongLe(long value) {
            for (int i = 0; i < 8; i++)
                out.write((int) (value >>> (8 * i)) & 0xff);
        }

        private void writeIntBe(int value) {
            out.write((value >>> 24) & 0xff);
            out.write((value >>> 16) & 0xff);
            out.write((value >>> 8) & 0xff);
            out.write(value & 0xff);
        }
    }

    static byte[] ziplist(String... entries) {
        var body = new ByteArrayOutputStream();
        int lastEntryOffset = 10; // zltail points at the final entry
        for (int i = 0; i < entries.length; i++) {
            byte[] bytes = entries[i].getBytes(StandardCharsets.US_ASCII);
            int prevLen = body.size();
            if (prevLen >= 254)
                throw new UnsupportedOperationException("test ziplists stay small");
            body.write(prevLen);
            if (bytes.length <= 63) {
                body.write(bytes.length);
            } else {
                body.write(0x40 | (bytes.length >> 8));
                body.write(bytes.length & 0xFF);
            }
            body.writeBytes(bytes);
            if (i < entries.length - 1)
                lastEntryOffset += 1 + encLen(entries[i]) + bytes.length;
        }
        body.write(0xFF);
        byte[] zl = new byte[10 + body.size()];
        writeIntLe(zl, 0, zl.length, 4); // zlbytes
        writeIntLe(zl, 4, lastEntryOffset, 4); // zltail
        writeIntLe(zl, 8, entries.length, 2); // zllen
        byte[] entryBytes = body.toByteArray();
        System.arraycopy(entryBytes, 0, zl, 10, entryBytes.length);
        return zl;
    }

    private static int encLen(String entry) {
        return entry.length() <= 63 ? 1 : 2;
    }

    /** A zipmap of field/value pairs, in the layout Redis 2.x writes: count, entries, 0xFF. */
    static byte[] zipmap(String... entries) {
        if (entries.length % 2 != 0)
            throw new IllegalArgumentException("zipmap entries come in field/value pairs");
        var out = new ByteArrayOutputStream();
        out.write(entries.length / 2);
        for (int i = 0; i < entries.length; i += 2) {
            byte[] field = entries[i].getBytes(StandardCharsets.US_ASCII);
            byte[] value = entries[i + 1].getBytes(StandardCharsets.US_ASCII);
            if (field.length >= 254 || value.length >= 254)
                throw new UnsupportedOperationException("test zipmaps stay small");
            out.write(field.length);
            out.writeBytes(field);
            out.write(value.length);
            out.write(0); // the free byte that follows every value length
            out.writeBytes(value);
        }
        out.write(0xFF);
        return out.toByteArray();
    }

    static byte[] listpack(String... entries) {
        var body = new ByteArrayOutputStream();
        for (String entry : entries) {
            byte[] bytes = entry.getBytes(StandardCharsets.US_ASCII);
            int entryLen;
            if (bytes.length < 64) {
                body.write(0x80 | bytes.length);
                entryLen = 1 + bytes.length;
            } else if (bytes.length < 4096) {
                body.write(0xE0 | (bytes.length >> 8));
                body.write(bytes.length & 0xFF);
                entryLen = 2 + bytes.length;
            } else {
                body.write(0xF0);
                writeIntLe(body, bytes.length, 4);
                entryLen = 5 + bytes.length;
            }
            body.writeBytes(bytes);
            body.write(entryLen); // backlen (test entries stay below 127 bytes)
        }
        body.write(0xFF);
        var lp = new ByteArrayOutputStream();
        writeIntLe(lp, 6 + body.size(), 4);
        writeIntLe(lp, entries.length, 2);
        lp.writeBytes(body.toByteArray());
        return lp.toByteArray();
    }

    private static void writeIntLe(ByteArrayOutputStream out, long value, int bytes) {
        for (int i = 0; i < bytes; i++)
            out.write((int) (value >>> (8 * i)) & 0xff);
    }

    private static void writeIntLe(byte[] buf, int pos, long value, int bytes) {
        for (int i = 0; i < bytes; i++)
            buf[pos + i] = (byte) ((value >>> (8 * i)) & 0xff);
    }
}
