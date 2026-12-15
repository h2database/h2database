/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.store.fs.encrypt;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.Random;

import org.h2.security.BlockCipher;
import org.h2.security.CipherFactory;
import org.h2.store.fs.FileUtils;
import org.h2.test.TestBase;

/**
 * Tests reading partial encrypted files.
 */
public class TestFileEncrypt extends TestBase {

    /**
     * Run just this test.
     *
     * @param a ignored
     */
    public static void main(String... a) throws Exception {
        TestBase.createCaller().init().testFromMain();
    }

    @Override
    public void test() throws Exception {
        testXtsDecryptBlocks();
        testUnalignedReads();
    }

    private void testXtsDecryptBlocks() {
        CountingCipher cipher = new CountingCipher(CipherFactory.getBlockCipher("AES"));
        cipher.setKey("0123456789abcdef".getBytes(StandardCharsets.UTF_8));
        XTS xts = new XTS(cipher);

        byte[] plain = new byte[FileEncrypt.BLOCK_SIZE];
        new Random(1).nextBytes(plain);
        byte[] encrypted = plain.clone();
        xts.encrypt(7, FileEncrypt.BLOCK_SIZE, encrypted, 0);

        byte[] partial = encrypted.clone();
        int before = cipher.decryptedBytes;
        xts.decryptBlocks(7, 5, 3, partial, 0);

        assertEquals(3 * BlockCipher.ALIGN, cipher.decryptedBytes - before);
        byte[] expected = encrypted.clone();
        System.arraycopy(plain, 5 * BlockCipher.ALIGN, expected, 5 * BlockCipher.ALIGN, 3 * BlockCipher.ALIGN);
        assertEquals(expected, partial);
    }

    private void testUnalignedReads() throws Exception {
        String dir = getBaseDir() + "/testFileEncrypt";
        String fileName = dir + "/test";
        FileUtils.createDirectories(dir);
        byte[] key = "0123456789abcdef".getBytes(StandardCharsets.UTF_8);
        byte[] plain = new byte[FileEncrypt.BLOCK_SIZE * 5 + 1000];
        new Random(2).nextBytes(plain);

        FileChannel channel = FileChannel.open(Paths.get(fileName), StandardOpenOption.CREATE,
                StandardOpenOption.READ, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING);
        try (FileEncrypt file = new FileEncrypt(fileName, key.clone(), channel)) {
            assertEquals(plain.length, file.write(ByteBuffer.wrap(plain), 0));
        }

        int[][] reads = { { 0, FileEncrypt.BLOCK_SIZE }, { FileEncrypt.BLOCK_SIZE, FileEncrypt.BLOCK_SIZE },
                { 16, 160 }, { 0, 100 }, { FileEncrypt.BLOCK_SIZE - 1, 10 }, { 1000, 5000 },
                { FileEncrypt.BLOCK_SIZE * 2 + 7, FileEncrypt.BLOCK_SIZE * 3 + 123 }, { 0, plain.length } };
        channel = FileChannel.open(Paths.get(fileName), StandardOpenOption.READ);
        try (FileEncrypt file = new FileEncrypt(fileName, key.clone(), channel)) {
            for (int[] read : reads) {
                int position = read[0];
                int len = read[1];
                ByteBuffer dst = ByteBuffer.allocate(len);
                assertEquals(len, file.read(dst, position));
                byte[] actual = new byte[len];
                dst.flip();
                dst.get(actual);
                byte[] expected = new byte[len];
                System.arraycopy(plain, position, expected, 0, len);
                assertEquals(expected, actual);
            }
        }
        FileUtils.delete(fileName);
        FileUtils.delete(dir);
    }

    private static final class CountingCipher implements BlockCipher {

        private final BlockCipher cipher;
        private int decryptedBytes;

        CountingCipher(BlockCipher cipher) {
            this.cipher = cipher;
        }

        @Override
        public void setKey(byte[] key) {
            cipher.setKey(key);
        }

        @Override
        public void encrypt(byte[] bytes, int off, int len) {
            cipher.encrypt(bytes, off, len);
        }

        @Override
        public void decrypt(byte[] bytes, int off, int len) {
            decryptedBytes += len;
            cipher.decrypt(bytes, off, len);
        }

        @Override
        public int getKeyLength() {
            return cipher.getKeyLength();
        }
    }
}
