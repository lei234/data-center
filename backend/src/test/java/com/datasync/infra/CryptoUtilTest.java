package com.datasync.infra;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class CryptoUtilTest {

    private final CryptoUtil cryptoUtil = new CryptoUtil("test-secret-key-32-bytes-long!!!");

    @Test
    void encryptAndDecrypt() {
        String original = "my-password-123";
        String encrypted = cryptoUtil.encrypt(original);
        String decrypted = cryptoUtil.decrypt(encrypted);
        assertEquals(original, decrypted);
    }

    @Test
    void encryptedTextDiffersFromOriginal() {
        String original = "my-password-123";
        String encrypted = cryptoUtil.encrypt(original);
        assertNotEquals(original, encrypted);
    }

    @Test
    void constructorRejectsShortKey() {
        assertThrows(IllegalArgumentException.class, () -> new CryptoUtil("short"));
    }
}
