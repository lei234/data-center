package com.datasync.infra;

import org.junit.jupiter.api.Test;

import javax.crypto.Cipher;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.junit.jupiter.api.Assertions.*;

class CryptoUtilTest {

    private static final String TEST_KEY = "test-secret-key-32-bytes-long!!!";
    private final CryptoUtil cryptoUtil = new CryptoUtil(TEST_KEY);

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

    @Test
    void gcmProducesDifferentCiphertextEachTime() {
        String plaintext = "same-password";
        String encrypted1 = cryptoUtil.encrypt(plaintext);
        String encrypted2 = cryptoUtil.encrypt(plaintext);
        // GCM uses random IV, so ciphertexts should differ
        assertNotEquals(encrypted1, encrypted2);
    }

    @Test
    void decryptWithMigrationHandlesGcmCiphertext() {
        String original = "test-password";
        String encrypted = cryptoUtil.encrypt(original);
        String decrypted = cryptoUtil.decryptWithMigration(encrypted);
        assertEquals(original, decrypted);
    }

    @Test
    void decryptWithMigrationHandlesLegacyEcbCiphertext() {
        String original = "legacy-password";
        String encrypted = encryptLegacy(original);

        // decrypt (GCM) should fail
        assertThrows(RuntimeException.class, () -> cryptoUtil.decrypt(encrypted));

        // decryptWithMigration should fall back to ECB
        String decrypted = cryptoUtil.decryptWithMigration(encrypted);
        assertEquals(original, decrypted);
    }

    @Test
    void needsMigrationReturnsFalseForGcmCiphertext() {
        String encrypted = cryptoUtil.encrypt("test");
        assertFalse(cryptoUtil.needsMigration(encrypted));
    }

    @Test
    void needsMigrationReturnsTrueForLegacyEcbCiphertext() {
        String encrypted = encryptLegacy("legacy-data");
        assertTrue(cryptoUtil.needsMigration(encrypted));
    }

    /**
     * Generates legacy AES/ECB/PKCS5Padding ciphertext for migration testing.
     */
    private String encryptLegacy(String plainText) {
        try {
            byte[] keyBytes = TEST_KEY.getBytes(StandardCharsets.UTF_8);
            SecretKeySpec key = new SecretKeySpec(keyBytes, "AES");
            Cipher cipher = Cipher.getInstance("AES/ECB/PKCS5Padding");
            cipher.init(Cipher.ENCRYPT_MODE, key);
            byte[] encrypted = cipher.doFinal(plainText.getBytes(StandardCharsets.UTF_8));
            return Base64.getEncoder().encodeToString(encrypted);
        } catch (Exception e) {
            throw new RuntimeException("Test helper failed to encrypt", e);
        }
    }
}
