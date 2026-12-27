package ua.obs.onboarding.opening;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HexFormat;
import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/** Separate AES-256-GCM key; AAD binds ciphertext to its table purpose and resource id. */
@Component
public class OpeningCrypto {
    private final OpeningProperties properties;
    private final JsonMapper json = JsonMapper.builder().findAndAddModules().build();
    private final SecureRandom random = new SecureRandom();
    public OpeningCrypto(OpeningProperties properties) { this.properties = properties; }
    public boolean configured() {
        try { key(); return properties.enabled(); } catch (OpeningException failure) { return false; }
    }
    private byte[] key() {
        try {
            byte[] bytes = Base64.getDecoder().decode(properties.encryptionKey());
            if (bytes.length != 32) throw new IllegalArgumentException();
            return bytes;
        } catch (RuntimeException failure) { throw new OpeningException(HttpStatus.SERVICE_UNAVAILABLE, "OPENING_ENCRYPTION_UNCONFIGURED"); }
    }
    public byte[] encrypt(Object value, String context) {
        try {
            byte[] nonce = new byte[12]; random.nextBytes(nonce);
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(key(), "AES"), new GCMParameterSpec(128, nonce));
            cipher.updateAAD(context.getBytes(StandardCharsets.UTF_8));
            byte[] ciphertext = cipher.doFinal(json.writeValueAsBytes(value));
            return ByteBuffer.allocate(1 + nonce.length + ciphertext.length).put((byte) 1).put(nonce).put(ciphertext).array();
        } catch (OpeningException failure) { throw failure; }
        catch (Exception failure) { throw new IllegalStateException("OPENING_ENCRYPTION_FAILED", failure); }
    }
    public <T> T decrypt(byte[] ciphertext, String context, Class<T> type) {
        try {
            ByteBuffer buffer = ByteBuffer.wrap(ciphertext);
            if (buffer.get() != 1) throw new IllegalArgumentException();
            byte[] nonce = new byte[12]; buffer.get(nonce);
            byte[] encrypted = new byte[buffer.remaining()]; buffer.get(encrypted);
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(key(), "AES"), new GCMParameterSpec(128, nonce));
            cipher.updateAAD(context.getBytes(StandardCharsets.UTF_8));
            return json.readValue(cipher.doFinal(encrypted), type);
        } catch (OpeningException failure) { throw failure; }
        catch (Exception failure) { throw new IllegalStateException("OPENING_PAYLOAD_INTEGRITY_FAILURE", failure); }
    }
    public String fingerprint(Object value) { return digest(json.writeValueAsBytes(value)); }
    public String index(String value) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256"); mac.init(new SecretKeySpec(key(), "HmacSHA256"));
            return HexFormat.of().formatHex(mac.doFinal(value.getBytes(StandardCharsets.UTF_8)));
        } catch (OpeningException failure) { throw failure; }
        catch (Exception failure) { throw new IllegalStateException("OPENING_INDEX_FAILED", failure); }
    }
    public String token() { byte[] bytes = new byte[32]; random.nextBytes(bytes); return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes); }
    public static String digest(byte[] value) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value)); }
        catch (Exception impossible) { throw new IllegalStateException(impossible); }
    }
    public static String tokenHash(String value) { return digest(value.getBytes(StandardCharsets.UTF_8)); }
}
