package ua.obs.onboarding;
import java.nio.charset.StandardCharsets;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.UUID;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.stereotype.Component;
import ua.obs.auth.api.v1.IssueActivationGrantResponse;
@Component
final class ReceiptCodec {
    private final SecretKeySpec key;
    private final SecureRandom random = new SecureRandom();
    ReceiptCodec(OnboardingProperties properties) {
        byte[] decoded;
        try { decoded = Base64.getDecoder().decode(properties.receiptKey()); }
        catch (IllegalArgumentException | NullPointerException ex) { throw new IllegalStateException("onboarding.receipt-key must be base64 AES-256 key"); }
        if (decoded.length != 32) throw new IllegalStateException("onboarding.receipt-key must contain 32 bytes");
        key = new SecretKeySpec(decoded, "AES");
    }
    byte[] seal(UUID workflow, String caller, IssueActivationGrantResponse receipt) {
        byte[] nonce = new byte[12]; random.nextBytes(nonce);
        try {
            var cipher = cipher(Cipher.ENCRYPT_MODE, nonce, workflow, caller);
            byte[] encrypted = cipher.doFinal(receipt.toByteArray());
            return ByteBuffer.allocate(nonce.length + encrypted.length).put(nonce).put(encrypted).array();
        } catch (GeneralSecurityException ex) { throw new IllegalStateException("Receipt encryption failed"); }
    }
    IssueActivationGrantResponse open(UUID workflow, String caller, byte[] encoded) {
        if (encoded.length < 28) throw new IllegalStateException("Invalid encrypted receipt");
        byte[] nonce = java.util.Arrays.copyOf(encoded, 12);
        try {
            return IssueActivationGrantResponse.parseFrom(cipher(Cipher.DECRYPT_MODE, nonce, workflow, caller)
                    .doFinal(encoded, 12, encoded.length - 12));
        } catch (GeneralSecurityException | com.google.protobuf.InvalidProtocolBufferException ex) {
            throw new IllegalStateException("Receipt decryption failed");
        }
    }
    private Cipher cipher(int mode, byte[] nonce, UUID workflow, String caller) throws GeneralSecurityException {
        var cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(mode, key, new GCMParameterSpec(128, nonce));
        cipher.updateAAD(("obs.onboarding.v1:" + workflow + ":" + caller).getBytes(StandardCharsets.UTF_8));
        return cipher;
    }
}
