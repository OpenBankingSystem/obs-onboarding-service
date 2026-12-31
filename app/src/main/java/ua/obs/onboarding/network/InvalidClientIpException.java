package ua.obs.onboarding.network;

/** An address cannot be interpreted safely as a numeric client IP. */
public final class InvalidClientIpException extends IllegalArgumentException {
    public InvalidClientIpException(String message) {
        super(message);
    }
}
