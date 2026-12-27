package ua.obs.onboarding.opening;

import org.springframework.http.HttpStatus;

public final class OpeningException extends RuntimeException {
    private final HttpStatus status;
    private final String code;
    public OpeningException(HttpStatus status, String code) { super(code); this.status = status; this.code = code; }
    public HttpStatus status() { return status; }
    public String code() { return code; }
    static void require(boolean condition, String code) { if (!condition) throw new OpeningException(HttpStatus.BAD_REQUEST, code); }
    static OpeningException conflict(String code) { return new OpeningException(HttpStatus.CONFLICT, code); }
}
