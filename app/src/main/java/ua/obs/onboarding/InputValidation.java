package ua.obs.onboarding;
import com.google.protobuf.Timestamp;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import ua.obs.access.api.v1.PermissionEffect;
import ua.obs.onboarding.api.v1.BeginOnboardingRequest;
final class InputValidation {
    private InputValidation() { }
    private static final Set<String> ROLES = Set.of("VIEWER", "OPERATOR", "APPROVER", "OWNER");
    private static final Map<String,String> FEATURES = Map.of("CORPORATE_DETAILS_READ","READ", "ACCOUNTS_READ","READ",
            "PAYMENTS_READ","READ", "DOCUMENTS_READ","READ", "PAYMENTS_CREATE","CREATE", "PAYMENTS_UPDATE","UPDATE",
            "DOCUMENTS_CREATE","CREATE", "PAYMENTS_APPROVE","APPROVE", "ACCESS_MANAGE","MANAGE");
    static String text(String value, int max) {
        if (value == null || value.isBlank() || value.length() > max || value.codePoints().anyMatch(Character::isISOControl)) throw Errors.invalid();
        return value;
    }
    static UUID identifier(String value) {
        text(value, 36);
        try { UUID id = UUID.fromString(value); if (!id.toString().equals(value) || id.version() != 7 || id.variant() != 2) throw Errors.invalid(); return id; }
        catch (IllegalArgumentException ex) { throw Errors.invalid(); }
    }
    static BeginOnboardingRequest request(BeginOnboardingRequest request, Clock clock) {
        if (request.getSerializedSize()>60000) throw Errors.invalid();
        text(request.getIdempotencyKey(), 128); identifier(request.getLegalEntityId());
        text(request.getSourceSystem(), 100); text(request.getSourceSubjectId(), 255);
        String login = text(request.getLoginIdentifier(), 255).strip().toLowerCase(Locale.ROOT);
        if (!login.matches("[a-z0-9][a-z0-9._-]{2,63}") || !request.hasPersonal() || !request.hasMembershipPolicy()
                || !request.getUnknownFields().asMap().isEmpty()) throw Errors.invalid();
        ProfileInputValidation.personal(request.getPersonal(), LocalDate.now(clock));
        if (request.hasSettings()) ProfileInputValidation.settings(request.getSettings());
        var policy = request.getMembershipPolicy();
        if (policy.getRolesCount() > ROLES.size() || policy.getOverridesCount() > 512
                || policy.getPositionDisplayName().length() > 255
                || policy.getPositionDisplayName().codePoints().anyMatch(Character::isISOControl)) throw Errors.invalid();
        var seen = new HashSet<String>();
        for (String role : policy.getRolesList()) if (!ROLES.contains(role) || !seen.add(role)) throw Errors.invalid();
        var rules = new HashSet<ua.obs.access.api.v1.PermissionRule>();
        for (var rule : policy.getOverridesList()) {
            if (!rule.getAction().equals(FEATURES.get(rule.getFeatureCode()))
                    || !Set.of(PermissionEffect.PERMISSION_EFFECT_ALLOW,PermissionEffect.PERMISSION_EFFECT_DENY).contains(rule.getEffect())
                    || !rules.add(rule) || rule.getResourceType().isEmpty() != rule.getResourceId().isEmpty()) throw Errors.invalid();
            if (!rule.getResourceType().isEmpty()) {
                if (rule.getResourceType().length() > 100 || !rule.getResourceType().matches("[A-Z][A-Z0-9_]*")) throw Errors.invalid();
                text(rule.getResourceId(), 255); if (rule.getResourceId().contains("*")) throw Errors.invalid();
            }
        }
        Instant from = policy.hasValidFrom() ? instant(policy.getValidFrom()) : null;
        Instant until = policy.hasValidUntil() ? instant(policy.getValidUntil()) : null;
        if (from != null && until != null && !from.isBefore(until)) throw Errors.invalid();
        return request.toBuilder().setLoginIdentifier(login).build();
    }
    static Instant instant(Timestamp timestamp) {
        if (timestamp.getSeconds() < -62135596800L || timestamp.getSeconds() > 253402300799L
                || timestamp.getNanos() < 0 || timestamp.getNanos() > 999999999) throw Errors.invalid();
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
    }
    static Timestamp timestamp(Instant value) {
        value = value.truncatedTo(java.time.temporal.ChronoUnit.MICROS);
        return Timestamp.newBuilder().setSeconds(value.getEpochSecond()).setNanos(value.getNano()).build();
    }
}
