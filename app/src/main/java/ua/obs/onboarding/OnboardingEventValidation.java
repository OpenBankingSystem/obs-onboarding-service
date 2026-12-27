package ua.obs.onboarding;

import java.time.Instant;
import java.util.UUID;
import ua.obs.onboarding.api.v1.OnboardingEvent;
import ua.obs.onboarding.api.v1.OnboardingEventType;
import ua.obs.onboarding.api.v1.OnboardingState;

/** Validates the versioned snapshot before any inbox or projection mutation. */
final class OnboardingEventValidation {
    private OnboardingEventValidation() { }

    static void validate(OnboardingEvent event) {
        if (event == null || event.getSchemaVersion() != 1 || event.getEventSequence() <= 0
                || !event.getUnknownFields().asMap().isEmpty()) throw invalid();
        identifier(event.getEventId()); identifier(event.getOnboardingId()); identifier(event.getLegalEntityId());
        if (!event.getUserId().isEmpty()) identifier(event.getUserId());
        if (!event.getProfileId().isEmpty()) identifier(event.getProfileId());
        int step = event.getLastCompletedStepValue();
        if (step < 0 || step > 5 || event.getState() == OnboardingState.UNRECOGNIZED
                || event.getState() == OnboardingState.ONBOARDING_STATE_UNSPECIFIED
                || event.getEventType() == OnboardingEventType.UNRECOGNIZED
                || event.getEventType() == OnboardingEventType.ONBOARDING_EVENT_TYPE_UNSPECIFIED) throw invalid();
        if ((step >= 1) != !event.getUserId().isEmpty() || (step >= 4) != !event.getProfileId().isEmpty()) throw invalid();
        boolean failure = event.getEventType() == OnboardingEventType.ONBOARDING_EVENT_TYPE_RETRYABLE_FAILURE
                || event.getEventType() == OnboardingEventType.ONBOARDING_EVENT_TYPE_REJECTED;
        if (failure != !event.getFailureReason().isEmpty()
                || (!event.getFailureReason().isEmpty() && !event.getFailureReason().matches("[A-Z][A-Z0-9_]{0,99}"))) throw invalid();
        boolean consistent = switch (event.getEventType()) {
            case ONBOARDING_EVENT_TYPE_CREATED -> event.getState() == OnboardingState.ONBOARDING_STATE_PENDING && step == 0;
            case ONBOARDING_EVENT_TYPE_RUNNING -> event.getState() == OnboardingState.ONBOARDING_STATE_RUNNING && step < 5;
            case ONBOARDING_EVENT_TYPE_STEP_COMPLETED -> event.getState() == OnboardingState.ONBOARDING_STATE_RUNNING && step > 0 && step < 5;
            case ONBOARDING_EVENT_TYPE_COMPLETED -> event.getState() == OnboardingState.ONBOARDING_STATE_COMPLETED && step == 5;
            case ONBOARDING_EVENT_TYPE_RETRYABLE_FAILURE -> event.getState() == OnboardingState.ONBOARDING_STATE_RETRYABLE_FAILURE && step < 5;
            case ONBOARDING_EVENT_TYPE_REJECTED -> event.getState() == OnboardingState.ONBOARDING_STATE_REJECTED && step < 5;
            default -> false;
        };
        if (!consistent || !event.hasOccurredAt() || !event.getOccurredAt().getUnknownFields().asMap().isEmpty()) throw invalid();
        occurredAt(event);
    }

    static UUID identifier(String value) {
        if (value == null || value.length() != 36) throw invalid();
        try {
            UUID id = UUID.fromString(value);
            if (!id.toString().equals(value) || id.version() != 7 || id.variant() != 2) throw invalid();
            return id;
        } catch (IllegalArgumentException ex) { throw invalid(); }
    }

    static Instant occurredAt(OnboardingEvent event) {
        var timestamp = event.getOccurredAt();
        if (timestamp.getSeconds() < -62135596800L || timestamp.getSeconds() > 253402300799L
                || timestamp.getNanos() < 0 || timestamp.getNanos() > 999999999) throw invalid();
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
    }

    private static IllegalArgumentException invalid() { return new IllegalArgumentException("Invalid onboarding event"); }
}
