package ua.obs.onboarding;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;
import ua.obs.onboarding.api.v1.OnboardingEvent;

/** Strict protobuf JSON contract; event snapshots never contain activation receipts. */
final class OnboardingEventCodec {
    private OnboardingEventCodec() { }

    static String encode(OnboardingEvent event) {
        try { return JsonFormat.printer().omittingInsignificantWhitespace().print(event); }
        catch (InvalidProtocolBufferException ex) { throw new IllegalArgumentException("Invalid onboarding event"); }
    }

    static OnboardingEvent decode(String payload) {
        if (payload == null || payload.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 8192)
            throw new IllegalArgumentException("Invalid onboarding event payload");
        var event = OnboardingEvent.newBuilder();
        try { JsonFormat.parser().merge(payload, event); return event.build(); }
        catch (InvalidProtocolBufferException ex) { throw new IllegalArgumentException("Invalid onboarding event payload"); }
    }
}
