package ua.obs.onboarding;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix="onboarding.events",name="consumer-enabled",havingValue="true",matchIfMissing=true)
class OnboardingEventConsumer {
    private final OnboardingEventProjectionStore projection;
    OnboardingEventConsumer(OnboardingEventProjectionStore projection) { this.projection = projection; }

    @KafkaListener(topics="${onboarding.outbox.topic:obs.onboarding.events.v1}",
            groupId="${onboarding.events.consumer-group:obs-onboarding-projection-v1}",
            containerFactory="onboardingEventsListenerContainerFactory")
    void accept(ConsumerRecord<String,String> record, Acknowledgment acknowledgment) {
        try {
            var event = OnboardingEventCodec.decode(record.value());
            OnboardingEventValidation.validate(event);
            if (!event.getOnboardingId().equals(record.key())) throw new IllegalArgumentException("Invalid onboarding event key");
            projection.apply(event);
        } catch (RuntimeException ex) {
            // Broker data or JDBC diagnostics can contain sensitive text. Only this safe code may reach listener logs.
            throw new IllegalStateException("ONBOARDING_EVENT_PROCESSING_FAILED");
        }
        // apply() returns only after its inbox + projection transaction commits, including exact duplicate delivery.
        acknowledgment.acknowledge();
    }
}
