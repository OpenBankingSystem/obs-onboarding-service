package ua.obs.onboarding;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import com.google.protobuf.Timestamp;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.Acknowledgment;
import ua.obs.onboarding.api.v1.OnboardingEvent;
import ua.obs.onboarding.api.v1.OnboardingEventType;
import ua.obs.onboarding.api.v1.OnboardingState;

class OnboardingEventConsumerTest {
    private static final String WORKFLOW="01900000-0000-7000-8000-000000000001";
    private final OnboardingEventProjectionStore projection=mock(OnboardingEventProjectionStore.class);
    private final Acknowledgment acknowledgment=mock(Acknowledgment.class);
    private final OnboardingEventConsumer consumer=new OnboardingEventConsumer(projection);
    private OnboardingEvent event;

    @BeforeEach void event() {
        event=OnboardingEvent.newBuilder().setSchemaVersion(1).setEventId("01900000-0000-7000-8000-000000000002")
                .setOnboardingId(WORKFLOW).setEventSequence(1).setLegalEntityId("01900000-0000-7000-8000-000000000003")
                .setEventType(OnboardingEventType.ONBOARDING_EVENT_TYPE_CREATED).setState(OnboardingState.ONBOARDING_STATE_PENDING)
                .setOccurredAt(Timestamp.newBuilder().setSeconds(1700000000)).build();
    }

    @Test void acknowledgesOnlyAfterSuccessfulDurableApplicationIncludingDuplicateDelivery() {
        when(projection.apply(event)).thenReturn(false);
        consumer.accept(record(WORKFLOW,OnboardingEventCodec.encode(event)),acknowledgment);
        var ordering=inOrder(projection,acknowledgment);
        ordering.verify(projection).apply(event);
        ordering.verify(acknowledgment).acknowledge();
    }

    @Test void aDatabaseFailureLeavesOffsetPendingAndDoesNotExposeDiagnosticText() {
        when(projection.apply(any())).thenThrow(new IllegalStateException("sensitive database diagnostic"));
        assertThatThrownBy(() -> consumer.accept(record(WORKFLOW,OnboardingEventCodec.encode(event)),acknowledgment))
                .isInstanceOf(IllegalStateException.class).hasMessage("ONBOARDING_EVENT_PROCESSING_FAILED").hasNoCause();
        verifyNoInteractions(acknowledgment);
    }

    @Test void rejectsWrongKafkaIdentityAndMalformedContractBeforeAnyMutation() {
        assertRejected(record("01900000-0000-7000-8000-000000000004",OnboardingEventCodec.encode(event)));
        assertRejected(record(WORKFLOW,OnboardingEventCodec.encode(event.toBuilder().setSchemaVersion(2).build())));
        assertRejected(record(WORKFLOW,OnboardingEventCodec.encode(event.toBuilder().setEventSequence(0).build())));
        assertRejected(record(WORKFLOW,OnboardingEventCodec.encode(event.toBuilder().setStateValue(123).build())));
        assertRejected(record(WORKFLOW,OnboardingEventCodec.encode(event.toBuilder().setState(OnboardingState.ONBOARDING_STATE_COMPLETED).build())));
        verifyNoInteractions(projection,acknowledgment);
    }

    @Test void unknownSensitiveFieldsAndOversizedPayloadAreNotAcknowledgedOrEchoed() {
        String payload=OnboardingEventCodec.encode(event);
        assertRejected(record(WORKFLOW,payload.substring(0,payload.length()-1)+",\"activationSecret\":\"sensitive-secret\"}"));
        assertRejected(record(WORKFLOW,"sensitive-secret".repeat(600)));
        assertRejected(record(WORKFLOW,null));
        verifyNoInteractions(projection,acknowledgment);
    }

    private void assertRejected(ConsumerRecord<String,String> record) {
        assertThatThrownBy(() -> consumer.accept(record,acknowledgment)).isInstanceOf(IllegalStateException.class)
                .hasMessage("ONBOARDING_EVENT_PROCESSING_FAILED").hasNoCause();
    }
    private static ConsumerRecord<String,String> record(String key,String payload) {
        return new ConsumerRecord<>("obs.onboarding.events.v1",0,0,key,payload);
    }
}
