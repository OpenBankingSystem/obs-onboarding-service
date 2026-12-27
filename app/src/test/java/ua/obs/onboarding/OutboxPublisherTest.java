package ua.obs.onboarding;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.SendResult;
import org.springframework.transaction.support.TransactionSynchronizationManager;

class OutboxPublisherTest {
    private final OutboxStore store = mock(OutboxStore.class);
    @SuppressWarnings("unchecked") private final KafkaTemplate<String,String> kafka = mock(KafkaTemplate.class);
    private final OutboxProperties properties = properties();
    private final OutboxStore.Event event = new OutboxStore.Event(UUID.randomUUID(), UUID.randomUUID(), 1,
            "ONBOARDING_CREATED", "{\"eventId\":\"test\"}", 1, UUID.randomUUID());

    @AfterEach void clearInterrupt() { Thread.interrupted(); }

    @Test void marksPublishedOnlyAfterKafkaAcknowledgement() throws Exception {
        configureProducer();
        when(store.claim()).thenReturn(Optional.of(event), Optional.empty());
        @SuppressWarnings("unchecked") CompletableFuture<SendResult<String,String>> acknowledgement = mock(CompletableFuture.class);
        when(kafka.send(properties.topic(), event.workflowId().toString(), event.payload()))
                .thenAnswer(invocation -> {
                    assertFalse(TransactionSynchronizationManager.isActualTransactionActive());
                    verify(store, never()).published(any());
                    return acknowledgement;
                });
        when(acknowledgement.get(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
            verify(store, never()).published(any());
            return new SendResult<>(new ProducerRecord<>(properties.topic(), event.workflowId().toString(), event.payload()), null);
        });
        when(store.published(event)).thenReturn(true);

        new OutboxPublisher(store, kafka, properties).publishPending();

        var order = inOrder(store, kafka, acknowledgement);
        order.verify(store).claim();
        order.verify(kafka).send(properties.topic(), event.workflowId().toString(), event.payload());
        order.verify(acknowledgement).get(properties.publishTimeout().toMillis(), TimeUnit.MILLISECONDS);
        order.verify(store).published(event);
        verify(store, never()).retry(any());
    }

    @Test void failedSendSchedulesRetryAndStopsTheBatch() {
        configureProducer();
        when(store.claim()).thenReturn(Optional.of(event));
        when(kafka.send(properties.topic(), event.workflowId().toString(), event.payload()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker unavailable")));

        new OutboxPublisher(store, kafka, properties).publishPending();

        verify(store).claim();
        verify(store).retry(event);
        verify(store, never()).published(any());
    }

    @Test void interruptionReturnsTheLeaseAndPreservesTheInterrupt() throws Exception {
        configureProducer();
        when(store.claim()).thenReturn(Optional.of(event));
        @SuppressWarnings("unchecked") CompletableFuture<SendResult<String,String>> future = mock(CompletableFuture.class);
        when(future.get(anyLong(), any(TimeUnit.class))).thenThrow(new InterruptedException());
        when(kafka.send(properties.topic(), event.workflowId().toString(), event.payload())).thenReturn(future);

        new OutboxPublisher(store, kafka, properties).publishPending();

        verify(store).retry(event);
        org.junit.jupiter.api.Assertions.assertTrue(Thread.currentThread().isInterrupted());
        verify(store, never()).published(any());
    }

    @Test void rejectsUnboundedProducerBlockingRelativeToLease() {
        @SuppressWarnings("unchecked") ProducerFactory<String,String> factory = mock(ProducerFactory.class);
        when(kafka.getProducerFactory()).thenReturn(factory);
        when(factory.getConfigurationProperties()).thenReturn(Map.of());
        assertThrows(IllegalArgumentException.class, () -> new OutboxPublisher(store, kafka, properties));
    }

    private void configureProducer() {
        @SuppressWarnings("unchecked") ProducerFactory<String,String> factory = mock(ProducerFactory.class);
        when(kafka.getProducerFactory()).thenReturn(factory);
        when(factory.getConfigurationProperties()).thenReturn(Map.of("max.block.ms", 5000, "delivery.timeout.ms", 10000));
    }

    private static OutboxProperties properties() {
        return new OutboxProperties(true, "obs.onboarding.events.v1", Duration.ofSeconds(1), 50,
                Duration.ofSeconds(40), Duration.ofSeconds(10), Duration.ofSeconds(1), Duration.ofMinutes(1));
    }
}
