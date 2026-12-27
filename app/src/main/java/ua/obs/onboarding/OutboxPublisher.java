package ua.obs.onboarding;

import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.ProducerListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix="onboarding.outbox", name="enabled", havingValue="true", matchIfMissing=true)
class OutboxPublisher {
    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);
    private final OutboxStore store;
    private final KafkaTemplate<String,String> kafka;
    private final OutboxProperties properties;

    OutboxPublisher(OutboxStore store, @org.springframework.beans.factory.annotation.Qualifier("onboardingKafkaTemplate") KafkaTemplate<String,String> kafka, OutboxProperties properties) {
        this.store = store;
        this.kafka = kafka;
        this.properties = properties;
        var config = kafka.getProducerFactory().getConfigurationProperties();
        long maxBlock = configuredMillis(config.get(ProducerConfig.MAX_BLOCK_MS_CONFIG), 60000);
        long deliveryTimeout = configuredMillis(config.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG), 120000);
        if (maxBlock < 0 || deliveryTimeout <= 0
                || maxBlock > properties.leaseDuration().toMillis() - properties.publishTimeout().toMillis() - 5000
                || deliveryTimeout > properties.publishTimeout().toMillis()) {
            throw new IllegalArgumentException("Kafka producer max.block.ms and delivery.timeout.ms must fit the outbox publish timeout and lease");
        }
        // The default LoggingProducerListener can log the failed record's payload.
        kafka.setProducerListener(new ProducerListener<>() {
            @Override public void onError(ProducerRecord<String,String> record, RecordMetadata metadata, Exception failure) {
                log.warn("Onboarding Kafka send failed: {}", failure.getClass().getSimpleName());
            }
        });
    }

    @Scheduled(fixedDelayString="${onboarding.outbox.poll-interval:1s}",
            initialDelayString="${onboarding.outbox.poll-interval:1s}")
    void publishPending() {
        for (int n = 0; n < properties.batchSize(); n++) {
            var claimed = store.claim();
            if (claimed.isEmpty()) return;
            var event = claimed.get();
            try {
                // Claim each row immediately before sending so a slow batch cannot expire its tail's leases.
                kafka.send(properties.topic(), event.workflowId().toString(), event.payload())
                        .get(properties.publishTimeout().toMillis(), TimeUnit.MILLISECONDS);
                if (!store.published(event)) {
                    log.warn("Onboarding outbox acknowledgement lost its lease for event {}", event.id());
                }
            } catch (InterruptedException interrupted) {
                store.retry(event);
                Thread.currentThread().interrupt();
                return;
            } catch (Exception failure) {
                store.retry(event);
                log.warn("Onboarding outbox event {} will be retried after attempt {}: {}",
                        event.id(), event.attempts(), failure.getClass().getSimpleName());
                return;
            }
        }
    }

    private static long configuredMillis(Object value, long defaultValue) {
        return value == null ? defaultValue : Long.parseLong(value.toString());
    }
}
