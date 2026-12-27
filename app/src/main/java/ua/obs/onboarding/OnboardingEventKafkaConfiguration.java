package ua.obs.onboarding;

import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration(proxyBeanMethods=false)
@ConditionalOnProperty(prefix="onboarding.events",name="consumer-enabled",havingValue="true",matchIfMissing=true)
class OnboardingEventKafkaConfiguration {
    @Bean
    ConcurrentKafkaListenerContainerFactory<Object,Object> onboardingEventsListenerContainerFactory(
            ConsumerFactory<Object,Object> consumerFactory) {
        var factory = new ConcurrentKafkaListenerContainerFactory<Object,Object>();
        factory.setConsumerFactory(consumerFactory);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        factory.getContainerProperties().setSyncCommits(true);
        factory.getContainerProperties().setLogContainerConfig(false);
        var consumerProperties = new Properties();
        consumerProperties.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,"false");
        factory.getContainerProperties().setKafkaConsumerProperties(consumerProperties);
        factory.setConcurrency(1);
        // Keep the failed offset pending. Invalid or unavailable events require repair; none are silently discarded.
        var errors = new DefaultErrorHandler((record,ex) -> {
            throw new IllegalStateException("ONBOARDING_EVENT_PROCESSING_FAILED");
        }, new FixedBackOff(1000L, FixedBackOff.UNLIMITED_ATTEMPTS));
        errors.setClassifications(Map.of(),true);
        errors.setAckAfterHandle(false);
        errors.setCommitRecovered(false);
        factory.setCommonErrorHandler(errors);
        return factory;
    }
}
