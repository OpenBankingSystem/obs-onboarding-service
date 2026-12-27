package ua.obs.onboarding;

@org.springframework.context.annotation.Configuration(proxyBeanMethods=false)
@org.springframework.boot.context.properties.EnableConfigurationProperties(org.springframework.boot.kafka.autoconfigure.KafkaProperties.class)
class OnboardingKafkaProducerConfiguration {
    @org.springframework.context.annotation.Bean("onboardingKafkaProducerFactory")
    org.springframework.kafka.core.DefaultKafkaProducerFactory<String,String> onboardingKafkaProducerFactory(org.springframework.boot.kafka.autoconfigure.KafkaProperties properties) {
        var config = properties.buildProducerProperties();
        config.put(org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.StringSerializer.class);
        config.put(org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.StringSerializer.class);
        config.put(org.apache.kafka.clients.producer.ProducerConfig.ACKS_CONFIG, "all");
        config.put(org.apache.kafka.clients.producer.ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        return new org.springframework.kafka.core.DefaultKafkaProducerFactory<>(config);
    }
    @org.springframework.context.annotation.Bean("onboardingKafkaTemplate")
    org.springframework.kafka.core.KafkaTemplate<String,String> onboardingKafkaTemplate(
            @org.springframework.beans.factory.annotation.Qualifier("onboardingKafkaProducerFactory") org.springframework.kafka.core.DefaultKafkaProducerFactory<String,String> factory) {
        return new org.springframework.kafka.core.KafkaTemplate<>(factory);
    }
}
