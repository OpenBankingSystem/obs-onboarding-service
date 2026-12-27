package ua.obs.onboarding;

import java.time.Clock;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.grpc.client.GrpcChannelFactory;
import ua.obs.auth.api.v1.CustomerIdentityServiceGrpc;
import ua.obs.userprofile.api.v1.UserProfileServiceGrpc;
import ua.obs.access.api.v1.AccessAdministrationServiceGrpc;
import ua.obs.onboarding.corporatewire.v1.CorporateClientServiceGrpc;
import ua.obs.tls.HybridTls;

@SpringBootApplication
@EnableConfigurationProperties(OnboardingProperties.class)
@org.springframework.context.annotation.Import(ua.obs.messaging.MessagingConfiguration.class)
public class OnboardingApplication {
    public static void main(String[] args) {
        HybridTls.require();
        SpringApplication.run(OnboardingApplication.class, args);
    }
    @Bean Clock clock() { return Clock.systemUTC(); }
    @Bean CustomerIdentityServiceGrpc.CustomerIdentityServiceBlockingStub identities(GrpcChannelFactory channels) {
        return CustomerIdentityServiceGrpc.newBlockingStub(channels.createChannel("auth"));
    }
    @Bean UserProfileServiceGrpc.UserProfileServiceBlockingStub profiles(GrpcChannelFactory channels) {
        return UserProfileServiceGrpc.newBlockingStub(channels.createChannel("profile"));
    }
    @Bean AccessAdministrationServiceGrpc.AccessAdministrationServiceBlockingStub access(GrpcChannelFactory channels) {
        return AccessAdministrationServiceGrpc.newBlockingStub(channels.createChannel("access"));
    }
    @Bean CorporateClientServiceGrpc.CorporateClientServiceBlockingStub corporate(GrpcChannelFactory channels) {
        return CorporateClientServiceGrpc.newBlockingStub(channels.createChannel("corporate"));
    }
}
