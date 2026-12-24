package com.dayo.careround.notificationservice.config;

import static org.assertj.core.api.Assertions.assertThat;

import io.lettuce.core.resource.ClientResources;
import io.netty.resolver.DefaultAddressResolverGroup;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.data.redis.autoconfigure.DataRedisAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

class RedisDnsConfigTest {

    @Test
    void theRedisClientLooksTheAddressUpAgain() {
        new ApplicationContextRunner().withConfiguration(AutoConfigurations.of(DataRedisAutoConfiguration.class))
                .withUserConfiguration(RedisDnsConfig.class)
                .run(context -> assertThat(context.getBean(ClientResources.class).addressResolverGroup())
                        .isSameAs(DefaultAddressResolverGroup.INSTANCE));
    }
}
