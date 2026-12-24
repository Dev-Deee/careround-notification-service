package com.dayo.careround.notificationservice.config;

import io.netty.resolver.DefaultAddressResolverGroup;
import org.springframework.boot.data.redis.autoconfigure.ClientResourcesBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RedisDnsConfig {

    /**
     * Redis gets another address when its container is created again. Lettuce keeps the old one for as long as the DNS
     * server allows, 10 minutes with Docker; the JVM looks it up again after 30 seconds.
     */
    @Bean
    public ClientResourcesBuilderCustomizer redisDns() {
        return builder -> builder.addressResolverGroup(DefaultAddressResolverGroup.INSTANCE);
    }
}
