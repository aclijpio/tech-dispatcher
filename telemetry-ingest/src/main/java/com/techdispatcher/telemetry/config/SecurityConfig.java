package com.techdispatcher.telemetry.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationConverter;
import org.springframework.security.web.SecurityFilterChain;

import java.util.Collection;
import java.util.List;

/**
 * Resource server: телеметрию могут присылать только устройства.
 *
 * Как работает: сервис скачивает у issuer'а (Keycloak) публичные ключи (JWKS)
 * и проверяет подпись каждого JWT ЛОКАЛЬНО — без похода в Keycloak на каждый запрос.
 * Поэтому resource-серверы масштабируются свободно, а падение Keycloak влияет
 * только на выдачу новых токенов, не на проверку существующих.
 *
 * Роли Keycloak кладёт в клейм realm_access.roles; конвертер маппит их в ROLE_*.
 */
@Configuration
@EnableWebSecurity
public class SecurityConfig {

    @Bean
    SecurityFilterChain filterChain(HttpSecurity http) throws Exception {
        http.csrf(AbstractHttpConfigurer::disable)
            .authorizeHttpRequests(auth -> auth
                    // пробы для Kubernetes/compose — без аутентификации
                    .requestMatchers("/actuator/**", "/error").permitAll()
                    .anyRequest().hasRole("DEVICE"))
            .oauth2ResourceServer(oauth -> oauth.jwt(jwt -> jwt.jwtAuthenticationConverter(jwtAuthenticationConverter())));
        return http.build();
    }

    static JwtAuthenticationConverter jwtAuthenticationConverter() {
        var converter = new JwtAuthenticationConverter();
        converter.setJwtGrantedAuthoritiesConverter(jwt -> {
            // JwtGrantedAuthoritiesConverter не умеет во вложенные клеймы (плоский lookup),
            // поэтому realm_access.roles достаём вручную
            var realmAccess = jwt.getClaimAsMap("realm_access");
            if (realmAccess == null || realmAccess.get("roles") == null) {
                return List.of();
            }
            @SuppressWarnings("unchecked")
            var roles = (Collection<String>) realmAccess.get("roles");
            return roles.stream()
                    .map(role -> (GrantedAuthority) new SimpleGrantedAuthority("ROLE_" + role))
                    .toList();
        });
        return converter;
    }
}
