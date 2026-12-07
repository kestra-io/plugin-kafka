package io.kestra.plugin.kafka.registry;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class AwsGlueSchemaRegistryProxyEndpointTest {
    @Test
    void ipv6LiteralKeepsHostAndPort() {
        var endpoint = AwsGlueSchemaRegistry.proxyEndpoint("2001:db8::1", 3128);

        assertEquals("[2001:db8::1]", endpoint.getHost());
        assertEquals(3128, endpoint.getPort());
    }

    @Test
    void hostNameKeepsHostAndPort() {
        var endpoint = AwsGlueSchemaRegistry.proxyEndpoint("proxy.company.com", 8080);

        assertEquals("proxy.company.com", endpoint.getHost());
        assertEquals(8080, endpoint.getPort());
    }
}
