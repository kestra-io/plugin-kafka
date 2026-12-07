package io.kestra.plugin.kafka;

import com.github.tomakehurst.wiremock.WireMockServer;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.plugin.kafka.registry.AwsGlueSchemaRegistry;
import io.kestra.plugin.kafka.serdes.SerdeType;
import jakarta.inject.Inject;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.matching;
import static com.github.tomakehurst.wiremock.client.WireMock.moreThanOrExactly;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@KestraTest
class AwsGlueSchemaRegistryProxyTest {
    private static final String USER = "proxy-user";
    private static final String PASSWORD = "s3cr3t-proxy-pass";
    private static final String SCHEMA_JSON = """
        {"type":"record","name":"twitter_schema","namespace":"io.kestra.examples","fields":[{"name":"username","type":"string"},{"name":"tweet","type":"string"}]}
        """;
    private static final String OTHER_SCHEMA_JSON = """
        {"type":"record","name":"other_schema","namespace":"io.kestra.examples","fields":[{"name":"username","type":"string"}]}
        """;
    private static final String GLUE_BODY = """
        {
          "SchemaVersionId": "11111111-1111-1111-1111-111111111111",
          "SchemaArn": "arn:aws:glue:eu-west-1:123456789012:schema/test-registry/twitter_schema",
          "SchemaName": "twitter_schema",
          "DataFormat": "AVRO",
          "Status": "AVAILABLE",
          "SchemaDefinition": "{\\"type\\":\\"record\\",\\"name\\":\\"twitter_schema\\",\\"namespace\\":\\"io.kestra.examples\\",\\"fields\\":[{\\"name\\":\\"username\\",\\"type\\":\\"string\\"},{\\"name\\":\\"tweet\\",\\"type\\":\\"string\\"}]}"
        }
        """;
    private static final Map<String, Object> SERDE_CONFIG = Map.of(
        "dataFormat", "AVRO",
        "schemaName", "twitter_schema",
        "registry.name", "test-registry"
    );

    @Inject
    private RunContextFactory runContextFactory;

    private WireMockServer proxy;

    @BeforeEach
    void startProxy() {
        proxy = new WireMockServer(options().dynamicPort());
        proxy.start();
        var expected = "Basic " + Base64.getEncoder().encodeToString((USER + ":" + PASSWORD).getBytes(StandardCharsets.UTF_8));
        proxy.stubFor(post(urlEqualTo("/"))
            .atPriority(1)
            .withHeader("Proxy-Authorization", equalTo(expected))
            .willReturn(aResponse().withStatus(200).withBody(GLUE_BODY)));
        proxy.stubFor(post(urlEqualTo("/"))
            .atPriority(5)
            .willReturn(aResponse().withStatus(407).withHeader("Proxy-Authenticate", "Basic realm=\"test\"")));
    }

    @AfterEach
    void stopProxy() {
        proxy.stop();
    }

    private AwsGlueSchemaRegistry registry(String password) {
        return AwsGlueSchemaRegistry.builder()
            .type(AwsGlueSchemaRegistry.class.getName())
            .region(Property.ofValue("eu-west-1"))
            .endpoint(Property.ofValue("http://glue.invalid"))
            .accessKey(Property.ofValue("dummy"))
            .secretKey(Property.ofValue("dummy"))
            .proxy(ProxyConfiguration.builder()
                .type(Property.ofValue(Proxy.Type.HTTP))
                .address(Property.ofValue("localhost"))
                .port(Property.ofValue(proxy.port()))
                .username(Property.ofValue(USER))
                .password(Property.ofValue(password))
                .build())
            .build();
    }

    @SuppressWarnings("unchecked")
    private Serializer<Object> serializer(AwsGlueSchemaRegistry registry) throws Exception {
        return serializer(registry, runContextFactory.of());
    }

    @SuppressWarnings("unchecked")
    private Serializer<Object> serializer(AwsGlueSchemaRegistry registry, RunContext runContext) throws Exception {
        var serializer = (Serializer<Object>) registry.getSerializer(runContext, SerdeType.AVRO);
        serializer.configure(SERDE_CONFIG, false);
        return serializer;
    }

    private Deserializer<?> deserializer(AwsGlueSchemaRegistry registry) throws Exception {
        var deserializer = registry.getDeserializer(runContextFactory.of(), SerdeType.AVRO);
        deserializer.configure(Map.of("avroRecordType", "GENERIC_RECORD"), false);
        return deserializer;
    }

    private static String causeChain(Throwable exception) {
        var chain = new StringBuilder();
        for (Throwable t = exception; t != null; t = t.getCause()) {
            chain.append(t).append('\n');
        }
        return chain.toString();
    }

    private static GenericData.Record record(String json) {
        var schema = new Schema.Parser().parse(json);
        var record = new GenericData.Record(schema);
        record.put("username", "bob");
        if (schema.getField("tweet") != null) {
            record.put("tweet", "hello");
        }
        return record;
    }

    @Test
    void serializerAndDeserializerGoThroughTheAuthenticatedProxy() throws Exception {
        var registry = registry(PASSWORD);
        var serializer = serializer(registry);
        var bytes = serializer.serialize("topic", record(SCHEMA_JSON));
        assertNotNull(bytes);
        assertEquals(3, bytes[0]);

        var deserializer = deserializer(registry);
        var value = deserializer.deserialize("topic", bytes);
        assertEquals("bob", String.valueOf(((Map<?, ?>) value).get("username")));

        proxy.verify(postRequestedFor(urlEqualTo("/"))
            .withHeader("Proxy-Authorization", equalTo("Basic " + Base64.getEncoder().encodeToString((USER + ":" + PASSWORD).getBytes(StandardCharsets.UTF_8)))));
        serializer.close();
        deserializer.close();
    }

    @Test
    void proxyFieldsAreRenderedFromExpressions() throws Exception {
        var registry = AwsGlueSchemaRegistry.builder()
            .type(AwsGlueSchemaRegistry.class.getName())
            .region(Property.ofValue("eu-west-1"))
            .endpoint(Property.ofValue("http://glue.invalid"))
            .accessKey(Property.ofValue("dummy"))
            .secretKey(Property.ofValue("dummy"))
            .proxy(ProxyConfiguration.builder()
                .type(Property.ofExpression("{{ proxyType }}"))
                .address(Property.ofExpression("{{ proxyHost }}"))
                .port(Property.ofExpression("{{ proxyPort }}"))
                .username(Property.ofExpression("{{ proxyUser }}"))
                .password(Property.ofExpression("{{ proxyPass }}"))
                .build())
            .build();
        var runContext = runContextFactory.of(Map.of(
            "proxyType", "HTTP",
            "proxyHost", "localhost",
            "proxyPort", proxy.port(),
            "proxyUser", USER,
            "proxyPass", PASSWORD
        ));

        var serializer = serializer(registry, runContext);

        assertNotNull(serializer.serialize("topic", record(SCHEMA_JSON)));
        serializer.close();
    }

    @Test
    void usernameWithoutPasswordSendsNoProxyAuthorization() throws Exception {
        var noPassword = AwsGlueSchemaRegistry.builder()
            .type(AwsGlueSchemaRegistry.class.getName())
            .region(Property.ofValue("eu-west-1"))
            .endpoint(Property.ofValue("http://glue.invalid"))
            .accessKey(Property.ofValue("dummy"))
            .secretKey(Property.ofValue("dummy"))
            .proxy(ProxyConfiguration.builder()
                .type(Property.ofValue(Proxy.Type.HTTP))
                .address(Property.ofValue("localhost"))
                .port(Property.ofValue(proxy.port()))
                .username(Property.ofValue(USER))
                .build())
            .build();
        var serializer = serializer(noPassword);

        assertThrows(RuntimeException.class, () -> serializer.serialize("topic", record(SCHEMA_JSON)));

        proxy.verify(moreThanOrExactly(1), postRequestedFor(urlEqualTo("/")).withoutHeader("Proxy-Authorization"));
        proxy.verify(0, postRequestedFor(urlEqualTo("/")).withHeader("Proxy-Authorization", matching(".*")));
        serializer.close();
    }

    @Test
    void wrongPasswordFailsWithoutLeakingIt() throws Exception {
        var serializer = serializer(registry("wrong-password-value"));

        var exception = assertThrows(RuntimeException.class, () -> serializer.serialize("topic", record(SCHEMA_JSON)));

        var chain = causeChain(exception);
        assertFalse(chain.contains("wrong-password-value"));
        assertFalse(chain.contains(PASSWORD));
        serializer.close();
    }

    @Test
    void socksProxyIsRejected() {
        var registry = AwsGlueSchemaRegistry.builder()
            .type(AwsGlueSchemaRegistry.class.getName())
            .region(Property.ofValue("eu-west-1"))
            .proxy(ProxyConfiguration.builder()
                .type(Property.ofValue(Proxy.Type.SOCKS))
                .address(Property.ofValue("localhost"))
                .port(Property.ofValue(1080))
                .build())
            .build();

        var runContext = runContextFactory.of();
        assertTrue(assertThrows(IllegalArgumentException.class, () -> registry.getSerializer(runContext, SerdeType.AVRO)).getMessage().contains("SOCKS"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> registry.getDeserializer(runContext, SerdeType.AVRO)).getMessage().contains("SOCKS"));
    }

    @Test
    void directTypeWithAnAddressIsRejected() {
        var registry = AwsGlueSchemaRegistry.builder()
            .type(AwsGlueSchemaRegistry.class.getName())
            .region(Property.ofValue("eu-west-1"))
            .proxy(ProxyConfiguration.builder()
                .address(Property.ofValue("localhost"))
                .port(Property.ofValue(3128))
                .build())
            .build();

        var runContext = runContextFactory.of();
        assertTrue(assertThrows(IllegalArgumentException.class, () -> registry.getSerializer(runContext, SerdeType.AVRO)).getMessage().contains("proxy.type: HTTP"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> registry.getDeserializer(runContext, SerdeType.AVRO)).getMessage().contains("proxy.type: HTTP"));
    }

    @Test
    void missingAddressIsRejected() {
        var registry = AwsGlueSchemaRegistry.builder()
            .type(AwsGlueSchemaRegistry.class.getName())
            .region(Property.ofValue("eu-west-1"))
            .proxy(ProxyConfiguration.builder().type(Property.ofValue(Proxy.Type.HTTP)).build())
            .build();

        var runContext = runContextFactory.of();
        assertTrue(assertThrows(IllegalArgumentException.class, () -> registry.getSerializer(runContext, SerdeType.AVRO)).getMessage().contains("address"));
    }

    @Test
    void serializerClosesItsProxiedClient() throws Exception {
        var serializer = serializer(registry(PASSWORD));
        // a schema never seen before forces a Glue call, so it only works while the client is open
        assertNotNull(serializer.serialize("topic", record(OTHER_SCHEMA_JSON)));

        serializer.close();

        var requestsBefore = proxy.getAllServeEvents().size();

        var exception = assertThrows(RuntimeException.class, () -> serializer.serialize("topic", record(SCHEMA_JSON.replace("twitter_schema", "third_schema"))));

        assertTrue(causeChain(exception).contains("Connection pool shut down"), causeChain(exception));
        assertEquals(requestsBefore, proxy.getAllServeEvents().size());
    }

    @Test
    void deserializerClosesItsProxiedClient() throws Exception {
        var registry = registry(PASSWORD);
        var serializer = serializer(registry);
        var bytes = serializer.serialize("topic", record(SCHEMA_JSON));
        serializer.close();

        var deserializer = deserializer(registry);
        assertNotNull(deserializer.deserialize("topic", bytes));

        deserializer.close();

        // an unseen schema version id bypasses the facade cache and needs a Glue call
        var unseen = bytes.clone();
        unseen[17] = (byte) (unseen[17] + 1);
        var requestsBefore = proxy.getAllServeEvents().size();

        var exception = assertThrows(RuntimeException.class, () -> deserializer.deserialize("topic", unseen));

        assertTrue(causeChain(exception).contains("Connection pool shut down"), causeChain(exception));
        assertEquals(requestsBefore, proxy.getAllServeEvents().size());
    }
}
