package io.kestra.plugin.kafka.registry;

import io.kestra.core.models.annotations.PluginProperty;
import com.amazonaws.services.schemaregistry.common.configs.GlueSchemaRegistryConfiguration;
import com.amazonaws.services.schemaregistry.common.configs.UserAgents;
import com.amazonaws.services.schemaregistry.deserializers.GlueSchemaRegistryDeserializationFacade;
import com.amazonaws.services.schemaregistry.deserializers.avro.AWSKafkaAvroDeserializer;
import com.amazonaws.services.schemaregistry.serializers.GlueSchemaRegistrySerializationFacade;
import com.amazonaws.services.schemaregistry.serializers.avro.AWSKafkaAvroSerializer;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.kafka.serdes.AwsGlueGenericRecordToMapDeserializer;
import io.kestra.plugin.kafka.serdes.SerdeType;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.annotation.Nullable;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serializer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.utils.AttributeMap;

import java.net.Proxy;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

@Getter
@SuperBuilder
@NoArgsConstructor
@AllArgsConstructor
@JsonDeserialize
@Schema(
    title = "AWS Glue Schema Registry"
)
@Plugin(
    examples = {
        @Example(
            title = "Consume AVRO data from a Kafka topic using AWS Glue Schema Registry",
            full = true,
            code = """
                id: consume-kafka-messages
                namespace: company.team

                tasks:
                  - id: consume
                    type: io.kestra.plugin.kafka.Consume
                    topic: topic_test
                    properties:
                      bootstrap.servers: localhost:9093
                      auto.offset.reset: earliest
                    pollDuration: PT20S
                    maxRecords: 50
                    keyDeserializer: STRING
                    valueDeserializer: AVRO
                    schemaRegistryVendor:
                      type: io.kestra.plugin.kafka.registry.AwsGlueSchemaRegistry
                      region: us-east-1
                      # endpoint, accessKey, secretKey are optional when using IAM roles
                      accessKey: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                      secretKey: "{{ secret('AWS_SECRET_ACCESS_KEY') }}"
                """
        ),
        @Example(
            title = "Consume AVRO data using AWS Glue Schema Registry through an authenticated HTTP proxy",
            full = true,
            code = """
                id: consume-kafka-messages-via-proxy
                namespace: company.team

                tasks:
                  - id: consume
                    type: io.kestra.plugin.kafka.Consume
                    topic: topic_test
                    properties:
                      bootstrap.servers: localhost:9093
                      auto.offset.reset: earliest
                    pollDuration: PT20S
                    maxRecords: 50
                    keyDeserializer: STRING
                    valueDeserializer: AVRO
                    schemaRegistryVendor:
                      type: io.kestra.plugin.kafka.registry.AwsGlueSchemaRegistry
                      region: us-east-1
                      accessKey: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                      secretKey: "{{ secret('AWS_SECRET_ACCESS_KEY') }}"
                      proxy:
                        type: HTTP
                        address: proxy.company.com
                        port: 3128
                        username: "{{ secret('PROXY_USER') }}"
                        password: "{{ secret('PROXY_PASSWORD') }}"
                """
        )
    }
)
public class AwsGlueSchemaRegistry extends SchemaRegistryVendor {

    @Schema(title = "The AWS region where the schema registry is located")
    @NotNull
    private Property<String> region;

    @Schema(title = "The AWS Glue Schema Registry endpoint. Optional when using IAM roles or standard regional endpoints")
    @Nullable
    private Property<String> endpoint;

    @Schema(title = "The AWS access key ID. Optional when using IAM roles or environment credentials")
    @Nullable
    @PluginProperty(secret = true)
    private Property<String> accessKey;

    @Schema(title = "The AWS secret access key. Optional when using IAM roles or environment credentials")
    @Nullable
    @PluginProperty(secret = true)
    private Property<String> secretKey;

    @Schema(
        title = "HTTP proxy for the AWS Glue Schema Registry API calls",
        description = """
            Routes the Glue API calls of both the serializer and the deserializer through an HTTP proxy.
            `type: HTTP` is required: the default type is `DIRECT`, which means no proxy and is rejected when an `address` is set. `SOCKS` is rejected. When `username` and `password` \
            are both set, they are sent as Basic authentication. An explicit proxy takes precedence over the JVM and \
            environment proxy settings.
            Calls made by the default AWS credentials chain (for example STS or web identity) when no `accessKey` and \
            `secretKey` are set are not routed through this proxy."""
    )
    @PluginProperty(group = "connection")
    @Nullable
    private ProxyConfiguration proxy;

    @Override
    public Serializer<?> getSerializer(RunContext runContext, SerdeType valueSerdeType)
        throws IllegalVariableEvaluationException {

        var awsConfig = buildConfig(runContext);
        var credentialsProvider = buildCredentialsProvider(runContext);
        var proxySettings = resolveProxy(runContext);

        return switch (valueSerdeType) {
            case AVRO -> {
                // Construct with credentials so they are preserved across subsequent configure() calls.
                // The framework will call configure(serdesMap, false) — the delegate merges awsConfig in.
                var delegate = new AWSKafkaAvroSerializer(credentialsProvider, null);
                yield new Serializer<Object>() {
                    private SdkHttpClient httpClient;

                    @Override
                    public void configure(Map<String, ?> configs, boolean isKey) {
                        // Merge user serdeProperties with our AWS config; AWS config takes precedence
                        var merged = new HashMap<String, Object>(configs);
                        merged.putAll(awsConfig);
                        delegate.configure(merged, isKey);

                        // The facade built by configure() is discarded: it cannot carry our proxied client.
                        if (proxySettings.isPresent()) {
                            closeQuietly(httpClient);
                            httpClient = buildHttpClient(proxySettings.get());
                            delegate.setGlueSchemaRegistrySerializationFacade(
                                GlueSchemaRegistrySerializationFacade.builder()
                                    .credentialProvider(credentialsProvider)
                                    .glueSchemaRegistryConfiguration(proxiedConfiguration(merged, httpClient))
                                    .build()
                            );
                        }
                    }

                    @Override
                    public byte[] serialize(String topic, Object data) {
                        return delegate.serialize(topic, data);
                    }

                    @Override
                    public byte[] serialize(String topic, Headers headers, Object data) {
                        return delegate.serialize(topic, headers, data);
                    }

                    @Override
                    public void close() {
                        try {
                            delegate.close();
                        } finally {
                            closeQuietly(httpClient);
                            httpClient = null;
                        }
                    }
                };
            }
            default -> throw new IllegalArgumentException("SerdeType not supported by AWS Glue Schema Registry serializer: " + valueSerdeType + ". Only AVRO is currently supported.");
        };
    }

    @Override
    public Deserializer<?> getDeserializer(RunContext runContext, SerdeType valueSerdeType)
        throws IllegalVariableEvaluationException {

        var awsConfig = buildConfig(runContext);
        var credentialsProvider = buildCredentialsProvider(runContext);
        var proxySettings = resolveProxy(runContext);

        return switch (valueSerdeType) {
            case AVRO -> {
                // Construct with credentials so they are preserved across subsequent configure() calls.
                var inner = new AWSKafkaAvroDeserializer(credentialsProvider, null);
                yield new AwsGlueGenericRecordToMapDeserializer(inner) {
                    private SdkHttpClient httpClient;

                    @Override
                    public void configure(Map<String, ?> configs, boolean isKey) {
                        // Merge user serdeProperties with our AWS config; AWS config takes precedence
                        var merged = new HashMap<String, Object>(configs);
                        merged.putAll(awsConfig);
                        super.configure(merged, isKey);

                        // The facade built by configure() is discarded: it cannot carry our proxied client.
                        if (proxySettings.isPresent()) {
                            closeQuietly(httpClient);
                            httpClient = buildHttpClient(proxySettings.get());
                            inner.setGlueSchemaRegistryDeserializationFacade(
                                new GlueSchemaRegistryDeserializationFacade(proxiedConfiguration(merged, httpClient), credentialsProvider)
                            );
                        }
                    }

                    @Override
                    public void close() {
                        try {
                            super.close();
                        } finally {
                            closeQuietly(httpClient);
                            httpClient = null;
                        }
                    }
                };
            }
            default -> throw new IllegalArgumentException("SerdeType not supported by AWS Glue Schema Registry deserializer: " + valueSerdeType + ". Only AVRO is currently supported.");
        };
    }

    private Optional<ProxySettings> resolveProxy(RunContext runContext) throws IllegalVariableEvaluationException {
        if (this.proxy == null) {
            return Optional.empty();
        }

        var rType = runContext.render(this.proxy.getType()).as(Proxy.Type.class).orElse(Proxy.Type.DIRECT);
        switch (rType) {
            case DIRECT -> {
                var rDirectAddress = runContext.render(this.proxy.getAddress()).as(String.class).orElse(null);
                if (rDirectAddress != null && !rDirectAddress.isBlank()) {
                    throw new IllegalArgumentException(
                        "schemaRegistryVendor.proxy.address is set but proxy.type is DIRECT (the default); set proxy.type: HTTP to use the proxy"
                    );
                }
                return Optional.empty();
            }
            case SOCKS -> throw new IllegalArgumentException(
                "schemaRegistryVendor.proxy: SOCKS proxies are not supported by the AWS Glue Schema Registry client; use an HTTP proxy"
            );
            default -> {
            }
        }

        var rAddress = runContext.render(this.proxy.getAddress()).as(String.class).orElse(null);
        var rPort = runContext.render(this.proxy.getPort()).as(Integer.class).orElse(null);
        if (rAddress == null || rAddress.isBlank() || rPort == null) {
            throw new IllegalArgumentException("schemaRegistryVendor.proxy: both `address` and `port` are required for an HTTP proxy");
        }

        var rUsername = runContext.render(this.proxy.getUsername()).as(String.class).orElse(null);
        var rPassword = runContext.render(this.proxy.getPassword()).as(String.class).orElse(null);
        var hasCredentials = rUsername != null && rPassword != null;

        return Optional.of(new ProxySettings(
            proxyEndpoint(rAddress, rPort),
            hasCredentials ? rUsername : null,
            hasCredentials ? rPassword : null
        ));
    }

    static URI proxyEndpoint(String address, int port) {
        try {
            return new URI("http", null, address, port, null, null, null);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("schemaRegistryVendor.proxy.address is not a valid host name or IP address", e);
        }
    }

    private static SdkHttpClient buildHttpClient(ProxySettings settings) {
        var hasCredentials = settings.username() != null;
        return ApacheHttpClient.builder()
            .proxyConfiguration(software.amazon.awssdk.http.apache.ProxyConfiguration.builder()
                .endpoint(settings.endpoint())
                .username(settings.username())
                .password(settings.password())
                .preemptiveBasicAuthenticationEnabled(hasCredentials)
                .useSystemPropertyValues(false)
                .useEnvironmentVariableValues(false)
                .build())
            .build();
    }

    private static GlueSchemaRegistryConfiguration proxiedConfiguration(Map<String, ?> merged, SdkHttpClient client) {
        var configuration = new GlueSchemaRegistryConfiguration(merged);
        configuration.setUserAgentApp(UserAgents.KAFKA);
        configuration.setHttpClientBuilder(new FixedHttpClientBuilder(client));
        return configuration;
    }

    private static void closeQuietly(SdkHttpClient client) {
        if (client != null) {
            client.close();
        }
    }

    // Credentials must never reach logs, so toString is overridden.
    private record ProxySettings(URI endpoint, String username, String password) {
        @Override
        public String toString() {
            return "ProxySettings[endpoint=" + endpoint.getHost() + ":" + endpoint.getPort() + "]";
        }
    }

    // Hands the plugin-owned client to the SDK, which never closes a client it did not build.
    private static final class FixedHttpClientBuilder implements SdkHttpClient.Builder<FixedHttpClientBuilder> {
        private final SdkHttpClient client;

        private FixedHttpClientBuilder(SdkHttpClient client) {
            this.client = client;
        }

        @Override
        public SdkHttpClient buildWithDefaults(AttributeMap serviceDefaults) {
            return client;
        }
    }

    private AwsCredentialsProvider buildCredentialsProvider(RunContext runContext)
        throws IllegalVariableEvaluationException {

        var rAccessKey = this.accessKey != null
            ? runContext.render(this.accessKey).as(String.class).orElse(null)
            : null;
        var rSecretKey = this.secretKey != null
            ? runContext.render(this.secretKey).as(String.class).orElse(null)
            : null;

        if (rAccessKey != null && rSecretKey != null) {
            return StaticCredentialsProvider.create(AwsBasicCredentials.create(rAccessKey, rSecretKey));
        }

        // Fall back to the default chain (env vars, instance profile, etc.)
        return DefaultCredentialsProvider.create();
    }

    private Map<String, Object> buildConfig(RunContext runContext)
        throws IllegalVariableEvaluationException {

        var rRegion = runContext.render(this.region).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("AWS region must be defined for Glue Schema Registry"));

        Map<String, Object> config = new HashMap<>();
        config.put("region", rRegion);
        config.put("aws.region", rRegion);
        // Required by AWSKafkaAvroDeserializer to return GenericRecord instead of SpecificRecord
        config.put("avroRecordType", "GENERIC_RECORD");

        if (this.endpoint != null) {
            runContext.render(this.endpoint).as(String.class).ifPresent(v -> {
                config.put("endpoint", v);
                config.put("aws.glue.endpoint", v);
            });
        }

        return config;
    }
}
