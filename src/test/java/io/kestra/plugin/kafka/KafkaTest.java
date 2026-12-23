package io.kestra.plugin.kafka;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.google.common.collect.ImmutableMap;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.storages.StorageInterface;
import io.kestra.core.tenant.TenantService;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.kafka.registry.AwsGlueSchemaRegistry;
import io.kestra.plugin.kafka.serdes.SerdeType;
import io.micronaut.context.annotation.Value;
import jakarta.inject.Inject;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import reactor.core.publisher.Flux;

import java.io.*;
import java.net.URI;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.util.*;
import java.util.stream.Stream;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertEquals;

@KestraTest
public class KafkaTest {
    public static final String AVRO_SCHEMA_SIMPLE = "{\"type\":\"record\",\"name\":\"twitter_schema\",\"namespace\":\"com.miguno.avro\",\"fields\":[{\"name\":\"username\",\"type\":\"string\",\"doc\":\"Name of the user account on Twitter.com\"},{\"name\":\"tweet\",\"type\":\"string\",\"doc\":\"The content of the user's Twitter message\"},{\"name\":\"timestamp\",\"type\":\"long\",\"doc\":\"Unix epoch time in milliseconds\"}],\"doc:\":\"A basic schema for storing Twitter messages\"}";
    public static final String AVRO_SCHEMA_COMPLEX = """
        {
            "type": "record",
            "name": "twitter_schema",
            "namespace": "io.kestra.examples",
            "fields": [
              {
                "name": "username",
                "type": "string"
              },
              {
                "name": "tweet",
                "type": "string"
              },
              {
                "name": "stat",
                "type": {
                  "type": "record",
                  "name": "stat",
                  "fields": [
                    {
                      "name": "followers_count",
                      "type": "long"
                    }
                  ]
                }
              }
            ]
          }
        """;

    @Inject
    private RunContextFactory runContextFactory;

    @Inject
    private StorageInterface storageInterface;

    @Value("${kafka.bootstrap}")
    private String bootstrap;

    @Value("${kafka.registry}")
    private String registry;

    @SuppressWarnings("unchecked")
    @Test
    void fromAsString() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();

        File tempFile = File.createTempFile(this.getClass().getSimpleName().toLowerCase() + "_", ".trs");
        try (var output = new BufferedOutputStream(new FileOutputStream(tempFile), FileSerde.BUFFER_SIZE)) {
            for (int i = 0; i < 50; i++) {
                HashMap<Object, Object> data = new HashMap<>();
                data.put("username", "Kestra-" + i);
                data.put("tweet", "Kestra is open source");
                data.put("timestamp", System.currentTimeMillis() / 1000);
                data.put("instant", ZonedDateTime.parse("2022-01-03T00:00:00+01:00").toInstant());
                data.put("zonedDatetimeMillis", ZonedDateTime.parse("2022-01-03T00:00:00+01:00"));
                data.put("zonedDatetimeMicros", ZonedDateTime.parse("2022-01-03T00:00:00+01:00"));
                data.put("offsetDatetimeMillis", OffsetDateTime.parse("2022-01-03T00:00:00+01:00"));
                data.put("offsetDatetimeMicros", OffsetDateTime.parse("2022-01-03T00:00:00+01:00"));
                data.put("unionLogical", i < 25 ? ZonedDateTime.parse("2022-01-03T00:00:00+01:00").toInstant() : null);

                FileSerde.write(output, ImmutableMap.builder()
                    .put("key", "key-" + i)
                    .put("value", data)
                    .put("timestamp", Instant.now().toEpochMilli())
                    .build()
                );
            }
        }

        URI uri = storageInterface.put(TenantService.MAIN_TENANT, null, URI.create("/" + IdUtils.create() + ".ion"), new FileInputStream(tempFile));

        Produce task = Produce.builder()
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .serdeProperties(Property.ofValue(Map.of("schema.registry.url", this.registry, "avro.use.logical.type.converters", "true")))
            .valueAvroSchema(Property.ofValue(
                "{\"type\":\"record\",\"name\":\"twitter_schema\",\"namespace\":\"com.miguno.avro\",\"fields\":[" +
                    "{\"name\":\"username\",\"type\":\"string\"}," +
                    "{\"name\":\"tweet\",\"type\":\"string\"}," +
                    "{\"name\":\"timestamp\",\"type\":\"long\"}," +
                    "{\"name\":\"instant\",\"type\":{\"type\":\"long\",\"logicalType\":\"timestamp-millis\"}}," +
                    "{\"name\":\"zonedDatetimeMillis\",\"type\":{\"type\":\"long\",\"logicalType\":\"timestamp-millis\"}}," +
                    "{\"name\":\"zonedDatetimeMicros\",\"type\":{\"type\":\"long\",\"logicalType\":\"timestamp-micros\"}}," +
                    "{\"name\":\"offsetDatetimeMillis\",\"type\":{\"type\":\"long\",\"logicalType\":\"timestamp-millis\"}}," +
                    "{\"name\":\"offsetDatetimeMicros\",\"type\":{\"type\":\"long\",\"logicalType\":\"timestamp-micros\"}}," +
                    "{\"name\":\"unionLogical\",\"type\":[{\"type\":\"long\",\"logicalType\":\"timestamp-millis\"},\"null\"]}" +
                    "]}")
            )
            .keySerializer(Property.ofValue(SerdeType.STRING))
            .valueSerializer(Property.ofValue(SerdeType.AVRO))
            .topic(Property.ofValue(topic))
            .from(uri.toString())
            .build();

        Produce.Output runOutput = task.run(runContext);
        assertThat(runOutput.getMessagesCount(), is(50));

        Consume consume = Consume.builder()
            .properties(Property.ofValue(Map.of(
                "bootstrap.servers", this.bootstrap,
                "auto.offset.reset", "earliest",
                "max.poll.records", "15"
            )))
            .groupId(Property.ofValue(IdUtils.create()))
            .serdeProperties(task.getSerdeProperties())
            .keyDeserializer(task.getKeySerializer())
            .valueDeserializer(task.getValueSerializer())
            .pollDuration(Property.ofValue(Duration.ofSeconds(5)))
            .topic(topic)
            .build();

        Consume.Output consumeOutput = consume.run(runContext);
        assertThat(consumeOutput.getMessagesCount(), is(50));

        List<Map<String, Object>> result = new ArrayList<>();
        try (var inputStream = new BufferedInputStream(storageInterface.get(TenantService.MAIN_TENANT, null, consumeOutput.getUri()), FileSerde.BUFFER_SIZE)) {
            FileSerde.read(inputStream, r -> result.add((Map<String, Object>) r));
        }

        assertThat(result.size(), is(50));

        Map<String, Object> value = (Map<String, Object>) result.get(0).get("value");
        assertThat(value.get("instant"), is(ZonedDateTime.parse("2022-01-03T00:00:00+01:00").toInstant()));
        assertThat(value.get("zonedDatetimeMillis"), is(ZonedDateTime.parse("2022-01-03T00:00:00+01:00").toInstant()));
        assertThat(value.get("zonedDatetimeMicros"), is(ZonedDateTime.parse("2022-01-03T00:00:00+01:00").toInstant()));
        assertThat(value.get("offsetDatetimeMillis"), is(ZonedDateTime.parse("2022-01-03T00:00:00+01:00").toInstant()));
        assertThat(value.get("offsetDatetimeMicros"), is(ZonedDateTime.parse("2022-01-03T00:00:00+01:00").toInstant()));
        assertThat(value.get("unionLogical"), is(ZonedDateTime.parse("2022-01-03T00:00:00+01:00").toInstant()));

        value = (Map<String, Object>) result.get(49).get("value");
        assertThat(value.get("unionLogical"), is(nullValue()));
    }

    @Test
    void fromAsMapAvro() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();

        Produce task = Produce.builder()
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .serdeProperties(Property.ofValue(Map.of("schema.registry.url", this.registry)))
            .valueAvroSchema(Property.ofValue(AVRO_SCHEMA_SIMPLE))
            .keySerializer(Property.ofValue(SerdeType.STRING))
            .valueSerializer(Property.ofValue(SerdeType.AVRO))
            .topic(Property.ofValue(topic))
            .from(record())
            .build();

        Produce.Output runOutput = task.run(runContext);
        assertThat(runOutput.getMessagesCount(), is(1));

        Consume consume = Consume.builder()
            .properties(Property.ofValue(Map.of(
                "bootstrap.servers", this.bootstrap,
                "max.poll.records", "15"
            )))
            .serdeProperties(task.getSerdeProperties())
            .keyDeserializer(task.getKeySerializer())
            .valueDeserializer(task.getValueSerializer())
            .pollDuration(Property.ofValue(Duration.ofSeconds(5)))
            .topic(topic)
            .build();

        Consume.Output consumeOutput = consume.run(runContext);
        assertThat(consumeOutput.getMessagesCount(), is(1));
    }

    static Stream<Arguments> sourceAsMap() {
        // Map to test null value in not Void serializer
        HashMap<String, Object> map = new HashMap<>();
        map.put("key", "string");
        map.put("value", null);
        map.put("timestamp", Instant.now().toEpochMilli());

        // Map to test Void serializer
        HashMap<String, Object> mapVoid = new HashMap<>();
        map.put("key", "{\"Test\":\"OK\"}");
        map.put("value", null);
        map.put("timestamp", Instant.now().toEpochMilli());

        return Stream.of(
            Arguments.of(SerdeType.STRING, SerdeType.STRING, ImmutableMap.builder()
                .put("key", "{{ \"apple\" ~ \"pear\" ~ \"banana\" }}")
                .put("value", "{{ max(5,10) }}")
                .put("timestamp", Instant.now().toEpochMilli())
                .build()),
            Arguments.of(SerdeType.DOUBLE, SerdeType.LONG, ImmutableMap.builder()
                .put("key", 1.2D)
                .put("value", 1L)
                .put("timestamp", Instant.now().toEpochMilli())
                .build()),

            // Used to test null value insertion
            Arguments.of(SerdeType.STRING, SerdeType.STRING, map),
            Arguments.of(SerdeType.SHORT, SerdeType.BYTE_ARRAY, ImmutableMap.builder()
                .put("key", (short) 5)
                .put("value", new byte[]{0b000101})
                .put("timestamp", Instant.now().toEpochMilli())
                .build()),
            Arguments.of(SerdeType.BYTE_BUFFER, SerdeType.UUID, ImmutableMap.builder()
                .put("key", ByteBuffer.allocate(10))
                .put("value", UUID.randomUUID())
                .put("timestamp", Instant.now().toEpochMilli())
                .build()),
            Arguments.of(SerdeType.JSON, SerdeType.VOID, mapVoid)
        );
    }

    @ParameterizedTest
    @MethodSource("sourceAsMap")
    void fromAsMap(SerdeType keySerializer, SerdeType valueSerializer, Map<Object, Object> from) throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();

        Produce task = Produce.builder()
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .serdeProperties(Property.ofValue(Map.of("schema.registry.url", this.registry)))
            .keySerializer(Property.ofValue(keySerializer))
            .valueSerializer(Property.ofValue(valueSerializer))
            .topic(Property.ofValue(topic))
            .from(from)
            .build();

        Produce.Output runOutput = task.run(runContext);

        assertThat(runOutput.getMessagesCount(), is(1));

        Consume consume = Consume.builder()
            .properties(Property.ofValue(Map.of(
                "bootstrap.servers", this.bootstrap,
                "max.poll.records", "15"
            )))
            .serdeProperties(task.getSerdeProperties())
            .keyDeserializer(task.getKeySerializer())
            .valueDeserializer(task.getValueSerializer())
            .pollDuration(Property.ofValue(Duration.ofSeconds(5)))
            .topic(List.of(topic))
            .build();

        Consume.Output consumeOutput = consume.run(runContext);
        assertThat(consumeOutput.getMessagesCount(), is(1));
    }

    @Test
    void fromAsArray() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();

        Produce task = Produce.builder()
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .serdeProperties(Property.ofValue(Map.of("schema.registry.url", this.registry)))
            .valueAvroSchema(Property.ofValue(AVRO_SCHEMA_SIMPLE))
            .keySerializer(Property.ofValue(SerdeType.STRING))
            .valueSerializer(Property.ofValue(SerdeType.AVRO))
            .topic(Property.ofValue(topic))
            .from(List.of(record(), record()))
            .build();

        Produce.Output runOutput = task.run(runContext);

        assertThat(runOutput.getMessagesCount(), is(2));

        Consume consume = Consume.builder()
            .properties(Property.ofValue(Map.of(
                "bootstrap.servers", this.bootstrap,
                "max.poll.records", "15"
            )))
            .serdeProperties(task.getSerdeProperties())
            .keyDeserializer(task.getKeySerializer())
            .valueDeserializer(task.getValueSerializer())
            .pollDuration(Property.ofValue(Duration.ofSeconds(5)))
            .topic(List.of(topic))
            .build();

        Consume.Output consumeOutput = consume.run(runContext);
        assertThat(consumeOutput.getMessagesCount(), is(2));
    }

    @Test
    void consumeProduce() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();
        File tempFile = createRecordFile();
        URI uri = storageInterface.put(TenantService.MAIN_TENANT, null, URI.create("/" + IdUtils.create() + ".ion"), new FileInputStream(tempFile));

        Produce task = createProduceTask(topic, uri);
        Produce.Output runOutput = task.run(runContext);
        assertThat(runOutput.getMessagesCount(), is(1));

        Consume consume = Consume.builder()
            .properties(Property.ofValue(Map.of(
                "bootstrap.servers", this.bootstrap,
                "max.poll.records", "15"
            )))
            .keyDeserializer(Property.ofValue(SerdeType.STRING))
            .valueDeserializer(Property.ofValue(SerdeType.STRING))
            .pollDuration(Property.ofValue(Duration.ofSeconds(5)))
            .topic(List.of(topic))
            .build();
        Consume.Output consumeOutput = consume.run(runContext);
        assertThat(consumeOutput.getMessagesCount(), is(1));
        assertOutputFile(runContext, consumeOutput);
        Produce reproduce = createProduceTask(topic, consumeOutput.getUri());
        Produce.Output reproduceRunOutput = reproduce.run(runContext);
        assertThat(reproduceRunOutput.getMessagesCount(), is(1));
    }

    @Test
    void invalidBrokers() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();

        TimeoutException e = assertThrows(TimeoutException.class, () -> {
            Produce task = Produce.builder()
                .properties(Property.ofValue(Map.of("bootstrap.servers", "localhost:1234", "max.block.ms", "1000")))
                .transactional(Property.ofValue(false)) // if transactional the exception would be 'java.lang.IllegalStateException: Cannot attempt operation `commitTransaction` because the previous call to `initTransactions` timed out and must be retried'
                .topic(Property.ofValue(topic))
                .from(List.of(record(), record()))
                .build();

            task.run(runContext);
        });
        assertThat(e.getMessage(), containsString("not present in metadata"));


        e = assertThrows(TimeoutException.class, () -> {
            Consume task = Consume.builder()
                .properties(Property.ofValue(Map.of("bootstrap.servers", "localhost:1234", "default.api.timeout.ms", "1000")))
                .topic(topic)
                .build();

            task.run(runContext);
        });
        assertThat(e.getMessage(), containsString("Timeout expired"));

        SerializationException ex = assertThrows(SerializationException.class, () -> {
            Produce task = Produce.builder()
                .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
                .serdeProperties(Property.ofValue(Map.of("schema.registry.url", "http://localhost:1234")))
                .valueAvroSchema(Property.ofValue(AVRO_SCHEMA_SIMPLE))
                .keySerializer(Property.ofValue(SerdeType.STRING))
                .valueSerializer(Property.ofValue(SerdeType.AVRO))
                .topic(Property.ofValue(topic))
                .from(record())
                .build();

            task.run(runContext);
        });

        assertThat(ex.getCause().getMessage(), containsString("Connection refused"));
    }

    @Test
    void produceComplexAvro() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();

        HashMap<String, Object> map = new HashMap<>();
        map.put("username", "loic");
        map.put("tweet", "Something clever");
        map.put("stat", Map.of("followers_count", 10L));

        Produce reproduce = Produce.builder()
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .serdeProperties(Property.ofValue(Map.of("schema.registry.url", this.registry)))
            .keySerializer(Property.ofValue(SerdeType.STRING))
            .valueSerializer(Property.ofValue(SerdeType.AVRO))
            .topic(Property.ofValue(topic))
            .valueAvroSchema(Property.ofValue(AVRO_SCHEMA_COMPLEX))
            .from(Map.of("value", map))
            .build();
        Produce.Output reproduceRunOutput = reproduce.run(runContext);
        assertThat(reproduceRunOutput.getMessagesCount(), is(1));
    }

    @Test
    void produceAvro_withIntegerAsLong() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();

        Map<String, Object> value = Map.of("number", 42);

        Produce task = Produce.builder()
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .serdeProperties(Property.ofValue(Map.of("schema.registry.url", this.registry)))
            .keySerializer(Property.ofValue(SerdeType.STRING))
            .valueSerializer(Property.ofValue(SerdeType.AVRO))
            .topic(Property.ofValue(topic))
            .valueAvroSchema(Property.ofValue("""
                {
                  "type": "record",
                  "name": "Sample",
                  "namespace": "io.kestra.examples",
                  "fields": [
                    {
                      "name": "number",
                      "type": "long"
                    }
                  ]
                }
                """))
            .from(Map.of("value", value))
            .build();

        Produce.Output output = task.run(runContext);
        assertThat(output.getMessagesCount(), is(1));
    }

    @Test
    void produceAvro_withDoubleAsFloat() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();

        Map<String, Object> value = Map.of("number", 42.0d);

        Produce task = Produce.builder()
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .serdeProperties(Property.ofValue(Map.of("schema.registry.url", this.registry)))
            .keySerializer(Property.ofValue(SerdeType.STRING))
            .valueSerializer(Property.ofValue(SerdeType.AVRO))
            .topic(Property.ofValue(topic))
            .valueAvroSchema(Property.ofValue("""
                {
                  "type": "record",
                  "name": "Sample",
                  "namespace": "io.kestra.examples",
                  "fields": [
                    {
                      "name": "number",
                      "type": "float"
                    }
                  ]
                }
                """))
            .from(Map.of("value", value))
            .build();

        Produce.Output output = task.run(runContext);
        assertThat(output.getMessagesCount(), is(1));
    }

    @Test
    void produceAvro_withUnion_andRecord() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();

        Map<String, Object> value = Map.of("product", Map.of("id", "v1"));

        Produce task = Produce.builder()
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .serdeProperties(Property.ofValue(Map.of("schema.registry.url", this.registry)))
            .keySerializer(Property.ofValue(SerdeType.STRING))
            .valueSerializer(Property.ofValue(SerdeType.AVRO))
            .topic(Property.ofValue(topic))
            .valueAvroSchema(Property.ofValue("""
                {
                  "type": "record",
                  "name": "Sample",
                  "namespace": "io.kestra.examples",
                  "fields": [
                    {
                      "name": "product",
                      "type": [
                        "null",
                        {"type": "record", "name": "Version", "fields": [{"name": "id", "type": "string"}]}
                      ]
                    }
                  ]
                }
                """))
            .from(Map.of("value", value))
            .build();

        Produce.Output output = task.run(runContext);
        assertThat(output.getMessagesCount(), is(1));
    }


    @Test
    void produceAvro_withUnion_andRecord_null() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();

        Map<String, Object> value = new LinkedHashMap<>();
        value.put("product", null);

        Produce task = Produce.builder()
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .serdeProperties(Property.ofValue(Map.of("schema.registry.url", this.registry)))
            .keySerializer(Property.ofValue(SerdeType.STRING))
            .valueSerializer(Property.ofValue(SerdeType.AVRO))
            .topic(Property.ofValue(topic))
            .valueAvroSchema(Property.ofValue("""
                {
                  "type": "record",
                  "name": "Sample",
                  "namespace": "io.kestra.examples",
                  "fields": [
                    {
                      "name": "product",
                      "type": [
                        "null",
                        {"type": "record", "name": "Version", "fields": [{"name": "id", "type": "string"}]}
                      ]
                    }
                  ]
                }
                """))
            .from(Map.of("value", value))
            .build();

        Produce.Output output = task.run(runContext);
        assertThat(output.getMessagesCount(), is(1));
    }

    @Test
    void produceAvro_withRecord() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();

        Map<String, Object> value = Map.of("address", Map.of("city", "Paris", "country", "FR", "longitude", 2.3522, "latitude", 48.8566));

        Produce task = Produce.builder()
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .serdeProperties(Property.ofValue(Map.of("schema.registry.url", this.registry)))
            .keySerializer(Property.ofValue(SerdeType.STRING))
            .valueSerializer(Property.ofValue(SerdeType.AVRO))
            .topic(Property.ofValue(topic))
            .valueAvroSchema(Property.ofValue("""
                {
                  "type": "record",
                  "name": "Sample",
                  "namespace": "io.kestra.examples",
                  "fields": [
                    {
                      "name": "address",
                      "type": {
                        "type": "record",
                        "name": "Address",
                        "fields": [
                          {"name": "city", "type": "string"},
                          {"name": "country", "type": "string"},
                          {"name": "longitude", "type": "float"},
                          {"name": "latitude", "type": "float"}
                        ]
                      }
                    }
                  ]
                }
                """))
            .from(Map.of("value", value))
            .build();

        Produce.Output output = task.run(runContext);
        assertThat(output.getMessagesCount(), is(1));
    }

    @Test
    void produceAvro_withMap() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();

        Map<String, Object> value = Map.of("map", Map.of("foo", 42, "bar", 17));

        Produce task = Produce.builder()
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .serdeProperties(Property.ofValue(Map.of("schema.registry.url", this.registry)))
            .keySerializer(Property.ofValue(SerdeType.STRING))
            .valueSerializer(Property.ofValue(SerdeType.AVRO))
            .topic(Property.ofValue(topic))
            .valueAvroSchema(Property.ofValue("""
                {
                  "type": "record",
                  "name": "Sample",
                  "namespace": "io.kestra.examples",
                  "fields": [
                    {
                      "name": "map",
                      "type": {"type": "map", "values": "int"}
                    }
                  ]
                }
                """))
            .from(Map.of("value", value))
            .build();

        Produce.Output output = task.run(runContext);
        assertThat(output.getMessagesCount(), is(1));
    }

    @Test
    void produceAvro_withMap_andRecord() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();

        Map<String, Object> value = Map.of("map", Map.of("foo", Map.of("id", "v1"), "bar", Map.of("id", "v2")));

        Produce task = Produce.builder()
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .serdeProperties(Property.ofValue(Map.of("schema.registry.url", this.registry)))
            .keySerializer(Property.ofValue(SerdeType.STRING))
            .valueSerializer(Property.ofValue(SerdeType.AVRO))
            .topic(Property.ofValue(topic))
            .valueAvroSchema(Property.ofValue("""
                {
                  "type": "record",
                  "name": "Sample",
                  "namespace": "io.kestra.examples",
                  "fields": [
                    {
                      "name": "map",
                      "type": {"type": "map", "values": {"type": "record", "name": "Version", "fields": [{"name": "id", "type": "string"}]}}
                    }
                  ]
                }
                """))
            .from(Map.of("value", value))
            .build();

        Produce.Output output = task.run(runContext);
        assertThat(output.getMessagesCount(), is(1));
    }

    @Test
    void produceAvro_withArray() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();

        Map<String, Object> value = Map.of("array", List.of("foo", "bar"));

        Produce task = Produce.builder()
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .serdeProperties(Property.ofValue(Map.of("schema.registry.url", this.registry)))
            .keySerializer(Property.ofValue(SerdeType.STRING))
            .valueSerializer(Property.ofValue(SerdeType.AVRO))
            .topic(Property.ofValue(topic))
            .valueAvroSchema(Property.ofValue("""
                {
                  "type": "record",
                  "name": "Sample",
                  "namespace": "io.kestra.examples",
                  "fields": [
                    {
                      "name": "array",
                      "type": {"type": "array", "items": "string"}
                    }
                  ]
                }
                """))
            .from(Map.of("value", value))
            .build();

        Produce.Output output = task.run(runContext);
        assertThat(output.getMessagesCount(), is(1));
    }

    @Test
    void produceAvro_withArray_andRecord() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();

        Map<String, Object> value = Map.of("array", List.of(Map.of("id", "v1"), Map.of("id", "v2")));

        Produce task = Produce.builder()
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .serdeProperties(Property.ofValue(Map.of("schema.registry.url", this.registry)))
            .keySerializer(Property.ofValue(SerdeType.STRING))
            .valueSerializer(Property.ofValue(SerdeType.AVRO))
            .topic(Property.ofValue(topic))
            .valueAvroSchema(Property.ofValue("""
                {
                  "type": "record",
                  "name": "Sample",
                  "namespace": "io.kestra.examples",
                  "fields": [
                    {
                      "name": "array",
                      "type": {"type": "array", "items": {"type": "record", "name": "Version", "fields": [{"name": "id", "type": "string"}]}}
                    }
                  ]
                }
                """))
            .from(Map.of("value", value))
            .build();

        Produce.Output output = task.run(runContext);
        assertThat(output.getMessagesCount(), is(1));
    }

    @Test
    void produceAvro_withEnum() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();

        Map<String, Object> value = Map.of("state", "SUCCESS");

        Produce task = Produce.builder()
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .serdeProperties(Property.ofValue(Map.of("schema.registry.url", this.registry)))
            .keySerializer(Property.ofValue(SerdeType.STRING))
            .valueSerializer(Property.ofValue(SerdeType.AVRO))
            .topic(Property.ofValue(topic))
            .valueAvroSchema(Property.ofValue("""
                {
                  "type": "record",
                  "name": "Sample",
                  "namespace": "io.kestra.examples",
                  "fields": [
                    {
                      "name": "state",
                      "type": {"name": "StateEnum", "type": "enum", "symbols": ["SUCCESS", "FAILED"]}
                    }
                  ]
                }
                """))
            .from(Map.of("value", value))
            .build();

        Produce.Output output = task.run(runContext);
        assertThat(output.getMessagesCount(), is(1));
    }

    @Test
    void produceAvro_withFixed() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();

        Map<String, Object> value = Map.of("base64", Base64.getEncoder().encode("Hello, World!".getBytes(UTF_8)));

        Produce task = Produce.builder()
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .serdeProperties(Property.ofValue(Map.of("schema.registry.url", this.registry)))
            .keySerializer(Property.ofValue(SerdeType.STRING))
            .valueSerializer(Property.ofValue(SerdeType.AVRO))
            .topic(Property.ofValue(topic))
            .valueAvroSchema(Property.ofValue("""
                {
                  "type": "record",
                  "name": "Sample",
                  "namespace": "io.kestra.examples",
                  "fields": [
                    {
                      "name": "base64",
                      "type": {"name": "Base64", "type": "fixed", "size": 16}
                    }
                  ]
                }
                """))
            .from(Map.of("value", value))
            .build();

        Produce.Output output = task.run(runContext);
        assertThat(output.getMessagesCount(), is(1));
    }

    @Test
    void shouldConsumeGivenTopicPattern() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();
        File tempFile = createRecordFile();
        URI uri = storageInterface.put(TenantService.MAIN_TENANT, null, URI.create("/" + IdUtils.create() + ".ion"), new FileInputStream(tempFile));

        Produce task = createProduceTask(topic, uri);
        Produce.Output runOutput = task.run(runContext);
        assertThat(runOutput.getMessagesCount(), is(1));

        Consume consume = Consume.builder()
            .properties(Property.ofValue(Map.of(
                "bootstrap.servers", this.bootstrap,
                "max.poll.records", "15",
                "auto.offset.reset", "earliest",
                "metadata.max.age.ms", "100"
            )))
            .keyDeserializer(Property.ofValue(SerdeType.STRING))
            .valueDeserializer(Property.ofValue(SerdeType.STRING))
            .pollDuration(Property.ofValue(Duration.ofSeconds(5)))
            .topicPattern(Property.ofValue(topic.substring(0, 6) + ".*"))
            .groupId(Property.ofValue(IdUtils.create()))
            .build();
        Consume.Output consumeOutput = consume.run(runContext);
        assertThat(consumeOutput.getMessagesCount(), is(1));
        assertOutputFile(runContext, consumeOutput);
        Produce reproduce = createProduceTask(topic, consumeOutput.getUri());
        Produce.Output reproduceRunOutput = reproduce.run(runContext);
        assertThat(reproduceRunOutput.getMessagesCount(), is(1));
    }

    @Test
    void shouldConsumeGivenTopicPartition() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();
        File tempFile = createRecordFile();
        URI uri = storageInterface.put(TenantService.MAIN_TENANT, null, URI.create("/" + IdUtils.create() + ".ion"), new FileInputStream(tempFile));

        Produce task = createProduceTask(topic, uri);
        Produce.Output runOutput = task.run(runContext);
        assertThat(runOutput.getMessagesCount(), is(1));

        Consume consume = Consume.builder()
            .properties(Property.ofValue(Map.of(
                "bootstrap.servers", this.bootstrap,
                "max.poll.records", "15",
                "auto.offset.reset", "earliest",
                "metadata.max.age.ms", "100"
            )))
            .keyDeserializer(Property.ofValue(SerdeType.STRING))
            .valueDeserializer(Property.ofValue(SerdeType.STRING))
            .pollDuration(Property.ofValue(Duration.ofSeconds(5)))
            .topic(topic)
            .partitions(Property.ofValue(List.of(0)))
            .groupId(Property.ofValue(IdUtils.create()))
            .build();

        Consume.Output consumeOutput = consume.run(runContext);
        assertThat(consumeOutput.getMessagesCount(), is(1));

        assertOutputFile(runContext, consumeOutput);
        Produce reproduce = createProduceTask(topic, consumeOutput.getUri());
        Produce.Output reproduceRunOutput = reproduce.run(runContext);
        assertThat(reproduceRunOutput.getMessagesCount(), is(1));
    }

    @Test
    void onSerdeError_shouldSkip() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();

        Produce task = Produce.builder()
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .serdeProperties(Property.ofValue(Map.of("schema.registry.url", this.registry)))
            .valueAvroSchema(Property.ofValue(AVRO_SCHEMA_SIMPLE))
            .keySerializer(Property.ofValue(SerdeType.STRING))
            .valueSerializer(Property.ofValue(SerdeType.AVRO))
            .topic(Property.ofValue(topic))
            .from(record())
            .build();

        Produce.Output runOutput = task.run(runContext);
        assertThat(runOutput.getMessagesCount(), is(1));

        Consume consume = Consume.builder()
            .properties(Property.ofValue(Map.of(
                "bootstrap.servers", this.bootstrap,
                "max.poll.records", "15"
            )))
            .serdeProperties(task.getSerdeProperties())
            .keyDeserializer(task.getKeySerializer())
            .valueDeserializer(Property.ofValue(SerdeType.JSON))
            .pollDuration(Property.ofValue(Duration.ofSeconds(5)))
            .onSerdeError(KafkaConsumerInterface.OnSerdeError.builder()
                .type(Property.ofValue((KafkaConsumerInterface.OnSerdeErrorBehavior.SKIPPED)))
                .build()
            )
            .topic(topic)
            .build();

        Consume.Output consumeOutput = consume.run(runContext);
        assertThat(consumeOutput.getMessagesCount(), nullValue());
    }

    @Test
    void produceAndConsumeWithAwsGlue() throws Exception {
        WireMockServer glueMock = new WireMockServer(8086);
        glueMock.start();

        try {
            configureFor("localhost", 8086);

            // Stub for schema registration / lookup
            glueMock.stubFor(post(urlEqualTo("/"))
                .willReturn(aResponse()
                    .withStatus(200)
                    .withBody("""
                        {
                          "SchemaVersionId": "11111111-1111-1111-1111-111111111111",
                          "SchemaArn": "arn:aws:glue:eu-west-1:123456789012:schema/test-registry/twitter_schema",
                          "SchemaName": "twitter_schema",
                          "DataFormat": "AVRO",
                          "Status": "AVAILABLE",
                          "SchemaDefinition": "{\\"type\\":\\"record\\",\\"name\\":\\"twitter_schema\\",\\"namespace\\":\\"io.kestra.examples\\",\\"fields\\":[{\\"name\\":\\"username\\",\\"type\\":\\"string\\"},{\\"name\\":\\"tweet\\",\\"type\\":\\"string\\"}]}"
                        }
                        """)));

            String avroSchema = """
                {
                  "type": "record",
                  "name": "twitter_schema",
                  "namespace": "io.kestra.examples",
                  "fields": [
                    {"name": "username", "type": "string"},
                    {"name": "tweet", "type": "string"}
                  ]
                }
                """;

            Schema schema = new Schema.Parser().parse(avroSchema);
            GenericRecord record = new GenericData.Record(schema);
            record.put("username", "bob");
            record.put("tweet", "hello");

            String topic = "test_" + IdUtils.create();

            AwsGlueSchemaRegistry glueRegistry = AwsGlueSchemaRegistry.builder()
                .type(AwsGlueSchemaRegistry.class.getName())
                .region(Property.ofValue("eu-west-1"))
                .endpoint(Property.ofValue("http://localhost:8086"))
                .accessKey(Property.ofValue("dummy"))
                .secretKey(Property.ofValue("dummy"))
                .build();

            Produce produce = Produce.builder()
                .id("produce")
                .type(Produce.class.getName())
                .from(Map.of(
                    "key", "abc",
                    "value", record
                ))
                .topic(Property.ofValue(topic))
                .properties(Property.ofValue(Map.of(
                    "bootstrap.servers", this.bootstrap
                )))
                .serdeProperties(Property.ofValue(Map.of(
                    "dataFormat", "AVRO",
                    "schemaName", "twitter_schema",
                    "registry.name", "test-registry"
                )))
                .valueSerializer(Property.ofValue(SerdeType.AVRO))
                .schemaRegistryVendor(glueRegistry)
                .valueAvroSchema(Property.ofValue(avroSchema))
                .build();

            Consume consume = Consume.builder()
                .id("consume")
                .type(Consume.class.getName())
                .topic(topic)
                .groupId(Property.ofValue("test-" + IdUtils.create()))
                .properties(Property.ofValue(Map.of(
                    "bootstrap.servers", this.bootstrap,
                    "auto.offset.reset", "earliest"
                )))
                .serdeProperties(Property.ofValue(Map.of(
                    "dataFormat", "AVRO",
                    "schemaName", "twitter_schema",
                    "registry.name", "test-registry"
                )))
                .valueDeserializer(Property.ofValue(SerdeType.AVRO))
                .schemaRegistryVendor(glueRegistry)
                .build();

            RunContext runContext = runContextFactory.of();

            Produce.Output produceOutput = produce.run(runContext);
            assertThat(produceOutput.getMessagesCount(), is(1));
            Consume.Output consumeOutput = consume.run(runContext);
            assertThat(consumeOutput.getMessagesCount(), is(1));

        } finally {
            glueMock.stop();
        }
    }

    @Test
    void consumeGlueJsonSchemaRecordWithAvroDeserializer() throws Exception {
        var glueMock = new WireMockServer(8086);
        glueMock.start();

        try {
            // Stub for the schema version lookup: the record refers to a JSON Schema, not an Avro one.
            glueMock.stubFor(post(anyUrl())
                .willReturn(aResponse()
                    .withStatus(200)
                    .withBody("""
                        {
                          "SchemaVersionId": "22222222-2222-2222-2222-222222222222",
                          "SchemaArn": "arn:aws:glue:eu-west-1:123456789012:schema/test-registry/tweet",
                          "DataFormat": "JSON",
                          "Status": "AVAILABLE",
                          "SchemaDefinition": "{\\"$schema\\":\\"http://json-schema.org/draft-07/schema#\\",\\"type\\":\\"object\\",\\"properties\\":{\\"username\\":{\\"type\\":\\"string\\"}}}"
                        }
                        """)));

            var topic = "test_" + IdUtils.create();

            // Glue wire format: header version 3, no compression, schema version id, then the payload.
            var payload = "{\"username\":\"bob\"}".getBytes(UTF_8);
            var schemaVersionId = UUID.fromString("22222222-2222-2222-2222-222222222222");
            var value = ByteBuffer.allocate(18 + payload.length)
                .put((byte) 3)
                .put((byte) 0)
                .putLong(schemaVersionId.getMostSignificantBits())
                .putLong(schemaVersionId.getLeastSignificantBits())
                .put(payload)
                .array();

            try (var producer = new KafkaProducer<String, byte[]>(
                Map.of("bootstrap.servers", this.bootstrap), new StringSerializer(), new ByteArraySerializer()
            )) {
                producer.send(new ProducerRecord<>(topic, "abc", value)).get();
            }

            var consume = Consume.builder()
                .id("consume")
                .type(Consume.class.getName())
                .topic(topic)
                .groupId(Property.ofValue("test-" + IdUtils.create()))
                .properties(Property.ofValue(Map.of(
                    "bootstrap.servers", this.bootstrap,
                    "auto.offset.reset", "earliest"
                )))
                .valueDeserializer(Property.ofValue(SerdeType.AVRO))
                .schemaRegistryVendor(AwsGlueSchemaRegistry.builder()
                    .type(AwsGlueSchemaRegistry.class.getName())
                    .region(Property.ofValue("eu-west-1"))
                    .endpoint(Property.ofValue("http://localhost:8086"))
                    .accessKey(Property.ofValue("dummy"))
                    .secretKey(Property.ofValue("dummy"))
                    .build())
                .build();

            var runContext = runContextFactory.of();
            var output = consume.run(runContext);

            assertThat(output.getMessagesCount(), is(1));
            var records = FileSerde.readAll(
                new BufferedInputStream(runContext.storage().getFile(output.getUri()), FileSerde.BUFFER_SIZE),
                Map.class
            ).collectList().block();
            assertThat(records.getFirst().get("value").toString(), containsString("bob"));
        } finally {
            glueMock.stop();
        }
    }

    @Test
    void onAsyncSendError_shouldFail() {
        RunContext runContext = runContextFactory.of(Map.of());
        String topic = "tu_" + IdUtils.create();

        // Too big for the broker but allowed by the client, so it fails async via the send callback.
        String oversizedValue = "x".repeat(2 * 1024 * 1024);

        Produce task = Produce.builder()
            .properties(Property.ofValue(Map.of(
                "bootstrap.servers", this.bootstrap,
                "max.request.size", "10485760",
                "buffer.memory", "20971520"
            )))
            .transactional(Property.ofValue(false))
            .keySerializer(Property.ofValue(SerdeType.STRING))
            .valueSerializer(Property.ofValue(SerdeType.STRING))
            .topic(Property.ofValue(topic))
            .from(Map.of("key", "key", "value", oversizedValue))
            .build();

        assertThrows(RecordTooLargeException.class, () -> task.run(runContext));
    }

    private static void assertOutputFile(RunContext runContext, Consume.Output consumeOutput) throws IOException {
        var is = new BufferedInputStream(runContext.storage().getFile(consumeOutput.getUri()), FileSerde.BUFFER_SIZE);
        Flux<Map> reader = FileSerde.readAll(is, Map.class);
        Map<String, Object> result = reader.blockLast();
        Assertions.assertNotNull(result);
        Assertions.assertTrue(result.containsKey("key"));
        Assertions.assertTrue(result.containsKey("value"));
        Assertions.assertTrue(result.containsKey("timestamp"));
        Assertions.assertTrue(result.containsKey("partition"));
        Assertions.assertTrue(result.containsKey("offset"));
    }

    private static File createRecordFile() throws IOException {
        HashMap<String, Object> map = new HashMap<>();
        map.put("key", "string");
        map.put("value", "string");
        map.put("headers", ImmutableMap.of("headerKey", "headerValue"));
        map.put("timestamp", Instant.now().toEpochMilli());

        File tempFile = File.createTempFile("consumeProduce", ".txt");
        try (var output = new BufferedOutputStream(new FileOutputStream(tempFile), FileSerde.BUFFER_SIZE)) {
            FileSerde.write(output, map);
        }
        return tempFile;
    }

    private Produce createProduceTask(final String topic, final URI uri) {
        return Produce.builder()
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .keySerializer(Property.ofValue(SerdeType.STRING))
            .valueSerializer(Property.ofValue(SerdeType.STRING))
            .topic(Property.ofValue(topic))
            .from(uri.toString())
            .build();
    }

    private Map<String, Object> record() {
        return ImmutableMap.<String, Object>builder()
            .put("key", "string")
            .put("value", Map.of(
                "username", "Kestra",
                "tweet", "Kestra is open source",
                "timestamp", System.currentTimeMillis() / 1000
            ))
            .put("timestamp", Instant.now().toEpochMilli())
            .build();
    }

    @Test
    void produceEdgeCases() throws Exception {
        var runContext = runContextFactory.of();
        var topic = "edge-cases-" + IdUtils.create();

        var failTask = Produce.builder()
            .id(IdUtils.create())
            .type(Produce.class.getName())
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .topic(Property.ofValue(topic))
            .from(Map.of("value", "v", "partition", 4294967296L))
            .build();

        // Transactional by default: the open transaction must be aborted, or close() blocks for the request timeout.
        var ex1 = assertTimeoutPreemptively(Duration.ofSeconds(10), () -> assertThrows(
            IllegalArgumentException.class,
            () -> failTask.run(runContext)
        ));
        assertTrue(ex1.getMessage().contains("expected a non-negative integer"));

        var failTaskNonNumeric = Produce.builder()
            .id(IdUtils.create())
            .type(Produce.class.getName())
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .topic(Property.ofValue(topic))
            .from(Map.of("value", "v", "partition", "invalid-string"))
            .transactional(Property.ofValue(false))
            .build();

        var ex2 = assertThrows(
            IllegalArgumentException.class,
            () -> failTaskNonNumeric.run(runContext)
        );
        assertTrue(ex2.getMessage().contains("expected a non-negative integer"));

        var nullHeaderMap = new HashMap<String, Object>();
        nullHeaderMap.put("null-head", null);

        var successTask = Produce.builder()
            .id(IdUtils.create())
            .type(Produce.class.getName())
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .topic(Property.ofValue(topic))
            .from(List.of(
                Map.of("value", "v1", "partition", 0L, "headers", nullHeaderMap),
                Map.of("value", "v2", "partition", "0", "headers", List.of(Collections.emptyMap(), Map.of("valid-head", "val")))
            ))
            .transactional(Property.ofValue(false))
            .build();

        successTask.run(runContext);

        var consumeTask = Consume.builder()
            .id(IdUtils.create())
            .type(Consume.class.getName())
            .properties(Property.ofValue(Map.of(
                "bootstrap.servers", this.bootstrap,
                "auto.offset.reset", "earliest"
            )))
            .topic(List.of(topic))
            .maxRecords(Property.ofValue(2))
            .build();

        var consumeOutput = consumeTask.run(runContext);
        assertEquals(2, consumeOutput.getMessagesCount());

        List<Map<String, Object>> result = new ArrayList<>();
        try (var stream = new BufferedInputStream(runContext.storage().getFile(consumeOutput.getUri()))) {
            FileSerde.read(stream, r -> result.add((Map<String, Object>) r));
        }

        assertEquals(2, result.size());

        var v1 = result.stream().filter(r -> "v1".equals(r.get("value"))).findFirst().orElseThrow();
        assertEquals(0, v1.get("partition"));

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> v1Headers = (List<Map<String, Object>>) v1.get("headers");
        assertTrue(v1Headers.stream().anyMatch(h -> h.containsKey("null-head") && h.get("null-head") == null),
            "v1 should contain null-head with a null value");

        var v2 = result.stream().filter(r -> "v2".equals(r.get("value"))).findFirst().orElseThrow();
        assertEquals(0, v2.get("partition"));

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> v2Headers = (List<Map<String, Object>>) v2.get("headers");
        assertTrue(v2Headers.stream().anyMatch(h -> "val".equals(h.get("valid-head"))),
            "v2 should contain valid-head with value 'val'");
    }
}
