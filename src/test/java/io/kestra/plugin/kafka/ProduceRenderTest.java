package io.kestra.plugin.kafka;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.StreamSupport;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.storages.StorageInterface;
import io.kestra.core.tenant.TenantService;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.kafka.serdes.SerdeType;

import io.micronaut.context.annotation.Value;
import jakarta.inject.Inject;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class ProduceRenderTest {
    private static final String EXPRESSION = "{{ 7 * 7 }}";

    @Inject
    private RunContextFactory runContextFactory;

    @Inject
    private StorageInterface storageInterface;

    @Value("${kafka.bootstrap}")
    private String bootstrap;

    @Test
    void recordReadFromFileIsKeptAsText() throws Exception {
        var topic = "tu_" + IdUtils.create();
        var from = storeRecord(record(EXPRESSION));

        produce(from.toString(), topic, SerdeType.STRING);

        var sent = consume(topic, 1).getFirst();
        assertThat(sent.key(), is(EXPRESSION));
        assertThat(sent.value(), is(EXPRESSION));
        assertThat(header(sent), is(EXPRESSION));
    }

    @Test
    void topicReadFromFileIsKeptAsText() throws Exception {
        var record = record("value");
        record.put("topic", "{{ inputs.topic }}");
        var from = storeRecord(record);

        var exception = assertThrows(Exception.class, () -> produce(from.toString(), "tu_" + IdUtils.create(), SerdeType.STRING));

        assertThat(exception.getMessage(), containsString("{{ inputs.topic }}"));
    }

    @Test
    void inlineMapIsRenderedOnce() throws Exception {
        var topic = "tu_" + IdUtils.create();
        var record = record("{{ inputs.text }}");
        record.put("value", Map.of("nested", Map.of("list", List.of("{{ inputs.text }}"))));

        produce(record, topic, SerdeType.JSON);

        var sent = consume(topic, 1).getFirst();
        assertThat(sent.key(), is(EXPRESSION));
        assertThat(sent.value(), is("{\"nested\":{\"list\":[\"" + EXPRESSION + "\"]}}"));
        assertThat(header(sent), is(EXPRESSION));
    }

    @Test
    void inlineListOfMapsIsRenderedOnce() throws Exception {
        var topic = "tu_" + IdUtils.create();
        var first = record("{{ inputs.text }}");
        first.put("headers", List.of(Map.of("x-header", "{{ inputs.text }}")));

        produce(List.of(first, record("{{ inputs.text }}")), topic, SerdeType.STRING);

        for (var sent : consume(topic, 2)) {
            assertThat(sent.key(), is(EXPRESSION));
            assertThat(sent.value(), is(EXPRESSION));
            assertThat(header(sent), is(EXPRESSION));
        }
    }

    @Test
    void inlineTopicIsRenderedOnce() {
        var record = record("value");
        record.put("topic", "{{ inputs.topic }}");

        var exception = assertThrows(Exception.class, () -> produce(record, "tu_" + IdUtils.create(), SerdeType.STRING));

        assertThat(exception.getMessage(), containsString(EXPRESSION));
    }

    // a LinkedHashMap, as `Data` returns a list starting with a `Map.of` unrendered
    private static Map<String, Object> record(String text) {
        var record = new LinkedHashMap<String, Object>();
        record.put("key", text);
        record.put("value", text);
        record.put("headers", Map.of("x-header", text));
        return record;
    }

    private URI storeRecord(Map<String, Object> record) throws Exception {
        var output = new ByteArrayOutputStream();
        FileSerde.write(output, record);
        return storageInterface.put(
            TenantService.MAIN_TENANT,
            null,
            URI.create("/" + IdUtils.create() + ".ion"),
            new ByteArrayInputStream(output.toByteArray())
        );
    }

    private void produce(Object from, String topic, SerdeType valueSerializer) throws Exception {
        var task = Produce.builder()
            .properties(Property.ofValue(Map.of("bootstrap.servers", this.bootstrap)))
            .valueSerializer(Property.ofValue(valueSerializer))
            .topic(Property.ofValue(topic))
            .from(from)
            .build();

        task.run(runContextFactory.of(Map.of("inputs", Map.of("text", EXPRESSION, "topic", EXPRESSION))));
    }

    private List<ConsumerRecord<String, String>> consume(String topic, int count) {
        Map<String, Object> config = Map.of("bootstrap.servers", this.bootstrap, "isolation.level", "read_committed");

        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            var partitions = consumer.partitionsFor(topic).stream()
                .map(p -> new TopicPartition(topic, p.partition()))
                .toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);

            var records = new ArrayList<ConsumerRecord<String, String>>();
            var deadline = System.currentTimeMillis() + 30_000;
            while (records.size() < count && System.currentTimeMillis() < deadline) {
                StreamSupport.stream(consumer.poll(Duration.ofSeconds(1)).spliterator(), false).forEach(records::add);
            }
            assertThat(records, hasSize(count));
            return records;
        }
    }

    private static String header(ConsumerRecord<String, String> record) {
        return new String(record.headers().lastHeader("x-header").value(), UTF_8);
    }
}
