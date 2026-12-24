package io.kestra.plugin.redis.list;

import java.io.BufferedInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.storages.StorageInterface;
import io.kestra.core.tenant.TenantService;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.redis.models.SerdeType;
import io.kestra.plugin.redis.string.Delete;

import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ListPushTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Inject
    protected StorageInterface storageInterface;

    private static final String REDIS_URI = "redis://:redis@localhost:6379/0";

    @Test
    void testListPushAsList() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());

        ListPush task = ListPush.builder()
            .url(Property.ofValue(REDIS_URI))
            .key(Property.ofValue("mykey"))
            .from(Arrays.asList("value1", "value2"))
            .build();

        ListPush.Output runOutput = task.run(runContext);

        assertThat(runOutput.getCount(), is(2));
    }

    @Test
    void testListPushAsFile() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());

        URI uri = createTestFile();

        ListPush task = ListPush.builder()
            .url(Property.ofValue(REDIS_URI))
            .key(Property.ofValue("mykeyFile"))
            .from(uri.toString())
            .build();

        ListPush.Output runOutput = task.run(runContext);

        assertThat(runOutput.getCount(), is(5));
    }

    @Test
    void testListPushAsString() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());

        createTestFile();

        ListPush task = ListPush.builder()
            .url(Property.ofValue(REDIS_URI))
            .key(Property.ofValue("mykeyFile"))
            .from("[\"value1\", \"value2\"]")
            .build();

        ListPush.Output runOutput = task.run(runContext);

        assertThat(runOutput.getCount(), is(2));
    }

    @Test
    void testListPushPreservesOrderAcrossBatches() throws Exception {
        // 1200 rows spans more than one batch of 500, so the list must end up as the input reversed.
        RunContext runContext = runContextFactory.of(Map.of());
        int rows = 1200;
        URI uri = createTestFile(rows);

        ListPush task = ListPush.builder()
            .url(Property.ofValue(REDIS_URI))
            .key(Property.ofValue("batchKey"))
            .from(uri.toString())
            .build();

        ListPush.Output runOutput = task.run(runContext);

        assertThat(runOutput.getCount(), is(rows));

        try (RedisClient client = RedisClient.create(REDIS_URI);
             StatefulRedisConnection<String, String> connection = client.connect()) {
            RedisCommands<String, String> cmd = connection.sync();

            assertThat(cmd.llen("batchKey"), is((long) rows));
            assertThat(cmd.lindex("batchKey", 0), is(String.valueOf(rows - 1)));
            assertThat(cmd.lindex("batchKey", rows - 1), is("0"));
            List<String> full = cmd.lrange("batchKey", 0, -1);
            for (int i = 0; i < rows; i++) {
                assertThat(full.get(i), is(String.valueOf(rows - 1 - i)));
            }
        }
    }

    @Test
    void testListPushWithCustomBatchSize() throws Exception {
        // 250 rows with batchSize 100 means 3 batches (100, 100, 50); result is still the input reversed.
        RunContext runContext = runContextFactory.of(Map.of());
        int rows = 250;
        URI uri = createTestFile(rows);

        ListPush task = ListPush.builder()
            .url(Property.ofValue(REDIS_URI))
            .key(Property.ofValue("batchKey"))
            .from(uri.toString())
            .batchSize(Property.ofValue(100))
            .build();

        ListPush.Output runOutput = task.run(runContext);

        assertThat(runOutput.getCount(), is(rows));

        try (RedisClient client = RedisClient.create(REDIS_URI);
             StatefulRedisConnection<String, String> connection = client.connect()) {
            RedisCommands<String, String> cmd = connection.sync();
            assertThat(cmd.llen("batchKey"), is((long) rows));
            assertThat(cmd.lindex("batchKey", 0), is(String.valueOf(rows - 1)));
            assertThat(cmd.lindex("batchKey", rows - 1), is("0"));
        }
    }

    @Test
    void testListPushRejectsInvalidBatchSize() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        URI uri = createTestFile(10);

        ListPush task = ListPush.builder()
            .url(Property.ofValue(REDIS_URI))
            .key(Property.ofValue("batchKey"))
            .from(uri.toString())
            .batchSize(Property.ofValue(0))
            .build();

        assertThrows(IllegalArgumentException.class, () -> task.run(runContext));
    }

    @BeforeEach
    void setUp() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        Delete.builder()
            .url(Property.ofValue(REDIS_URI))
            .keys(Property.ofValue(List.of("mykey")))
            .build().run(runContext);
        Delete.builder()
            .url(Property.ofValue(REDIS_URI))
            .keys(Property.ofValue(List.of("mykeyFile")))
            .build().run(runContext);
        Delete.builder()
            .url(Property.ofValue(REDIS_URI))
            .keys(Property.ofValue(List.of("batchKey")))
            .build().run(runContext);
    }

    URI createTestFile(int rows) throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());

        File tempFile = runContext.workingDir().createTempFile(".ion").toFile();
        try (OutputStream output = new FileOutputStream(tempFile)) {
            for (int i = 0; i < rows; i++) {
                FileSerde.write(output, i);
            }
            output.flush();
        }

        return storageInterface.put(TenantService.MAIN_TENANT, null, URI.create("/" + IdUtils.create() + ".ion"), new FileInputStream(tempFile));
    }

    URI createTestFile() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());

        File tempFile = runContext.workingDir().createTempFile(".ion").toFile();
        try (OutputStream output = new FileOutputStream(tempFile)) {
            for (int i = 0; i < 5; i++) {
                FileSerde.write(output, i);
            }
            output.flush();
        }

        URI uri = storageInterface.put(TenantService.MAIN_TENANT, null, URI.create("/" + IdUtils.create() + ".ion"), new FileInputStream(tempFile));

        // Read back ION from storage and assert count and content
        try (InputStream is = new BufferedInputStream(storageInterface.get(TenantService.MAIN_TENANT, null, uri), FileSerde.BUFFER_SIZE)) {
            List<Object> result = new ArrayList<>();
            FileSerde.read(is, result::add);
            assertThat(result.size(), is(5));
            for (int i = 0; i < 5; i++) {
                assertThat(result.get(i), is(i));
            }
        }

        return uri;
    }

    @Test
    void testListPushJsonObjectsAsList() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String key = "jsonObjects_" + IdUtils.create();

        ListPush task = ListPush.builder()
            .url(Property.ofValue(REDIS_URI))
            .key(Property.ofValue(key))
            .serdeType(Property.ofValue(SerdeType.JSON))
            .from(List.of(Map.of("id", 1), Map.of("id", 2)))
            .build();

        ListPush.Output runOutput = task.run(runContext);

        assertThat(runOutput.getCount(), is(2));
        assertThat(lrange(key), is(List.of("{\"id\":2}", "{\"id\":1}")));
    }

    @Test
    void testListPushJsonObjectsAsJsonString() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String key = "jsonObjectsString_" + IdUtils.create();

        ListPush task = ListPush.builder()
            .url(Property.ofValue(REDIS_URI))
            .key(Property.ofValue(key))
            .serdeType(Property.ofValue(SerdeType.JSON))
            .from("[{\"id\": 1}, {\"id\": 2}]")
            .build();

        ListPush.Output runOutput = task.run(runContext);

        assertThat(runOutput.getCount(), is(2));
        assertThat(lrange(key), is(List.of("{\"id\":2}", "{\"id\":1}")));
    }

    @Test
    void testListPushRendersNestedListItems() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of("x", "rendered"));
        String key = "nestedList_" + IdUtils.create();

        ListPush task = ListPush.builder()
            .url(Property.ofValue(REDIS_URI))
            .key(Property.ofValue(key))
            .serdeType(Property.ofValue(SerdeType.JSON))
            .from(List.of(List.of("nested", "{{ x }}", 3, true, Map.of("k", "{{ x }}"))))
            .build();

        ListPush.Output runOutput = task.run(runContext);

        assertThat(runOutput.getCount(), is(1));
        assertThat(lrange(key), is(List.of("[\"nested\",\"rendered\",3,true,{\"k\":\"rendered\"}]")));
    }

    @Test
    void testListPushJsonStringItemsRenderedOnce() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of("value", "{{ 7 * 7 }}"));
        String key = "jsonStringOnce_" + IdUtils.create();

        ListPush task = ListPush.builder()
            .url(Property.ofValue(REDIS_URI))
            .key(Property.ofValue(key))
            .serdeType(Property.ofValue(SerdeType.JSON))
            .from("[{\"id\": \"{{ value }}\", \"count\": 3, \"nested\": {\"tags\": [\"{{ value }}\"]}}]")
            .build();

        task.run(runContext);

        assertThat(lrange(key), is(List.of("{\"id\":\"{{ 7 * 7 }}\",\"count\":3,\"nested\":{\"tags\":[\"{{ 7 * 7 }}\"]}}")));
    }

    @Test
    void testListPushKeepsJsonListFromDataAsText() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of("items", "[\"{{ 7 * 7 }}\"]"));
        String key = "jsonDataOnce_" + IdUtils.create();

        ListPush task = ListPush.builder()
            .url(Property.ofValue(REDIS_URI))
            .key(Property.ofValue(key))
            .from("{{ items }}")
            .build();

        task.run(runContext);

        assertThat(lrange(key), is(List.of("{{ 7 * 7 }}")));
    }

    @Test
    void testListPushRendersUriOnce() throws Exception {
        URI uri = createTestFile();
        RunContext runContext = runContextFactory.of(Map.of("source", "{{ target }}", "target", uri.toString()));
        String key = "uriOnce_" + IdUtils.create();

        ListPush task = ListPush.builder()
            .url(Property.ofValue(REDIS_URI))
            .key(Property.ofValue(key))
            .from("{{ source }}")
            .build();

        // the rendered value is "{{ target }}", which is not a URI and must not be resolved further
        assertThrows(URISyntaxException.class, () -> task.run(runContext));
        assertThat(lrange(key), is(List.of()));
    }

    @Test
    void testListPushKeepsFileRecordsAsText() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        String key = "fileRecords_" + IdUtils.create();

        File tempFile = runContext.workingDir().createTempFile(".ion").toFile();
        try (OutputStream output = new FileOutputStream(tempFile)) {
            FileSerde.write(output, "{{ 7 * 7 }}");
        }
        URI uri = storageInterface.put(TenantService.MAIN_TENANT, null, URI.create("/" + IdUtils.create() + ".ion"), new FileInputStream(tempFile));

        ListPush task = ListPush.builder()
            .url(Property.ofValue(REDIS_URI))
            .key(Property.ofValue(key))
            .from(uri.toString())
            .build();

        task.run(runContext);

        assertThat(lrange(key), is(List.of("{{ 7 * 7 }}")));
    }

    @Test
    void testListPushRendersInlineItemsOnce() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of("value", "{{ 7 * 7 }}"));
        String key = "inlineOnce_" + IdUtils.create();

        ListPush task = ListPush.builder()
            .url(Property.ofValue(REDIS_URI))
            .key(Property.ofValue(key))
            .from(List.of("{{ value }}", Map.of("k", "{{ value }}")))
            .build();

        task.run(runContext);

        assertThat(lrange(key), is(List.of("{k={{ 7 * 7 }}}", "{{ 7 * 7 }}")));
    }

    private List<String> lrange(String key) {
        try (RedisClient client = RedisClient.create(REDIS_URI);
             StatefulRedisConnection<String, String> connection = client.connect()) {
            return connection.sync().lrange(key, 0, -1);
        }
    }
}
