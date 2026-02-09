package com.comet.opik.api.resources.v1.priv;

import com.comet.opik.api.Experiment;
import com.comet.opik.api.ExperimentBatchUpdate;
import com.comet.opik.api.ExperimentStreamRequest;
import com.comet.opik.api.ExperimentUpdate;
import com.comet.opik.api.resources.utils.ClickHouseContainerUtils;
import com.comet.opik.api.resources.utils.MigrationUtils;
import com.comet.opik.api.resources.utils.MySQLContainerUtils;
import com.comet.opik.api.resources.utils.RedisContainerUtils;
import com.comet.opik.api.resources.utils.TestDropwizardAppExtensionUtils;
import com.comet.opik.api.resources.utils.TestUtils;
import com.comet.opik.api.resources.utils.resources.ExperimentResourceClient;
import com.comet.opik.extensions.DropwizardAppExtensionProvider;
import com.comet.opik.extensions.RegisterApp;
import com.comet.opik.infrastructure.DatabaseAnalyticsFactory;
import com.redis.testcontainers.RedisContainer;
import jakarta.ws.rs.client.Entity;
import jakarta.ws.rs.core.HttpHeaders;
import org.apache.http.HttpStatus;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.extension.ExtendWith;
import org.testcontainers.clickhouse.ClickHouseContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.mysql.MySQLContainer;
import ru.vyarus.dropwizard.guice.test.ClientSupport;
import ru.vyarus.dropwizard.guice.test.jupiter.ext.TestDropwizardAppExtension;

import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.comet.opik.api.resources.utils.ClickHouseContainerUtils.DATABASE_NAME;
import static com.comet.opik.infrastructure.auth.RequestContext.WORKSPACE_HEADER;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for batch tag operations using tagsToAdd and tagsToRemove.
 *
 * Tests the new batch tag API that allows atomic add/remove operations in a single call.
 * Currently covers experiments. Can be expanded to test traces, spans, threads, and datasets.
 *
 * Key features tested:
 * - Adding tags via tagsToAdd
 * - Removing tags via tagsToRemove
 * - Combined add/remove in single operation
 * - Duplicate prevention (arrayDistinct)
 * - Validation (50 tag limit, 100 char limit)
 * - Backwards compatibility with tags + mergeTags
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@DisplayName("Batch Tag Operations")
@ExtendWith(DropwizardAppExtensionProvider.class)
class BatchTagOperationsTest {

    private static final RedisContainer REDIS = RedisContainerUtils.newRedisContainer();
    private static final MySQLContainer MYSQL = MySQLContainerUtils.newMySQLContainer();
    private static final ClickHouseContainer CLICKHOUSE = ClickHouseContainerUtils.newClickHouseContainer();

    @RegisterApp
    private final TestDropwizardAppExtension APP;

    private final ExperimentResourceClient experimentClient = new ExperimentResourceClient();

    {
        Startables.deepStart(REDIS, MYSQL, CLICKHOUSE).join();
        System.setProperty("REDIS_URL", REDIS.getRedisURI());
        MigrationUtils.runDbMigration(MYSQL, CLICKHOUSE);

        DatabaseAnalyticsFactory analyticsFactory = ClickHouseContainerUtils
                .newDatabaseAnalyticsFactory(CLICKHOUSE, DATABASE_NAME);

        APP = TestDropwizardAppExtensionUtils.newTestDropwizardAppExtension(
                MYSQL.getJdbcUrl(),
                analyticsFactory,
                null,
                REDIS.getRedisURI());
    }

    private String baseUrl;
    private String apiKey;
    private String workspaceId;

    @BeforeAll
    void setUpAll(ClientSupport clientSupport) {
        this.baseUrl = TestUtils.getBaseUrl(clientSupport);
        this.apiKey = UUID.randomUUID().toString();
        this.workspaceId = UUID.randomUUID().toString();
    }

    @AfterAll
    void tearDownAll() {
        REDIS.stop();
        MYSQL.stop();
        CLICKHOUSE.stop();
    }

    @Nested
    @DisplayName("Experiments")
    class ExperimentTagOperations {

        @Test
        @DisplayName("Should add tags using tagsToAdd")
        void testAddTags() {
            var experiment = createExperiment("initial");

            batchUpdate(experiment.id(), Set.of("new-1", "new-2"), null);

            assertThat(getExperiment(experiment.id()).tags())
                    .containsExactlyInAnyOrder("initial", "new-1", "new-2");
        }

        @Test
        @DisplayName("Should remove tags using tagsToRemove")
        void testRemoveTags() {
            var experiment = createExperiment("tag1", "tag2", "tag3");

            batchUpdate(experiment.id(), null, Set.of("tag2", "tag3"));

            assertThat(getExperiment(experiment.id()).tags()).containsExactly("tag1");
        }

        @Test
        @DisplayName("Should add and remove in single operation")
        void testAddAndRemoveSimultaneously() {
            var experiment = createExperiment("old-1", "old-2", "keep");

            batchUpdate(experiment.id(), Set.of("new-1", "new-2"), Set.of("old-1", "old-2"));

            assertThat(getExperiment(experiment.id()).tags())
                    .containsExactlyInAnyOrder("keep", "new-1", "new-2");
        }

        @Test
        @DisplayName("Should prevent duplicates and handle non-existent tags")
        void testEdgeCases() {
            var experiment = createExperiment("existing");

            batchUpdate(experiment.id(), Set.of("existing", "new"), null);
            assertThat(getExperiment(experiment.id()).tags())
                    .containsExactlyInAnyOrder("existing", "new");

            batchUpdate(experiment.id(), null, Set.of("non-existent"));
            assertThat(getExperiment(experiment.id()).tags())
                    .containsExactlyInAnyOrder("existing", "new");
        }

        @Test
        @DisplayName("Should validate 50 tag limit")
        void testTagCountLimit(ClientSupport clientSupport) {
            var experiment = createExperiment();
            Set<String> tooManyTags = IntStream.range(0, 51)
                    .mapToObj(i -> "tag-" + i)
                    .collect(Collectors.toSet());

            var response = clientSupport.target("/v1/private/experiments/batch")
                    .request()
                    .header(HttpHeaders.AUTHORIZATION, apiKey)
                    .header(WORKSPACE_HEADER, workspaceId)
                    .post(Entity.json(ExperimentBatchUpdate.builder()
                            .ids(List.of(experiment.id()))
                            .experiment(ExperimentUpdate.builder().tagsToAdd(tooManyTags).build())
                            .build()));

            assertThat(response.getStatus()).isEqualTo(HttpStatus.SC_UNPROCESSABLE_ENTITY);
        }

        @Test
        @DisplayName("Should validate 100 character tag length")
        void testTagLengthLimit(ClientSupport clientSupport) {
            var experiment = createExperiment();

            var response = clientSupport.target("/v1/private/experiments/batch")
                    .request()
                    .header(HttpHeaders.AUTHORIZATION, apiKey)
                    .header(WORKSPACE_HEADER, workspaceId)
                    .post(Entity.json(ExperimentBatchUpdate.builder()
                            .ids(List.of(experiment.id()))
                            .experiment(ExperimentUpdate.builder().tagsToAdd(Set.of("a".repeat(101))).build())
                            .build()));

            assertThat(response.getStatus()).isEqualTo(HttpStatus.SC_UNPROCESSABLE_ENTITY);
        }

        @Test
        @DisplayName("Should maintain backwards compatibility with tags + mergeTags")
        void testBackwardsCompatibility() {
            var experiment = createExperiment("existing");

            experimentClient.batchUpdate(baseUrl, apiKey, workspaceId, ExperimentBatchUpdate.builder()
                    .ids(List.of(experiment.id()))
                    .experiment(ExperimentUpdate.builder().tags(Set.of("merged")).build())
                    .mergeTags(true)
                    .build());

            assertThat(getExperiment(experiment.id()).tags())
                    .containsExactlyInAnyOrder("existing", "merged");
        }

        private Experiment createExperiment(String... tags) {
            return experimentClient.createExperiment(baseUrl, apiKey, workspaceId,
                    ExperimentStreamRequest.builder()
                            .name("exp-" + UUID.randomUUID())
                            .tags(tags.length > 0 ? Set.of(tags) : Set.of())
                            .build());
        }

        private void batchUpdate(UUID id, Set<String> toAdd, Set<String> toRemove) {
            var update = ExperimentUpdate.builder();
            if (toAdd != null) update.tagsToAdd(toAdd);
            if (toRemove != null) update.tagsToRemove(toRemove);

            experimentClient.batchUpdate(baseUrl, apiKey, workspaceId, ExperimentBatchUpdate.builder()
                    .ids(List.of(id))
                    .experiment(update.build())
                    .build());
        }

        private Experiment getExperiment(UUID id) {
            return experimentClient.getById(baseUrl, apiKey, workspaceId, id);
        }
    }
}
