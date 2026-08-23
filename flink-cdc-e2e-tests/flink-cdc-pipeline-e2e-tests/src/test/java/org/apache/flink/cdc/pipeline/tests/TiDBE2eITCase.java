/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.cdc.pipeline.tests;

import org.apache.flink.cdc.common.test.utils.TestUtils;
import org.apache.flink.cdc.pipeline.tests.utils.PipelineTestEnvironment;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.BindMode;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.lifecycle.Startables;

import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** End-to-end tests for the TiDB YAML pipeline source. */
class TiDBE2eITCase extends PipelineTestEnvironment {

    private static final Logger LOG = LoggerFactory.getLogger(TiDBE2eITCase.class);
    private static final Pattern COMMENT_PATTERN = Pattern.compile("^(.*)--.*$");

    private static final String PD_SERVICE_NAME = "pd0";
    private static final String TIKV_SERVICE_NAME = "tikv0";
    private static final String TIDB_SERVICE_NAME = "tidb0";
    private static final String TIDB_USER = "root";
    private static final String TIDB_PASSWORD = "";
    private static final int TIDB_PORT = 4000;
    private static final int TIDB_STATUS_PORT = 10080;
    private static final int PD_PORT = 2379;
    private static final int TIKV_PORT = 20160;

    @Container
    private static final GenericContainer<?> PD =
            new GenericContainer<>("pingcap/pd:v6.1.0")
                    .withExposedPorts(PD_PORT)
                    .withClasspathResourceMapping(
                            "docker/tidb/pd.toml", "/pd.toml", BindMode.READ_ONLY)
                    .withCommand(
                            "--name=pd0",
                            "--client-urls=http://0.0.0.0:2379",
                            "--peer-urls=http://0.0.0.0:2380",
                            "--advertise-client-urls=http://pd0:2379",
                            "--advertise-peer-urls=http://pd0:2380",
                            "--initial-cluster=pd0=http://pd0:2380",
                            "--data-dir=/data/pd0",
                            "--config=/pd.toml")
                    .withNetwork(NETWORK)
                    .withNetworkAliases(PD_SERVICE_NAME)
                    .waitingFor(Wait.forHttp("/pd/api/v1/health").forPort(PD_PORT))
                    .withStartupTimeout(Duration.ofSeconds(120))
                    .withLogConsumer(new Slf4jLogConsumer(LOG));

    @Container
    private static final GenericContainer<?> TIKV =
            new GenericContainer<>("pingcap/tikv:v6.1.0")
                    .withExposedPorts(TIKV_PORT)
                    .withClasspathResourceMapping(
                            "docker/tidb/tikv.toml", "/tikv.toml", BindMode.READ_ONLY)
                    .withCommand(
                            "--addr=0.0.0.0:20160",
                            "--advertise-addr=tikv0:20160",
                            "--data-dir=/data/tikv0",
                            "--pd=pd0:2379",
                            "--config=/tikv.toml")
                    .withNetwork(NETWORK)
                    .dependsOn(PD)
                    .withNetworkAliases(TIKV_SERVICE_NAME)
                    .waitingFor(Wait.forListeningPort())
                    .withStartupTimeout(Duration.ofSeconds(120))
                    .withLogConsumer(new Slf4jLogConsumer(LOG));

    @Container
    private static final GenericContainer<?> TIDB =
            new GenericContainer<>("pingcap/tidb:v6.1.0")
                    .withExposedPorts(TIDB_PORT, TIDB_STATUS_PORT)
                    .withClasspathResourceMapping(
                            "docker/tidb/tidb.toml", "/tidb.toml", BindMode.READ_ONLY)
                    .withCommand(
                            "--store=tikv",
                            "--path=pd0:2379",
                            "--config=/tidb.toml",
                            "--advertise-address=tidb0",
                            "--status=10080")
                    .withNetwork(NETWORK)
                    .dependsOn(TIKV)
                    .withNetworkAliases(TIDB_SERVICE_NAME)
                    .waitingFor(Wait.forHttp("/status").forPort(TIDB_STATUS_PORT))
                    .withStartupTimeout(Duration.ofSeconds(120))
                    .withLogConsumer(new Slf4jLogConsumer(LOG));

    @BeforeEach
    public void before() throws Exception {
        super.before();
        LOG.info("Starting TiDB containers...");
        Startables.deepStart(Stream.of(PD, TIKV, TIDB)).join();
        LOG.info("TiDB containers are started.");
        initializeTidbTable("tidb_inventory");
    }

    @AfterEach
    public void after() {
        Stream.of(TIDB, TIKV, PD).forEach(GenericContainer::stop);
        super.after();
    }

    @Test
    void testSyncWholeDatabase() throws Exception {
        String pipelineJob =
                String.format(
                        "source:\n"
                                + "  type: tidb\n"
                                + "  pd-addresses: %s:%d\n"
                                + "  tables: inventory.\\.*\n"
                                + "  tikv.grpc.timeout_in_ms: 20000\n"
                                + "\n"
                                + "sink:\n"
                                + "  type: values\n"
                                + "\n"
                                + "pipeline:\n"
                                + "  parallelism: %d",
                        PD_SERVICE_NAME, PD_PORT, 1);
        Path tidbCdcJar = TestUtils.getResource("tidb-cdc-pipeline-connector.jar");
        submitPipelineJob(pipelineJob, tidbCdcJar);
        waitUntilJobRunning(Duration.ofSeconds(30));
        LOG.info("Pipeline job is running");

        validateResult(
                "CreateTableEvent{tableId=inventory.customers, schema=columns={`id` INT NOT NULL,`name` VARCHAR(255) NOT NULL,`address` VARCHAR(1024),`phone_number` VARCHAR(512)}, primaryKeys=id, options=()}",
                "DataChangeEvent{tableId=inventory.customers, before=[], after=[101, user_1, Shanghai, 123567891234], op=INSERT, meta=()}",
                "DataChangeEvent{tableId=inventory.customers, before=[], after=[102, user_2, Shanghai, 123567891234], op=INSERT, meta=()}",
                "DataChangeEvent{tableId=inventory.customers, before=[], after=[103, user_3, Shanghai, 123567891234], op=INSERT, meta=()}",
                "DataChangeEvent{tableId=inventory.customers, before=[], after=[104, user_4, Shanghai, 123567891234], op=INSERT, meta=()}",
                "CreateTableEvent{tableId=inventory.products, schema=columns={`id` INT NOT NULL,`name` VARCHAR(255) NOT NULL,`description` VARCHAR(512),`weight` DECIMAL(20, 10)}, primaryKeys=id, options=()}",
                "DataChangeEvent{tableId=inventory.products, before=[], after=[101, scooter, Small 2-wheel scooter, 3.1400000000], op=INSERT, meta=()}",
                "DataChangeEvent{tableId=inventory.products, before=[], after=[102, car battery, 12V car battery, 8.1000000000], op=INSERT, meta=()}",
                "DataChangeEvent{tableId=inventory.products, before=[], after=[103, 12-pack drill bits, 12-pack of drill bits with sizes ranging from #40 to #3, 0.8000000000], op=INSERT, meta=()}",
                "DataChangeEvent{tableId=inventory.products, before=[], after=[104, hammer, 12oz carpenter's hammer, 0.7500000000], op=INSERT, meta=()}",
                "DataChangeEvent{tableId=inventory.products, before=[], after=[105, hammer, 14oz carpenter's hammer, 0.8750000000], op=INSERT, meta=()}",
                "DataChangeEvent{tableId=inventory.products, before=[], after=[106, hammer, 16oz carpenter's hammer, 1.0000000000], op=INSERT, meta=()}",
                "DataChangeEvent{tableId=inventory.products, before=[], after=[107, rocks, box of assorted rocks, 5.3000000000], op=INSERT, meta=()}",
                "DataChangeEvent{tableId=inventory.products, before=[], after=[108, jacket, water resistent black wind breaker, 0.1000000000], op=INSERT, meta=()}",
                "DataChangeEvent{tableId=inventory.products, before=[], after=[109, spare tire, 24 inch spare tire, 22.2000000000], op=INSERT, meta=()}");

        LOG.info("Begin incremental reading stage.");
        try (Connection conn = getTidbJdbcConnection("inventory");
                Statement stat = conn.createStatement()) {
            stat.execute("UPDATE products SET description='18oz carpenter hammer' WHERE id=106;");
            stat.execute("UPDATE products SET weight='5.1' WHERE id=107;");
            stat.execute(
                    "INSERT INTO products VALUES (default,'jacket','water resistent white wind breaker',0.2);");
            stat.execute("DELETE FROM products WHERE id=109;");
        } catch (SQLException e) {
            LOG.error("Update table for CDC failed.", e);
            throw e;
        }

        validateResult(
                "DataChangeEvent{tableId=inventory.products, before=[106, hammer, 16oz carpenter's hammer, 1.0000000000], after=[106, hammer, 18oz carpenter hammer, 1.0000000000], op=UPDATE, meta=()}",
                "DataChangeEvent{tableId=inventory.products, before=[107, rocks, box of assorted rocks, 5.3000000000], after=[107, rocks, box of assorted rocks, 5.1000000000], op=UPDATE, meta=()}",
                "DataChangeEvent{tableId=inventory.products, before=[], after=[110, jacket, water resistent white wind breaker, 0.2000000000], op=INSERT, meta=()}",
                "DataChangeEvent{tableId=inventory.products, before=[109, spare tire, 24 inch spare tire, 22.2000000000], after=[], op=DELETE, meta=()}");
    }

    private Connection getTidbJdbcConnection(String databaseName) throws SQLException {
        return DriverManager.getConnection(
                "jdbc:mysql://"
                        + TIDB.getHost()
                        + ":"
                        + TIDB.getMappedPort(TIDB_PORT)
                        + "/"
                        + databaseName
                        + "?useSSL=false",
                TIDB_USER,
                TIDB_PASSWORD);
    }

    private void initializeTidbTable(String sqlFile) {
        final String ddlFile = String.format("ddl/%s.sql", sqlFile);
        final URL ddlTestFile = TiDBE2eITCase.class.getClassLoader().getResource(ddlFile);
        Assertions.assertThat(ddlTestFile).withFailMessage("Cannot locate " + ddlFile).isNotNull();
        try (Connection connection = getTidbJdbcConnection("");
                Statement statement = connection.createStatement()) {
            final List<String> statements =
                    Arrays.stream(
                                    Files.readAllLines(Paths.get(ddlTestFile.toURI())).stream()
                                            .map(String::trim)
                                            .filter(x -> !x.startsWith("--") && !x.isEmpty())
                                            .map(
                                                    x -> {
                                                        final Matcher m =
                                                                COMMENT_PATTERN.matcher(x);
                                                        return m.matches() ? m.group(1) : x;
                                                    })
                                            .collect(Collectors.joining("\n"))
                                            .split(";"))
                            .collect(Collectors.toList());
            for (String stmt : statements) {
                statement.execute(stmt);
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
