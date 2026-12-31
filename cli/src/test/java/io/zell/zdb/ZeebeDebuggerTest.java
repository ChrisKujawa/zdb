/*
 * Copyright © 2021 Christopher Kujawa (zelldon91@gmail.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.zell.zdb;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine.ExitCode;

class ZeebeDebuggerTest {

  // Relative to the cli/ module root (Maven CWD during test execution)
  private static final Path SNAPSHOT_ZIP =
      Path.of("../backend/src/test/resources/zeebe-states/v8.8.zip");
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
  private static final long UNKNOWN_KEY = 1L;

  @TempDir private static Path tempDir;

  private static String logPath;
  private static String runtimePath;
  private static JsonNode metadata;

  private final ByteArrayOutputStream out = new ByteArrayOutputStream();
  private final ByteArrayOutputStream err = new ByteArrayOutputStream();
  private PrintStream originalOut;
  private PrintStream originalErr;

  @BeforeAll
  static void unzipSnapshot() throws IOException {
    unzip(SNAPSHOT_ZIP, tempDir);

    final var snapshotDir = tempDir.resolve("zeebe-states/v8.8");
    final var partitionDir = snapshotDir.resolve("raft-partition/partitions/1");
    logPath = partitionDir.toString();
    runtimePath = partitionDir.resolve("runtime").toString();
    metadata = OBJECT_MAPPER.readTree(snapshotDir.resolve("metadata.json").toFile());
  }

  @BeforeEach
  void captureStreams() {
    originalOut = System.out;
    originalErr = System.err;
    System.setOut(new PrintStream(out, true, StandardCharsets.UTF_8));
    System.setErr(new PrintStream(err, true, StandardCharsets.UTF_8));
  }

  @AfterEach
  void restoreStreams() {
    System.setOut(originalOut);
    System.setErr(originalErr);
  }

  private int execute(final String... args) {
    return ZeebeDebugger.createCommandLine().execute(args);
  }

  /** Runs in a separate JVM, since main closes the error stream and calls System.exit. */
  private static MainResult runMain(final String... args) throws Exception {
    final var command = new ArrayList<String>();
    command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    ManagementFactory.getRuntimeMXBean().getInputArguments().stream()
        .filter(arg -> arg.startsWith("--add-exports="))
        .forEach(command::add);
    command.add("-cp");
    command.add(System.getProperty("java.class.path"));
    command.add(ZeebeDebugger.class.getName());
    command.addAll(List.of(args));

    final var outputFile = Files.createTempFile(tempDir, "main", ".out");
    final var process =
        new ProcessBuilder(command)
            .redirectErrorStream(true)
            .redirectOutput(outputFile.toFile())
            .start();
    try {
      assertThat(process.waitFor(60, TimeUnit.SECONDS)).isTrue();
    } finally {
      process.destroyForcibly();
    }
    return new MainResult(process.exitValue(), Files.readString(outputFile));
  }

  private String stdout() {
    return out.toString(StandardCharsets.UTF_8);
  }

  private String stderr() {
    return err.toString(StandardCharsets.UTF_8);
  }

  private JsonNode stdoutAsJson() throws IOException {
    return OBJECT_MAPPER.readTree(stdout());
  }

  private void assertUsagePrinted(final int exitCode, final String command) {
    assertThat(exitCode).isEqualTo(ExitCode.OK);
    assertThat(stdout()).startsWith("Usage: zdb " + command + " ").contains("Commands:");
  }

  private void assertUsageError(final int exitCode, final String expectedMessage) {
    assertThat(exitCode).isEqualTo(ExitCode.USAGE);
    assertThat(stdout()).isEmpty();
    assertThat(stderr()).contains(expectedMessage);
  }

  private static long key(final String name) {
    return metadata.required(name).asLong();
  }

  private static String keyArgument(final String name) {
    return String.valueOf(key(name));
  }

  private static void unzip(final Path zip, final Path targetDir) throws IOException {
    try (final var zipStream = new ZipInputStream(Files.newInputStream(zip))) {
      ZipEntry entry;
      while ((entry = zipStream.getNextEntry()) != null) {
        final var target = targetDir.resolve(entry.getName()).normalize();
        if (!target.startsWith(targetDir)) {
          throw new IOException("Zip entry is outside of the target directory: " + entry.getName());
        }
        if (entry.isDirectory()) {
          Files.createDirectories(target);
        } else {
          Files.createDirectories(target.getParent());
          Files.copy(zipStream, target);
        }
      }
    }
  }

  @Nested
  class RootCommandTest {

    @Test
    void shouldPrintUsageWithoutArguments() {
      // when
      final var exitCode = execute();

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      assertThat(stdout())
          .startsWith("Usage: zdb [-hV] [COMMAND]")
          .contains(
              "generate-completion", "process", "instance", "incident", "log", "raft", "state");
    }

    @Test
    void shouldPrintVersion() {
      // when
      final var exitCode = execute("--version");

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      assertThat(stdout()).startsWith("zdb v");
    }

    @Test
    void shouldGenerateCompletionScript() {
      // when
      final var exitCode = execute("generate-completion");

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      assertThat(stdout()).startsWith("#!/usr/bin/env bash").contains("_complete_zdb");
    }

    @Test
    void shouldFailOnUnknownCommand() {
      // when
      final var exitCode = execute("unknown");

      // then
      assertUsageError(exitCode, "Unmatched argument at index 0: 'unknown'");
    }

    @Test
    void shouldExitWithZeroWhenRunViaMain() throws Exception {
      // when
      final var result = runMain("log", "status", "-p", logPath);

      // then
      assertThat(result.exitCode()).isEqualTo(ExitCode.OK);
      assertThat(result.output()).contains("\"highestRecordPosition\":153");
    }

    @Test
    void shouldPropagateFailureExitCodeWhenRunViaMain() throws Exception {
      // when
      final var result = runMain("log", "status");

      // then - main redirects the error stream to standard out
      assertThat(result.exitCode()).isEqualTo(ExitCode.USAGE);
      assertThat(result.output()).contains("Missing required option: '--path=LOG_PATH'");
    }
  }

  @Nested
  class IncidentCommandTest {

    @Test
    void shouldPrintUsageWithoutSubcommand() {
      // when
      final var exitCode = execute("incident", "-p", runtimePath);

      // then
      assertUsagePrinted(exitCode, "incident");
    }

    @Test
    void shouldListIncidents() throws IOException {
      // when
      final var exitCode = execute("incident", "list", "-p", runtimePath);

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      final var incidents = stdoutAsJson().get("data");
      assertThat(incidents).hasSize(1);
      assertThat(incidents.get(0).get("key").asLong()).isEqualTo(key("incidentKey"));
      assertIncident(incidents.get(0).get("value"));
    }

    @Test
    void shouldPrintIncident() throws IOException {
      // when
      final var exitCode =
          execute("incident", "entity", keyArgument("incidentKey"), "-p", runtimePath);

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      assertIncident(stdoutAsJson());
    }

    @Test
    void shouldPrintEmptyObjectForUnknownIncident() throws IOException {
      // when
      final var exitCode =
          execute("incident", "entity", String.valueOf(UNKNOWN_KEY), "-p", runtimePath);

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      assertThat(stdoutAsJson()).isEmpty();
    }

    @Test
    void shouldFailWithoutPath() {
      // when
      final var exitCode = execute("incident", "list");

      // then
      assertUsageError(exitCode, "Missing required option: '--path=PARTITION_PATH'");
    }

    @Test
    void shouldFailOnNonNumericKey() {
      // when
      final var exitCode = execute("incident", "entity", "abc", "-p", runtimePath);

      // then
      assertUsageError(exitCode, "'abc' is not a long");
    }

    private void assertIncident(final JsonNode incident) {
      final var incidentRecord = incident.get("incidentRecord");
      assertThat(incidentRecord.get("errorType").asText()).isEqualTo("EXTRACT_VALUE_ERROR");
      assertThat(incidentRecord.get("processInstanceKey").asLong())
          .isEqualTo(key("processInstanceKey"));
    }
  }

  @Nested
  class InstanceCommandTest {

    @Test
    void shouldPrintUsageWithoutSubcommand() {
      // when
      final var exitCode = execute("instance", "-p", runtimePath);

      // then
      assertUsagePrinted(exitCode, "instance");
    }

    @Test
    void shouldPrintProcessInstance() throws IOException {
      // when
      final var exitCode =
          execute("instance", "entity", keyArgument("processInstanceKey"), "-p", runtimePath);

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      final var elementRecord = stdoutAsJson().get("elementRecord");
      assertThat(elementRecord.get("key").asLong()).isEqualTo(key("processInstanceKey"));
      assertThat(elementRecord.at("/processInstanceRecord/bpmnElementType").asText())
          .isEqualTo("PROCESS");
    }

    @Test
    void shouldPrintElementInstance() throws IOException {
      // when
      final var exitCode =
          execute("instance", "entity", keyArgument("elementInstanceKey"), "-p", runtimePath);

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      final var instance = stdoutAsJson();
      assertThat(instance.get("parentKey").asLong()).isEqualTo(key("processInstanceKey"));
      assertThat(instance.get("jobKey").asLong()).isEqualTo(key("jobKey"));
    }

    @Test
    void shouldPrintEmptyObjectForUnknownInstance() throws IOException {
      // when
      final var exitCode =
          execute("instance", "entity", String.valueOf(UNKNOWN_KEY), "-p", runtimePath);

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      assertThat(stdoutAsJson()).isEmpty();
    }
  }

  @Nested
  class ProcessCommandTest {

    @Test
    void shouldPrintUsageWithoutSubcommand() {
      // when
      final var exitCode = execute("process", "-p", runtimePath);

      // then
      assertUsagePrinted(exitCode, "process");
    }

    @Test
    void shouldListProcesses() throws IOException {
      // when
      final var exitCode = execute("process", "list", "-p", runtimePath);

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      assertThat(stdoutAsJson().get("data"))
          .extracting(process -> process.get("key").asLong())
          .containsExactly(key("firstProcessKey"), key("secondProcessKey"));
    }

    @Test
    void shouldPrintProcess() throws IOException {
      // when
      final var exitCode =
          execute("process", "entity", keyArgument("secondProcessKey"), "-p", runtimePath);

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      final var processes = stdoutAsJson().get("data");
      assertThat(processes).hasSize(1);
      assertThat(processes.get(0).get("key").asLong()).isEqualTo(key("secondProcessKey"));
      assertThat(processes.get(0).get("bpmnProcessId").asText()).isEqualTo("simple");
    }

    @Test
    void shouldPrintNoProcessForUnknownKey() throws IOException {
      // when
      final var exitCode =
          execute("process", "entity", String.valueOf(UNKNOWN_KEY), "-p", runtimePath);

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      assertThat(stdoutAsJson().get("data")).isEmpty();
    }

    @Test
    void shouldListInstancesOfProcess() throws IOException {
      // when
      final var exitCode =
          execute("process", "instances", keyArgument("firstProcessKey"), "-p", runtimePath);

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      assertThat(stdoutAsJson().get("data"))
          .extracting(instance -> instance.at("/elementRecord/key").asLong())
          .containsExactly(key("processInstanceKey"));
    }

    @Test
    void shouldListNoInstancesForProcessWithoutInstances() throws IOException {
      // when
      final var exitCode =
          execute("process", "instances", keyArgument("secondProcessKey"), "-p", runtimePath);

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      assertThat(stdoutAsJson().get("data")).isEmpty();
    }
  }

  @Nested
  class StateCommandTest {

    @Test
    void shouldPrintStatistics() throws IOException {
      // when
      final var exitCode = execute("state", "-p", runtimePath);

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      final var statistics = stdoutAsJson();
      assertThat(statistics.get("INCIDENTS").asInt()).isEqualTo(1);
      assertThat(statistics.get("ELEMENT_INSTANCE_KEY").asInt()).isEqualTo(3);
      assertThat(statistics.get("VARIABLES").asInt()).isEqualTo(4);
    }

    @Test
    void shouldListAllColumnFamilies() throws IOException {
      // when
      final var exitCode = execute("state", "list", "-p", runtimePath);

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      assertThat(stdoutAsJson().get("data"))
          .extracting(entry -> entry.get("cf").asText())
          .contains("DEFAULT", "KEY", "INCIDENTS", "PROCESS_CACHE", "VARIABLES");
    }

    @Test
    void shouldListSingleColumnFamilyIgnoringCase() throws IOException {
      // when
      final var exitCode = execute("state", "list", "-p", runtimePath, "-cf", "incidents");

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      assertSingleIncidentWithKey(keyArgument("incidentKey"));
    }

    @Test
    void shouldFormatKeyAsHex() throws IOException {
      // given
      final var columnFamilyPrefix = "00 00 00 00 00 00 00 22 ";
      final var incidentKeyInHex =
          String.format("%016x", key("incidentKey")).replaceAll("(..)(?!$)", "$1 ");

      // when
      final var exitCode =
          execute("state", "list", "-p", runtimePath, "-cf", "INCIDENTS", "-kf", "hex");

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      assertSingleIncidentWithKey(columnFamilyPrefix + incidentKeyInHex);
    }

    @Test
    void shouldFormatKeyWithCustomFormat() throws IOException {
      // given - the long key is read as two integers
      final var incidentKey = key("incidentKey");
      final var expectedKey = (incidentKey >>> Integer.SIZE) + ":" + (int) incidentKey;

      // when
      final var exitCode =
          execute("state", "list", "-p", runtimePath, "-cf", "INCIDENTS", "-kf", "ii");

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      assertSingleIncidentWithKey(expectedKey);
    }

    @Test
    void shouldFailOnUnknownColumnFamily() {
      // when
      final var exitCode = execute("state", "list", "-p", runtimePath, "-cf", "unknown");

      // then
      assertThat(exitCode).isEqualTo(ExitCode.SOFTWARE);
      assertThat(stderr()).contains("No enum constant", "ZbColumnFamilies.UNKNOWN");
    }

    @Test
    void shouldFailOnMissingState() {
      // given
      final var missingPath = tempDir.resolve("missing").toString();

      // when
      final var exitCode = execute("state", "-p", missingPath);

      // then
      assertThat(exitCode).isEqualTo(ExitCode.SOFTWARE);
      assertThat(stderr()).contains("Expected to find RocksDB instance", missingPath);
    }

    private void assertSingleIncidentWithKey(final String expectedKey) throws IOException {
      final var entries = stdoutAsJson().get("data");
      assertThat(entries).hasSize(1);
      assertThat(entries.get(0).get("cf").asText()).isEqualTo("INCIDENTS");
      assertThat(entries.get(0).get("key").asText()).isEqualTo(expectedKey);
      assertThat(entries.get(0).get("value").has("incidentRecord")).isTrue();
    }
  }

  @Nested
  class RaftCommandTest {

    @Test
    void shouldPrintUsageWithoutSubcommand() {
      // when
      final var exitCode = execute("raft", "-p", logPath);

      // then
      assertUsagePrinted(exitCode, "raft");
    }

    @Test
    void shouldPrintStatusAsJsonByDefault() throws IOException {
      // when
      final var exitCode = execute("raft", "status", "-p", logPath);

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      final var status = stdoutAsJson();
      assertThat(status.at("/meta/lastFlushedIndex").asLong()).isEqualTo(62);
      assertThat(status.at("/meta/commitIndex").asLong()).isEqualTo(61);
      assertThat(status.at("/config/newMembers")).hasSize(1);
    }

    @Test
    void shouldPrintStatusAsTable() {
      // when
      final var exitCode = execute("raft", "status", "-p", logPath, "-f", "table");

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      assertThat(stdout())
          .contains("Raft Status for partition '1':")
          .containsPattern("Last Flushed Index: +62\\R")
          .containsPattern("Commit Index: +61\\R")
          .contains("Id: 0, Type: ACTIVE, Hash: 384918240")
          .containsPattern("Old Members: +\\[]\\R");
    }

    @Test
    void shouldFailOnUnknownFormat() {
      // when
      final var exitCode = execute("raft", "status", "-p", logPath, "-f", "xml");

      // then
      assertUsageError(exitCode, "expected one of [JSON, TABLE] (case-insensitive) but was 'xml'");
    }
  }

  @Nested
  class LogCommandTest {

    @Test
    void shouldPrintUsageWithoutSubcommand() {
      // when
      final var exitCode = execute("log", "-p", logPath);

      // then
      assertUsagePrinted(exitCode, "log");
    }

    @Test
    void shouldPrintStatus() throws IOException {
      // when
      final var exitCode = execute("log", "status", "-p", logPath);

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      final var status = stdoutAsJson();
      assertThat(status.get("lowestRecordPosition").asLong()).isEqualTo(1);
      assertThat(status.get("highestRecordPosition").asLong()).isEqualTo(153);
      assertThat(status.get("lowestIndex").asLong()).isEqualTo(1);
      assertThat(status.get("highestIndex").asLong()).isEqualTo(62);
    }

    @Test
    void shouldAcceptPathBeforeSubcommand() throws IOException {
      // when
      final var exitCode = execute("log", "-p", logPath, "search", "-idx", "1");

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      assertThat(stdoutAsJson().get("index").asLong()).isEqualTo(1);
    }
  }

  @Nested
  class LogPrintCommandTest {

    @Test
    void shouldPrintCompleteLogAsJsonByDefault() throws IOException {
      // when
      final var exitCode = execute("log", "print", "-p", logPath);

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      final var records = stdoutAsJson();
      assertThat(records).hasSize(62);
      assertThat(records.get(0).get("index").asLong()).isEqualTo(1);
      assertThat(records.get(61).get("index").asLong()).isEqualTo(62);
    }

    @Test
    void shouldPrintJsonInPositionRange() throws IOException {
      // when
      final var exitCode =
          execute("log", "print", "-p", logPath, "--from", "150", "--to", "152", "-f", "json");

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      assertThat(stdoutAsJson())
          .extracting(entry -> entry.get("lowestPosition").asLong())
          .containsExactly(150L, 151L);
    }

    @Test
    void shouldPrintTableInPositionRange() {
      // when
      final var exitCode =
          execute("log", "print", "-p", logPath, "--from", "150", "--to", "152", "-f", "table");

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      final var lines = stdout().lines().toList();
      assertThat(lines).hasSize(3);
      assertThat(lines.get(0)).startsWith("Index Term Position SourceRecordPosition");
      assertThat(lines.get(1)).startsWith("59 1 150 ").contains("COMMAND JOB_BATCH ACTIVATE");
      assertThat(lines.get(2)).startsWith("60 1 151 ").contains("EVENT JOB_BATCH ACTIVATED");
    }

    @Test
    void shouldFilterByProcessInstance() throws IOException {
      // given
      final var instanceKey = key("processInstanceKey");

      // when
      final var exitCode =
          execute("log", "print", "-p", logPath, "--instanceKey", String.valueOf(instanceKey));

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      final var batches = stdoutAsJson();
      assertThat(batches).isNotEmpty().hasSizeLessThan(62);
      assertThat(batches)
          .allSatisfy(batch ->
              assertThat(batch.get("entries"))
                  .anySatisfy(entry ->
                      assertThat(entry.at("/recordValue/processInstanceKey").asLong())
                          .isEqualTo(instanceKey)));
    }

    @Test
    void shouldPrintDotGraph() {
      // when
      final var exitCode = execute("log", "print", "-p", logPath, "-f", "dot");

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      assertThat(stdout())
          .startsWith("digraph log {")
          .contains("1 [label=\"\\nCOMMAND\\nIDENTITY_SETUP\\nINITIALIZE\\nKey: -1\"];")
          .contains("3 -> 1;")
          .endsWith("}" + System.lineSeparator());
    }
  }

  @Nested
  class LogSearchCommandTest {

    @Test
    void shouldFindRecordByPosition() throws IOException {
      // when
      final var exitCode = execute("log", "search", "-p", logPath, "-pos", "151");

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      final var record = stdoutAsJson();
      assertThat(record.get("position").asLong()).isEqualTo(151);
      assertThat(record.get("intent").asText()).isEqualTo("ACTIVATED");
    }

    @Test
    void shouldFindEntryByIndex() throws IOException {
      // when
      final var exitCode = execute("log", "search", "-p", logPath, "-idx", "60");

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      final var entry = stdoutAsJson();
      assertThat(entry.get("index").asLong()).isEqualTo(60);
      assertThat(entry.get("lowestPosition").asLong()).isEqualTo(151);
    }

    @Test
    void shouldPrintEmptyObjectForUnknownPosition() throws IOException {
      // when
      final var exitCode = execute("log", "search", "-p", logPath, "-pos", "99999");

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      assertThat(stdoutAsJson()).isEmpty();
    }

    @Test
    void shouldPrintEmptyObjectForUnknownIndex() throws IOException {
      // when
      final var exitCode = execute("log", "search", "-p", logPath, "-idx", "99999");

      // then
      assertThat(exitCode).isEqualTo(ExitCode.OK);
      assertThat(stdoutAsJson()).isEmpty();
    }

    @Test
    void shouldFailWithoutPositionAndIndex() {
      // when
      final var exitCode = execute("log", "search", "-p", logPath);

      // then
      assertUsageError(exitCode, "Missing required argument (specify one of these)");
    }

    @Test
    void shouldFailWithBothPositionAndIndex() {
      // when
      final var exitCode = execute("log", "search", "-p", logPath, "-pos", "1", "-idx", "1");

      // then
      assertUsageError(exitCode, "are mutually exclusive (specify only one)");
    }
  }

  private record MainResult(int exitCode, String output) {}
}
