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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.MismatchedInputException;
import io.camunda.zeebe.db.impl.ZeebeDbConstants;
import io.camunda.zeebe.protocol.ZbColumnFamilies;
import io.camunda.zeebe.protocol.record.RecordType;
import io.camunda.zeebe.protocol.record.RejectionType;
import io.camunda.zeebe.protocol.record.ValueType;
import io.camunda.zeebe.protocol.record.intent.ProcessInstanceIntent;
import io.camunda.zeebe.test.util.MsgPackUtil;
import io.zell.zdb.log.LogContentReader;
import io.zell.zdb.log.LogFactory;
import io.zell.zdb.log.LogStatusDetails;
import io.zell.zdb.log.records.Record;
import io.zell.zdb.state.incident.IncidentDetails;
import io.zell.zdb.state.instance.InstanceState;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.NoSuchElementException;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.FlushOptions;
import org.rocksdb.RocksDB;

final class MigrationEdgeCaseTest {

  private static SnapshotFixture fixture;

  @BeforeAll
  static void setUpSnapshot() throws IOException {
    fixture = SnapshotFixture.unzip(Path.of("src/test/resources/zeebe-states/v8.8.zip"), "v8.8");
  }

  @AfterAll
  static void tearDownSnapshot() throws IOException {
    if (fixture != null) {
      fixture.cleanup();
    }
  }

  @Test
  void shouldOmitDefaultSentinelsInLogStatusDetails() {
    // given
    final var emptyDetails = new LogStatusDetails();

    final var raftOnlyDetails = new LogStatusDetails();
    raftOnlyDetails.setLowestIndex(1);
    raftOnlyDetails.setHighestIndex(3);
    raftOnlyDetails.setHighestTerm(2);

    // when / then
    assertThat(emptyDetails.toString()).isEqualTo("{}");
    assertThat(raftOnlyDetails.toString())
        .isEqualTo("{\"lowestIndex\":1,\"highestIndex\":3,\"highestTerm\":2}");
  }

  @Test
  void shouldPreserveExplicitNullsWhileOmittingDefaultSentinelsInRecordToString() {
    // given
    final var emptyObject = new ObjectMapper().createObjectNode();
    final var recordWithDefaultSentinels =
        new Record(
            1L,
            -1L,
            100L,
            2L,
            RecordType.EVENT,
            ValueType.PROCESS_INSTANCE,
            ProcessInstanceIntent.ELEMENT_ACTIVATING,
            RejectionType.NULL_VAL,
            "",
            0L,
            0,
            4,
            "8.8.0",
            0,
            "",
            emptyObject,
            null);
    final var recordWithExplicitNulls =
        new Record(
            1L,
            -1L,
            100L,
            2L,
            RecordType.EVENT,
            ValueType.PROCESS_INSTANCE,
            ProcessInstanceIntent.ELEMENT_ACTIVATING,
            null,
            null,
            null,
            0,
            4,
            "8.8.0",
            null,
            null,
            emptyObject,
            null);

    // when / then
    assertThat(recordWithDefaultSentinels.toString())
        .isEqualTo(
            "{\"position\":1,\"sourceRecordPosition\":-1,\"timestamp\":100,\"key\":2,"
                + "\"recordType\":\"EVENT\",\"valueType\":\"PROCESS_INSTANCE\","
                + "\"intent\":\"ELEMENT_ACTIVATING\",\"protocolVersion\":4,"
                + "\"brokerVersion\":\"8.8.0\",\"recordValue\":{}}");
    assertThat(recordWithExplicitNulls.toString())
        .isEqualTo(
            "{\"position\":1,\"sourceRecordPosition\":-1,\"timestamp\":100,\"key\":2,"
                + "\"recordType\":\"EVENT\",\"valueType\":\"PROCESS_INSTANCE\","
                + "\"intent\":\"ELEMENT_ACTIVATING\",\"rejectionType\":null,"
                + "\"rejectionReason\":null,\"requestId\":null,\"protocolVersion\":4,"
                + "\"brokerVersion\":\"8.8.0\",\"recordVersion\":null,\"authData\":null,"
                + "\"recordValue\":{}}");
  }

  @Test
  void shouldThrowIllegalArgumentExceptionWhenLogPathHasNoFileName() {
    // when / then
    assertThatThrownBy(() -> LogFactory.newReader(Path.of("/")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Expected to extract partition as integer from path, but path was '/'.");
  }

  @Test
  void shouldRejectNullRequiredFieldsInRecordConstructor() {
    // given
    final var emptyObject = new ObjectMapper().createObjectNode();

    // when / then
    assertThatThrownBy(() ->
            new Record(
                1L,
                -1L,
                100L,
                2L,
                null,
                ValueType.PROCESS_INSTANCE,
                ProcessInstanceIntent.ELEMENT_ACTIVATING,
                RejectionType.NULL_VAL,
                "",
                0L,
                0,
                4,
                "8.8.0",
                0,
                "",
                emptyObject,
                null))
        .isInstanceOf(NullPointerException.class)
        .hasMessage("recordType must not be null");
    assertThatThrownBy(() ->
            new Record(
                1L,
                -1L,
                100L,
                2L,
                RecordType.EVENT,
                ValueType.PROCESS_INSTANCE,
                ProcessInstanceIntent.ELEMENT_ACTIVATING,
                RejectionType.NULL_VAL,
                "",
                0L,
                0,
                4,
                null,
                0,
                "",
                emptyObject,
                null))
        .isInstanceOf(NullPointerException.class)
        .hasMessage("brokerVersion must not be null");
    assertThatThrownBy(() ->
            new Record(
                1L,
                -1L,
                100L,
                2L,
                RecordType.EVENT,
                ValueType.PROCESS_INSTANCE,
                ProcessInstanceIntent.ELEMENT_ACTIVATING,
                RejectionType.NULL_VAL,
                "",
                0L,
                0,
                4,
                "8.8.0",
                0,
                "",
                null,
                null))
        .isInstanceOf(NullPointerException.class)
        .hasMessage("recordValue must not be null");
  }

  @Test
  void shouldHonorIteratorContractInLogContentReader() {
    // given
    final var logPath = ZeebePaths.getLogPath(fixture.snapshotDir().toFile(), "1");
    final var expectedRecords = new LogContentReader(logPath).readAll().getRecords();
    assertThat(expectedRecords).hasSizeGreaterThan(1);

    // when / then: next() without a prior hasNext() returns the first record
    final var directNextReader = new LogContentReader(logPath);
    assertThat(directNextReader.next().index()).isEqualTo(expectedRecords.getFirst().index());

    // when / then: repeated hasNext() calls are idempotent and do not drop records
    final var repeatedHasNextReader = new LogContentReader(logPath);
    assertThat(repeatedHasNextReader.hasNext()).isTrue();
    assertThat(repeatedHasNextReader.hasNext()).isTrue();
    assertThat(repeatedHasNextReader.next().index()).isEqualTo(expectedRecords.getFirst().index());
    assertThat(repeatedHasNextReader.next().index()).isEqualTo(expectedRecords.get(1).index());

    // when / then: limitToPosition stays sticky across repeated hasNext() calls
    final var limitedReader = new LogContentReader(logPath);
    limitedReader.limitToPosition(1L);
    while (limitedReader.hasNext()) {
      limitedReader.next();
    }
    assertThat(limitedReader.hasNext()).isFalse();
    assertThat(limitedReader.hasNext()).isFalse();
    assertThatThrownBy(limitedReader::next).isInstanceOf(NoSuchElementException.class);

    // when / then: filtered-empty and drained readers throw NoSuchElementException
    final var filteredEmptyReader = new LogContentReader(logPath);
    filteredEmptyReader.filterForProcessInstance(0xCAFE);
    assertThatThrownBy(filteredEmptyReader::next).isInstanceOf(NoSuchElementException.class);

    final var drainedReader = new LogContentReader(logPath);
    while (drainedReader.hasNext()) {
      drainedReader.next();
    }
    assertThatThrownBy(drainedReader::next).isInstanceOf(NoSuchElementException.class);
  }

  @Test
  void shouldPropagateVisitorExceptionsWithoutWrappingInInstanceState() {
    // given
    final var runtimePath = ZeebePaths.getRuntimePath(fixture.snapshotDir().toFile(), "1");
    final var instanceState = new InstanceState(runtimePath);

    // when / then
    assertThatThrownBy(() ->
            instanceState.listProcessInstances(
                record -> true,
                (k, v) -> {
                  throw new UncheckedIOException(new IOException("disk full"));
                }))
        .isInstanceOf(UncheckedIOException.class)
        .hasMessageContaining("disk full");
  }

  @Test
  void shouldFailFastWhenCorruptedElementInstanceMissesRequiredFields(@TempDir final Path tempDir)
      throws Exception {
    // given
    putRawElementInstanceJson(
        tempDir,
        "{\"parentKey\":-1,\"childCount\":0,\"elementRecord\":{\"state\":\"ELEMENT_ACTIVATED\"}}");

    final var instanceState = new InstanceState(tempDir);

    // when / then
    assertThatThrownBy(() -> instanceState.listProcessInstances(r -> true, (k, v) -> {}))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("Failed to deserialize InstanceDetails");
  }

  @Test
  void shouldFailFastWhenElementInstanceContainsFloatForIntegerField(@TempDir final Path tempDir)
      throws Exception {
    // given
    putRawElementInstanceJson(
        tempDir,
        """
        {"parentKey":-1,"multiInstanceLoopCounter":0,"childTerminatedCount":0,\
        "childCompletedCount":0,"childActivatedCount":0,"childCount":0,\
        "elementRecord":{"key":1,"state":"ELEMENT_ACTIVATED",\
        "processInstanceRecord":{"bpmnProcessId":"p","version":1,"processDefinitionKey":123.9,\
        "processInstanceKey":1,"elementId":"p","flowScopeKey":-1,"bpmnElementType":"PROCESS",\
        "parentProcessInstanceKey":-1,"parentElementInstanceKey":-1}}}\
        """);

    final var instanceState = new InstanceState(tempDir);

    // when / then
    assertThatThrownBy(() -> instanceState.listProcessInstances(r -> true, (k, v) -> {}))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("Failed to deserialize InstanceDetails");
  }

  @Test
  void shouldFailFastWhenElementInstanceContainsNumericEnumOrdinal(@TempDir final Path tempDir)
      throws Exception {
    // given
    putRawElementInstanceJson(
        tempDir,
        """
        {"parentKey":-1,"multiInstanceLoopCounter":0,"childTerminatedCount":0,\
        "childCompletedCount":0,"childActivatedCount":0,"childCount":0,\
        "elementRecord":{"key":1,"state":"ELEMENT_ACTIVATED",\
        "processInstanceRecord":{"bpmnProcessId":"p","version":1,"processDefinitionKey":123,\
        "processInstanceKey":1,"elementId":"p","flowScopeKey":-1,"bpmnElementType":0,\
        "parentProcessInstanceKey":-1,"parentElementInstanceKey":-1}}}\
        """);

    final var instanceState = new InstanceState(tempDir);

    // when / then
    assertThatThrownBy(() -> instanceState.listProcessInstances(r -> true, (k, v) -> {}))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("Failed to deserialize InstanceDetails");
  }

  @Test
  void shouldFailFastWhenElementInstanceValueDecodesToJsonNull(@TempDir final Path tempDir)
      throws Exception {
    // given: empty MsgPack value decodes via MsgPackConverter.convertToJson to "null"
    putRawElementInstanceJson(tempDir, "");

    final var instanceState = new InstanceState(tempDir);

    // when / then
    assertThatThrownBy(() -> instanceState.listProcessInstances(r -> true, (k, v) -> {}))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("Failed to deserialize InstanceDetails");
  }

  @Test
  void shouldFailFastWhenElementInstanceContainsExplicitNullOrCoercedScalars(
      @TempDir final Path tempDir) throws Exception {
    final var valid =
        """
        {"parentKey":-1,"multiInstanceLoopCounter":0,"childTerminatedCount":0,\
        "childCompletedCount":0,"childActivatedCount":0,"childCount":0,\
        "elementRecord":{"key":1,"state":"ELEMENT_ACTIVATED",\
        "processInstanceRecord":{"bpmnProcessId":"p","version":1,"processDefinitionKey":123,\
        "processInstanceKey":1,"elementId":"p","flowScopeKey":-1,"bpmnElementType":"PROCESS",\
        "parentProcessInstanceKey":-1,"parentElementInstanceKey":-1}}}\
        """;

    for (final var corrupted :
        new String[] {
          valid.replace("\"parentKey\":-1", "\"parentKey\":null"),
          valid.replace("\"bpmnProcessId\":\"p\"", "\"bpmnProcessId\":null"),
          valid.replace("\"bpmnProcessId\":\"p\"", "\"bpmnProcessId\":999"),
          valid.replace("\"processDefinitionKey\":123", "\"processDefinitionKey\":\"123\""),
        }) {
      final var subDir = java.nio.file.Files.createTempDirectory(tempDir, "case-");
      putRawElementInstanceJson(subDir, corrupted);
      final var instanceState = new InstanceState(subDir);

      assertThatThrownBy(() -> instanceState.listProcessInstances(r -> true, (k, v) -> {}))
          .isInstanceOf(RuntimeException.class)
          .hasMessageContaining("Failed to deserialize InstanceDetails");
    }
  }

  @Test
  void shouldFailFastWhenIncidentDetailsMissesRequiredKey() {
    // given
    final var mapper = new ObjectMapper();

    // when / then
    assertThatThrownBy(() -> mapper.readValue("{}", IncidentDetails.class))
        .isInstanceOf(MismatchedInputException.class);
  }

  private static void putRawElementInstanceJson(final Path dbDir, final String json)
      throws Exception {
    try (final var rocksDb = RocksDB.open(dbDir.toString())) {
      final byte[] keyBytes = new byte[16];
      final var keyBuffer = new UnsafeBuffer(keyBytes);
      keyBuffer.putLong(
          0, ZbColumnFamilies.ELEMENT_INSTANCE_KEY.getValue(), ZeebeDbConstants.ZB_DB_BYTE_ORDER);
      keyBuffer.putLong(Long.BYTES, 42L, ZeebeDbConstants.ZB_DB_BYTE_ORDER);
      rocksDb.put(keyBytes, MsgPackUtil.asMsgPackReturnArray(json));
      rocksDb.flush(new FlushOptions().setWaitForFlush(true));
    }
  }
}
