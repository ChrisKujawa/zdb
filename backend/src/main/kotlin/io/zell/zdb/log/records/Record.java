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
package io.zell.zdb.log.records;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.camunda.zeebe.protocol.record.RecordType;
import io.camunda.zeebe.protocol.record.RejectionType;
import io.camunda.zeebe.protocol.record.ValueType;
import io.camunda.zeebe.protocol.record.intent.Intent;
import java.io.IOException;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.util.Objects;

public record Record(
    long position,
    long sourceRecordPosition,
    long timestamp,
    long key,
    RecordType recordType,
    ValueType valueType,
    Intent intent,
    RejectionType rejectionType,
    String rejectionReason,
    Long requestId,
    int requestStreamId,
    int protocolVersion,
    String brokerVersion,
    Integer recordVersion,
    String authData,
    JsonNode recordValue,
    ProcessInstanceRelatedValue piRelatedValue) {

  public Record {
    Objects.requireNonNull(recordType, "recordType must not be null");
    Objects.requireNonNull(valueType, "valueType must not be null");
    Objects.requireNonNull(intent, "intent must not be null");
    Objects.requireNonNull(brokerVersion, "brokerVersion must not be null");
    Objects.requireNonNull(recordValue, "recordValue must not be null");
  }

  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  @Override
  public String toString() {
    var sw = new StringWriter();
    try (var gen = OBJECT_MAPPER.getFactory().createGenerator(sw)) {
      gen.writeStartObject();
      gen.writeNumberField("position", position);
      gen.writeNumberField("sourceRecordPosition", sourceRecordPosition);
      gen.writeNumberField("timestamp", timestamp);
      gen.writeNumberField("key", key);
      gen.writeStringField("recordType", recordType.name());
      gen.writeStringField("valueType", valueType.name());
      gen.writeStringField("intent", intent.name());
      if (rejectionType != RejectionType.NULL_VAL) {
        if (rejectionType == null) {
          gen.writeNullField("rejectionType");
        } else {
          gen.writeStringField("rejectionType", rejectionType.name());
        }
      }
      if (!"".equals(rejectionReason)) {
        if (rejectionReason == null) {
          gen.writeNullField("rejectionReason");
        } else {
          gen.writeStringField("rejectionReason", rejectionReason);
        }
      }
      if (!Long.valueOf(0L).equals(requestId)) {
        if (requestId == null) {
          gen.writeNullField("requestId");
        } else {
          gen.writeNumberField("requestId", requestId);
        }
      }
      if (requestStreamId != 0) {
        gen.writeNumberField("requestStreamId", requestStreamId);
      }
      gen.writeNumberField("protocolVersion", protocolVersion);
      gen.writeStringField("brokerVersion", brokerVersion);
      if (!Integer.valueOf(0).equals(recordVersion)) {
        if (recordVersion == null) {
          gen.writeNullField("recordVersion");
        } else {
          gen.writeNumberField("recordVersion", recordVersion);
        }
      }
      if (!"".equals(authData)) {
        if (authData == null) {
          gen.writeNullField("authData");
        } else {
          gen.writeStringField("authData", authData);
        }
      }
      gen.writeFieldName("recordValue");
      gen.writeTree(recordValue);
      gen.writeEndObject();
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to serialize Record to JSON", e);
    }
    return sw.toString();
  }
}
