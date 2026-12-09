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
package io.zell.zdb.state.instance;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.cfg.CoercionAction;
import com.fasterxml.jackson.databind.cfg.CoercionInputShape;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.type.LogicalType;
import io.camunda.zeebe.protocol.ZbColumnFamilies;
import io.camunda.zeebe.protocol.record.value.BpmnElementType;
import io.zell.zdb.state.ZeebeDbReader;
import java.nio.file.Path;
import java.util.function.Predicate;

public class InstanceState {

  private final ObjectMapper objectMapper =
      JsonMapper.builder()
          .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
          .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
          .enable(DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS)
          .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
          .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
          .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
          .withCoercionConfig(
              LogicalType.Textual,
              cfg -> {
                cfg.setCoercion(CoercionInputShape.Integer, CoercionAction.Fail);
                cfg.setCoercion(CoercionInputShape.Float, CoercionAction.Fail);
                cfg.setCoercion(CoercionInputShape.Boolean, CoercionAction.Fail);
              })
          .build();
  private final ZeebeDbReader zeebeDbReader;

  public InstanceState(Path statePath) {
    this.zeebeDbReader = new ZeebeDbReader(statePath);
  }

  public String getInstance(long elementInstanceKey) {
    return zeebeDbReader.getValueAsJson(ZbColumnFamilies.ELEMENT_INSTANCE_KEY, elementInstanceKey);
  }

  public void listInstances(ZeebeDbReader.JsonValueWithKeyPrefixVisitor visitor) {
    zeebeDbReader.visitDBWithPrefix(ZbColumnFamilies.ELEMENT_INSTANCE_KEY, visitor);
  }

  public void listProcessInstances(
      Predicate<ProcessInstanceRecordDetails> predicate,
      ZeebeDbReader.JsonValueWithKeyPrefixVisitor visitor) {
    zeebeDbReader.visitDBWithPrefix(
        ZbColumnFamilies.ELEMENT_INSTANCE_KEY,
        (key, value) -> {
          final InstanceDetails instanceDetails;
          try {
            instanceDetails = objectMapper.readValue(value, InstanceDetails.class);
            if (instanceDetails == null) {
              throw new IllegalArgumentException("InstanceDetails must not be null");
            }
          } catch (JsonProcessingException | IllegalArgumentException e) {
            throw new RuntimeException("Failed to deserialize InstanceDetails", e);
          }
          var processInstanceRecord = instanceDetails.elementRecord().processInstanceRecord();
          if (processInstanceRecord.bpmnElementType() == BpmnElementType.PROCESS
              && predicate.test(processInstanceRecord)) {
            visitor.visit(key, value);
          }
        });
  }
}
