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

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.camunda.zeebe.protocol.record.value.BpmnElementType;
import io.camunda.zeebe.protocol.record.value.BpmnEventType;
import java.util.Objects;

@JsonIgnoreProperties(ignoreUnknown = true)
public record ProcessInstanceRecordDetails(
    @JsonProperty(required = true) String bpmnProcessId,
    @JsonProperty(required = true) int version,
    String tenantId,
    @JsonProperty(required = true) long processDefinitionKey,
    @JsonProperty(required = true) long processInstanceKey,
    @JsonProperty(required = true) String elementId,
    @JsonProperty(required = true) long flowScopeKey,
    @JsonProperty(required = true) BpmnElementType bpmnElementType,
    BpmnEventType bpmnEventType,
    @JsonProperty(required = true) long parentProcessInstanceKey,
    @JsonProperty(required = true) long parentElementInstanceKey) {

  public ProcessInstanceRecordDetails {
    Objects.requireNonNull(bpmnProcessId, "bpmnProcessId must not be null");
    Objects.requireNonNull(elementId, "elementId must not be null");
    Objects.requireNonNull(bpmnElementType, "bpmnElementType must not be null");
  }
}
