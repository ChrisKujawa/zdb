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
import java.util.Objects;

@JsonIgnoreProperties(ignoreUnknown = true)
public record InstanceDetails(
    @JsonProperty(required = true) long parentKey,
    @JsonProperty(required = true) int multiInstanceLoopCounter,
    @JsonProperty(required = true) int childTerminatedCount,
    @JsonProperty(required = true) int childCompletedCount,
    @JsonProperty(required = true) int childActivatedCount,
    @JsonProperty(required = true) int childCount,
    String interruptingEventKeyProp,
    Long calledChildInstanceKeyProp,
    @JsonProperty(required = true) ElementDetails elementRecord) {

  public InstanceDetails {
    Objects.requireNonNull(elementRecord, "elementRecord must not be null");
  }
}
