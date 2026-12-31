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
package io.zell.zdb.log;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.StringWriter;
import java.io.UncheckedIOException;

public class LogStatusDetails {

  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  private long lowestRecordPosition = Long.MAX_VALUE;
  private long highestRecordPosition = Long.MIN_VALUE;
  private long lowestIndex = Long.MAX_VALUE;
  private long highestIndex = Long.MIN_VALUE;
  private long highestTerm = Long.MIN_VALUE;

  public long getLowestRecordPosition() {
    return lowestRecordPosition;
  }

  public void setLowestRecordPosition(long lowestRecordPosition) {
    this.lowestRecordPosition = lowestRecordPosition;
  }

  public long getHighestRecordPosition() {
    return highestRecordPosition;
  }

  public void setHighestRecordPosition(long highestRecordPosition) {
    this.highestRecordPosition = highestRecordPosition;
  }

  public long getLowestIndex() {
    return lowestIndex;
  }

  public void setLowestIndex(long lowestIndex) {
    this.lowestIndex = lowestIndex;
  }

  public long getHighestIndex() {
    return highestIndex;
  }

  public void setHighestIndex(long highestIndex) {
    this.highestIndex = highestIndex;
  }

  public long getHighestTerm() {
    return highestTerm;
  }

  public void setHighestTerm(long highestTerm) {
    this.highestTerm = highestTerm;
  }

  @Override
  public String toString() {
    var sw = new StringWriter();
    try (var gen = OBJECT_MAPPER.getFactory().createGenerator(sw)) {
      gen.writeStartObject();
      if (lowestRecordPosition != Long.MAX_VALUE) {
        gen.writeNumberField("lowestRecordPosition", lowestRecordPosition);
      }
      if (highestRecordPosition != Long.MIN_VALUE) {
        gen.writeNumberField("highestRecordPosition", highestRecordPosition);
      }
      if (lowestIndex != Long.MAX_VALUE) {
        gen.writeNumberField("lowestIndex", lowestIndex);
      }
      if (highestIndex != Long.MIN_VALUE) {
        gen.writeNumberField("highestIndex", highestIndex);
      }
      if (highestTerm != Long.MIN_VALUE) {
        gen.writeNumberField("highestTerm", highestTerm);
      }
      gen.writeEndObject();
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to serialize LogStatusDetails to JSON", e);
    }
    return sw.toString();
  }
}
