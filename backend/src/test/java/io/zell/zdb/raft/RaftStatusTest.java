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
package io.zell.zdb.raft;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.atomix.raft.storage.serializer.MetaStoreSerializer;
import io.atomix.raft.storage.system.Configuration;
import io.atomix.raft.storage.system.MetaStoreRecord;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

final class RaftStatusTest {

  @Test
  void shouldRejectRootPartitionPathWithoutFileName() {
    // when / then
    assertThatThrownBy(() -> new RaftStatus(Path.of("/")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Expected partition directory path with file name, but path was '/'.");
  }

  @Test
  void shouldPropagateUncheckedIoExceptionWhenMetaFileIsMissing(@TempDir final Path tempDir)
      throws IOException {
    // given
    final var partitionPath = Files.createDirectory(tempDir.resolve("1"));
    final var raftStatus = new RaftStatus(partitionPath);

    // when / then
    assertThatThrownBy(raftStatus::detailsAsJson)
        .isInstanceOf(UncheckedIOException.class)
        .hasMessageContaining("Failed to read meta store record from")
        .hasMessageContaining("raft-partition-partition-1.meta");
  }

  @Test
  void shouldPropagateUncheckedIoExceptionWhenConfFileIsMissing(@TempDir final Path tempDir)
      throws IOException {
    // given
    final var partitionPath = Files.createDirectory(tempDir.resolve("1"));
    writeMetaFile(partitionPath.resolve("raft-partition-partition-1.meta"), null);
    final var raftStatus = new RaftStatus(partitionPath);

    // when / then
    assertThatThrownBy(raftStatus::detailsAsJson)
        .isInstanceOf(UncheckedIOException.class)
        .hasMessageContaining("Failed to read configuration from")
        .hasMessageContaining("raft-partition-partition-1.conf");
  }

  @Test
  void shouldDefaultNullVotedForToEmptyStringInDetailsJson(@TempDir final Path tempDir)
      throws IOException {
    // given
    final var partitionPath = Files.createDirectory(tempDir.resolve("1"));
    writeMetaFile(partitionPath.resolve("raft-partition-partition-1.meta"), null);
    final var serializer = new MetaStoreSerializer();
    final var confBuffer =
        serializer.writeConfiguration(new Configuration(2L, 1L, 100L, List.of(), List.of()));
    confBuffer.flip();
    final var confBytes = new byte[confBuffer.remaining()];
    confBuffer.get(confBytes);
    Files.write(partitionPath.resolve("raft-partition-partition-1.conf"), confBytes);

    final var raftStatus = new RaftStatus(partitionPath);

    // when / then
    assertThat(raftStatus.details().meta().votedFor()).isEmpty();
    assertThat(raftStatus.detailsAsJson()).contains("\"votedFor\":\"\"");
  }

  private static void writeMetaFile(final Path metaPath, final String votedFor) throws IOException {
    final var serializer = new MetaStoreSerializer();
    serializer.writeRecord(new MetaStoreRecord(1L, 5L, 4L, votedFor));
    final var buffer = serializer.metaByteBuffer().duplicate();
    buffer.rewind();
    final var bytes = new byte[buffer.remaining()];
    buffer.get(bytes);
    Files.write(metaPath, bytes);
  }
}
