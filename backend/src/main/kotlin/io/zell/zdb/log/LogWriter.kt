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
package io.zell.zdb.log

import io.zell.zdb.log.records.PersistedRecord
import java.io.OutputStream
import java.io.PrintWriter

class LogWriter(val out: OutputStream, val reader: LogContentReader) {

    companion object {
        const val COLUMN_TITLE =
            "Index Term Position SourceRecordPosition Timestamp Key RecordType ValueType Intent ProcessInstanceKey BPMNElementType "
    }

    fun writeAsTable() {
        val printWriter = PrintWriter(out, true)
        printWriter.println(COLUMN_TITLE)
        var separator = ""
        while (reader.hasNext()) {
            val record: PersistedRecord = reader.next()
            printWriter.print(separator + record.asColumnString())
            separator = ""
        }
        printWriter.flush()
    }
}
