/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.iceberg;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.TypeUtil;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Reusable Iceberg specification assertions for Paimon Iceberg compatibility tests. */
public final class IcebergSpecAssertions {

    private static final int FIRST_PARTITION_FIELD_ID = 1000;

    private IcebergSpecAssertions() {}

    /**
     * Assert that every historical schema and partition spec on the Iceberg table uses strictly
     * positive field IDs ({@code >= 1}, never {@code 0}).
     */
    public static void assertAllFieldIdsPositive(Table icebergTable) {
        assertThat(icebergTable.schemas()).isNotEmpty();
        assertThat(TypeUtil.indexById(icebergTable.schema().asStruct()).keySet()).isNotEmpty();
        for (Schema schema : icebergTable.schemas().values()) {
            assertFieldIdsPositive(schema);
        }
        for (PartitionSpec spec : icebergTable.specs().values()) {
            for (PartitionField pf : spec.fields()) {
                assertThat(pf.sourceId()).isGreaterThanOrEqualTo(1);
                assertThat(pf.fieldId()).isGreaterThanOrEqualTo(FIRST_PARTITION_FIELD_ID);
            }
        }
    }

    private static void assertFieldIdsPositive(Schema schema) {
        Set<Integer> allIds = TypeUtil.indexById(schema.asStruct()).keySet();
        assertThat(allIds).allSatisfy(id -> assertThat(id).isGreaterThanOrEqualTo(1));
    }

    /** Read all records from an Iceberg table as their string representations. */
    public static List<String> readRecordsAsStrings(Table icebergTable) throws IOException {
        return readRecordsAsStrings(icebergTable, null);
    }

    /**
     * Read records from an Iceberg table matching an optional Iceberg filter {@link Expression} as
     * their string representations.
     */
    public static List<String> readRecordsAsStrings(Table icebergTable, Expression filter)
            throws IOException {
        int numCols = icebergTable.schema().columns().size();
        List<String> rows = new ArrayList<>();
        IcebergGenerics.ScanBuilder scan = IcebergGenerics.read(icebergTable);
        if (filter != null) {
            scan = scan.where(filter);
        }
        try (CloseableIterable<Record> records = scan.build()) {
            for (Record r : records) {
                if (r.size() == numCols) {
                    rows.add(r.toString());
                } else {
                    // Iceberg DV scans append an internal _pos column to Record; project only
                    // the table's schema columns for stable string output.
                    StringBuilder sb = new StringBuilder("Record(");
                    for (int i = 0; i < numCols; i++) {
                        if (i > 0) {
                            sb.append(", ");
                        }
                        sb.append(r.get(i));
                    }
                    sb.append(")");
                    rows.add(sb.toString());
                }
            }
        }
        return rows;
    }

    /**
     * Assert that every data file manifest stats map ({@code nullValueCounts}, {@code lowerBounds},
     * {@code upperBounds}) in the current snapshot uses strictly positive field IDs present in the
     * table's schemas.
     */
    public static void assertManifestStatsIdsPositive(Table icebergTable) throws IOException {
        Set<Integer> validIds = new HashSet<>();
        for (Schema schema : icebergTable.schemas().values()) {
            validIds.addAll(TypeUtil.indexById(schema.asStruct()).keySet());
        }
        Snapshot snapshot = icebergTable.currentSnapshot();
        assertThat(snapshot).isNotNull();
        int inspectedFiles = 0;
        for (ManifestFile mf : snapshot.dataManifests(icebergTable.io())) {
            try (CloseableIterable<DataFile> files =
                    ManifestFiles.read(mf, icebergTable.io(), icebergTable.specs())) {
                for (DataFile df : files) {
                    assertStatsMapKeysPositive(df.nullValueCounts(), validIds);
                    assertStatsMapKeysPositive(df.lowerBounds(), validIds);
                    assertStatsMapKeysPositive(df.upperBounds(), validIds);
                    inspectedFiles++;
                }
            }
        }
        assertThat(inspectedFiles).isGreaterThan(0);
    }

    private static void assertStatsMapKeysPositive(Map<Integer, ?> stats, Set<Integer> validIds) {
        assertThat(stats).isNotNull().isNotEmpty();
        for (Integer fieldId : stats.keySet()) {
            assertThat(fieldId).isGreaterThanOrEqualTo(1);
            assertThat(validIds).contains(fieldId);
        }
    }
}
