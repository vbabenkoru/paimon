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

package org.apache.paimon.schema;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.TableType;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.CatalogUtils;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.ShiftFieldId;
import org.apache.paimon.types.VectorType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link CoreOptions#FIELD_ID_ONE_BASED} at table creation and evolution. */
public class FieldIdOneBasedTest {

    @TempDir java.nio.file.Path tempDir;

    private Schema.Builder schemaBuilder() {
        return Schema.newBuilder()
                .column("a", DataTypes.INT())
                .column(
                        "s",
                        DataTypes.ROW(
                                DataTypes.FIELD(0, "x", DataTypes.INT()),
                                DataTypes.FIELD(0, "y", DataTypes.STRING())))
                .column("m", DataTypes.MAP(DataTypes.STRING(), DataTypes.ARRAY(DataTypes.INT())));
    }

    private SchemaManager newSchemaManager(String name) {
        return new FileSystemSchemaManager(
                LocalFileIO.create(),
                new Path(tempDir.toString() + "/" + name + UUID.randomUUID()));
    }

    @Test
    public void testDefaultRemainsZeroBased() throws Exception {
        TableSchema schema = newSchemaManager("t").createTable(schemaBuilder().build());
        assertThat(topLevelIds(schema)).containsExactly(0, 1, 4);
        RowType nested = (RowType) schema.fields().get(1).type();
        assertThat(nested.getFields().get(0).id()).isEqualTo(2);
        assertThat(nested.getFields().get(1).id()).isEqualTo(3);
        assertThat(schema.highestFieldId()).isEqualTo(4);
    }

    @Test
    public void testOneBasedShiftsAllIds() throws Exception {
        TableSchema schema =
                newSchemaManager("t")
                        .createTable(
                                schemaBuilder()
                                        .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "true")
                                        .build());
        assertThat(topLevelIds(schema)).containsExactly(1, 2, 5);
        RowType nested = (RowType) schema.fields().get(1).type();
        assertThat(nested.getFields().get(0).id()).isEqualTo(3);
        assertThat(nested.getFields().get(1).id()).isEqualTo(4);
        // map/array types carry no ids of their own; ensure the structure survived the shift
        MapType map = (MapType) schema.fields().get(2).type();
        assertThat(map.getValueType()).isInstanceOf(ArrayType.class);
        assertThat(schema.highestFieldId()).isEqualTo(5);
    }

    @Test
    public void testEvolutionContinuesFromShiftedIds() throws Exception {
        SchemaManager manager = newSchemaManager("t");
        manager.createTable(
                schemaBuilder().option(CoreOptions.FIELD_ID_ONE_BASED.key(), "true").build());
        TableSchema evolved = manager.commitChanges(SchemaChange.addColumn("z", DataTypes.INT()));
        DataField added =
                evolved.fields().stream()
                        .filter(f -> f.name().equals("z"))
                        .findFirst()
                        .orElseThrow(IllegalStateException::new);
        assertThat(added.id()).isEqualTo(6);
        assertThat(evolved.highestFieldId()).isEqualTo(6);
    }

    @Test
    public void testShiftPreservesGeneratedColumns() throws Exception {
        SchemaManager manager = newSchemaManager("t");
        TableSchema schema =
                manager.createTable(
                        Schema.newBuilder()
                                .column("name", DataTypes.STRING())
                                .generatedColumn("label", DataTypes.STRING(), "UPPER(name)")
                                .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "true")
                                .build());
        assertThat(topLevelIds(schema)).containsExactly(1, 2);
        assertThat(schema.fields().get(1).generationExpression()).isEqualTo("UPPER(name)");
        assertThat(manager.latest().get().fields().get(1).generationExpression())
                .isEqualTo("UPPER(name)");
    }

    @Test
    public void testEmptyOneBasedTableNeverAllocatesIdZero() throws Exception {
        SchemaManager manager = newSchemaManager("t");
        TableSchema created =
                manager.createTable(
                        Schema.newBuilder()
                                .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "true")
                                .build());
        assertThat(created.highestFieldId()).isEqualTo(0);
        TableSchema evolved =
                manager.commitChanges(SchemaChange.addColumn("value", DataTypes.INT()));
        assertThat(topLevelIds(evolved)).containsExactly(1);

        // the default remains zero-based
        SchemaManager zeroBased = newSchemaManager("t2");
        zeroBased.createTable(Schema.newBuilder().build());
        assertThat(
                        topLevelIds(
                                zeroBased.commitChanges(
                                        SchemaChange.addColumn("value", DataTypes.INT()))))
                .containsExactly(0);
    }

    @Test
    public void testCreateFromPersistedOneBasedSchemaPreservesIds() throws Exception {
        // the copy_files procedure rebuilds a Schema from a persisted TableSchema, options
        // included; already-shifted ids must survive creation unchanged, since the copied
        // data files embed them
        SchemaManager source = newSchemaManager("src");
        TableSchema sourceSchema =
                source.createTable(
                        schemaBuilder()
                                .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "true")
                                .build());
        assertThat(topLevelIds(sourceSchema)).containsExactly(1, 2, 5);

        Schema copied =
                new Schema(
                        sourceSchema.fields(),
                        sourceSchema.partitionKeys(),
                        sourceSchema.primaryKeys(),
                        sourceSchema.options(),
                        sourceSchema.comment());
        TableSchema copiedSchema = newSchemaManager("dst").createTable(copied);
        assertThat(topLevelIds(copiedSchema)).isEqualTo(topLevelIds(sourceSchema));
        RowType sourceNested = (RowType) sourceSchema.fields().get(1).type();
        RowType copiedNested = (RowType) copiedSchema.fields().get(1).type();
        assertThat(copiedNested.getFields().stream().map(DataField::id))
                .containsExactlyElementsOf(
                        sourceNested.getFields().stream()
                                .map(DataField::id)
                                .collect(java.util.stream.Collectors.toList()));
        assertThat(copiedSchema.highestFieldId()).isEqualTo(sourceSchema.highestFieldId());
    }

    @Test
    public void testInvalidOptionValueRejected() throws Exception {
        SchemaManager manager = newSchemaManager("t");
        manager.createTable(schemaBuilder().build());
        // a lax parse would persist this as an accidental 'false' that the immutability
        // check then freezes forever
        assertThatThrownBy(
                        () ->
                                manager.commitChanges(
                                        SchemaChange.setOption(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "yes")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testOneBasedImmutableAndCreateTimeOnly() throws Exception {
        // registered as immutable, so ALTER is rejected once the table has snapshots
        assertThat(CoreOptions.IMMUTABLE_OPTIONS).contains(CoreOptions.FIELD_ID_ONE_BASED.key());
        // ids are assigned once at creation, so changing the value is rejected even before the
        // first snapshot: the ids would keep their base while the option claims another one
        SchemaManager manager = newSchemaManager("t");
        manager.createTable(schemaBuilder().build());
        assertThatThrownBy(
                        () ->
                                manager.commitChanges(
                                        SchemaChange.setOption(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "true")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());
        // removing the option from a one-based table would change the effective value back
        SchemaManager oneBased = newSchemaManager("t2");
        oneBased.createTable(
                schemaBuilder().option(CoreOptions.FIELD_ID_ONE_BASED.key(), "true").build());
        assertThatThrownBy(
                        () ->
                                oneBased.commitChanges(
                                        SchemaChange.removeOption(
                                                CoreOptions.FIELD_ID_ONE_BASED.key())))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());
        // re-stating the current value is a no-op, not a change, and stays allowed
        TableSchema unchanged =
                manager.commitChanges(
                        SchemaChange.setOption(CoreOptions.FIELD_ID_ONE_BASED.key(), "false"));
        assertThat(topLevelIds(unchanged)).containsExactly(0, 1, 4);
    }

    @Test
    public void testShiftFieldIdSkipsSystemFieldsAndHandlesContainers() {
        RowType rowType =
                new RowType(
                        Arrays.asList(
                                new DataField(0, "a", DataTypes.INT()),
                                new DataField(1, "vec", new VectorType(4, DataTypes.FLOAT())),
                                new DataField(
                                        2,
                                        "map_row_key",
                                        DataTypes.MAP(
                                                DataTypes.ROW(
                                                        DataTypes.FIELD(3, "mk", DataTypes.INT())),
                                                DataTypes.ROW(
                                                        DataTypes.FIELD(
                                                                4, "mv", DataTypes.STRING())))),
                                SpecialFields.ROW_ID,
                                SpecialFields.SEQUENCE_NUMBER));

        RowType shifted = ShiftFieldId.shift(rowType, 1);
        assertThat(shifted.getFields())
                .extracting(DataField::id)
                .containsExactly(
                        1, 2, 3, SpecialFields.ROW_ID.id(), SpecialFields.SEQUENCE_NUMBER.id());
        MapType shiftedMap = (MapType) shifted.getFields().get(2).type();
        assertThat(((RowType) shiftedMap.getKeyType()).getFields())
                .extracting(DataField::id)
                .containsExactly(4);
        assertThat(((RowType) shiftedMap.getValueType()).getFields())
                .extracting(DataField::id)
                .containsExactly(5);

        // Shifting into the system field ID range must fail fast.
        RowType nearSystemBoundary =
                new RowType(
                        Arrays.asList(
                                new DataField(0, "a", DataTypes.INT()),
                                new DataField(
                                        SpecialFields.SYSTEM_FIELD_ID_START - 1,
                                        "b",
                                        DataTypes.INT())));
        assertThatThrownBy(() -> ShiftFieldId.shift(nearSystemBoundary, 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("system field id range");
    }

    @Test
    public void testTableSchemaCreateHydrationDoesNotMutatePersistedFieldIds() {
        // Hydrating a persisted Schema (e.g. RESTCatalog.toTableMetadata or ObjectTable) via
        // TableSchema.create must preserve the exact field IDs rather than silently shifting them.
        Schema rawZeroBasedWithOption =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "true")
                        .build();
        TableSchema hydrated = TableSchema.create(0, rawZeroBasedWithOption);
        assertThat(hydrated.fields()).extracting(DataField::id).containsExactly(0, 1);

        // Creating a new table schema via SchemaManager.applyFieldIdOneBased shifts 0-based IDs
        // to 1-based.
        TableSchema created =
                TableSchema.create(0, SchemaManager.applyFieldIdOneBased(rawZeroBasedWithOption));
        assertThat(created.fields()).extracting(DataField::id).containsExactly(1, 2);
    }

    @Test
    public void testEmptyTableRoundTripsThroughTableSchemaCreate() throws Exception {
        SchemaManager manager = newSchemaManager("empty_rt");
        TableSchema created =
                manager.createTable(
                        Schema.newBuilder()
                                .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "true")
                                .build());
        assertThat(created.highestFieldId()).isEqualTo(0);

        // Simulates RESTCatalog.toTableMetadata rebuilding TableSchema from GetTableResponse.
        TableSchema roundTripped = TableSchema.create(created.id(), created.toSchema());
        assertThat(roundTripped.highestFieldId()).isEqualTo(0);
    }

    @Test
    public void testFormatTableRejectsInvalidFieldIdOneBasedOption() {
        Schema invalidFormatTable =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .option(CoreOptions.TYPE.key(), TableType.FORMAT_TABLE.toString())
                        .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "yes")
                        .build();
        assertThatThrownBy(() -> CatalogUtils.validateCreateTable(invalidFormatTable, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());
    }

    @Test
    public void testCheckAlterAndResetOptionNoOpsAndDynamicRemoval() throws Exception {
        // Direct checkAlterTableOption / checkResetTableOption allow semantic no-ops and reject
        // toggles.
        SchemaManager.checkAlterTableOption(
                Collections.emptyMap(), CoreOptions.FIELD_ID_ONE_BASED.key(), null, "false");
        SchemaManager.checkAlterTableOption(
                Collections.singletonMap(CoreOptions.FIELD_ID_ONE_BASED.key(), "TRUE"),
                CoreOptions.FIELD_ID_ONE_BASED.key(),
                "TRUE",
                "true");
        assertThatThrownBy(
                        () ->
                                SchemaManager.checkAlterTableOption(
                                        Collections.emptyMap(),
                                        CoreOptions.FIELD_ID_ONE_BASED.key(),
                                        null,
                                        "true"))
                .isInstanceOf(UnsupportedOperationException.class);
        SchemaManager.checkResetTableOption(
                Collections.emptyMap(), CoreOptions.FIELD_ID_ONE_BASED.key());
        SchemaManager.checkResetTableOption(
                Collections.singletonMap(CoreOptions.FIELD_ID_ONE_BASED.key(), "false"),
                CoreOptions.FIELD_ID_ONE_BASED.key());
        assertThatThrownBy(
                        () ->
                                SchemaManager.checkResetTableOption(
                                        Collections.singletonMap(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "true"),
                                        CoreOptions.FIELD_ID_ONE_BASED.key()))
                .isInstanceOf(UnsupportedOperationException.class);

        // FileStoreTable.copy with null removal and RESET on an explicit 'false' table after
        // snapshots both succeed and remove the key.
        Path explicitFalsePath = new Path(tempDir.toString(), "explicit_false");
        SchemaManager sm = new FileSystemSchemaManager(LocalFileIO.create(), explicitFalsePath);
        sm.createTable(
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "false")
                        .build());
        writeOneRow(explicitFalsePath, GenericRow.of(1));

        FileStoreTable table =
                FileStoreTableFactory.create(LocalFileIO.create(), explicitFalsePath);
        assertThat(
                        table.copy(
                                        Collections.singletonMap(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), null))
                                .schema()
                                .options())
                .doesNotContainKey(CoreOptions.FIELD_ID_ONE_BASED.key());

        TableSchema afterReset =
                sm.commitChanges(SchemaChange.removeOption(CoreOptions.FIELD_ID_ONE_BASED.key()));
        assertThat(afterReset.options()).doesNotContainKey(CoreOptions.FIELD_ID_ONE_BASED.key());
    }

    @Test
    public void testValidationRejectsInvalidFieldIdsAndOptionValues() throws Exception {
        SchemaManager manager = newSchemaManager("invalid");

        Schema invalidOption =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "yes")
                        .build();
        assertThatThrownBy(() -> manager.createTable(invalidOption))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());

        Schema negativeWithZero =
                new Schema(
                        Arrays.asList(
                                new DataField(-1, "a", DataTypes.INT()),
                                new DataField(0, "b", DataTypes.INT())),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.singletonMap(CoreOptions.FIELD_ID_ONE_BASED.key(), "true"),
                        null);
        assertThatThrownBy(() -> manager.createTable(negativeWithZero))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("at least 1");

        TableSchema directZeroField =
                new TableSchema(
                        0,
                        Collections.singletonList(new DataField(0, "a", DataTypes.INT())),
                        0,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.singletonMap(CoreOptions.FIELD_ID_ONE_BASED.key(), "true"),
                        null);
        assertThatThrownBy(() -> SchemaValidation.validateTableSchema(directZeroField))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("at least 1");

        TableSchema directNegativeHighest =
                new TableSchema(
                        0,
                        Collections.emptyList(),
                        -1,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.singletonMap(CoreOptions.FIELD_ID_ONE_BASED.key(), "true"),
                        null);
        assertThatThrownBy(() -> SchemaValidation.validateTableSchema(directNegativeHighest))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("highestFieldId");
    }

    @Test
    public void testImmutabilityAndNoOpRestatementBeforeAndAfterSnapshots() throws Exception {
        // 1. Default (0-based) table
        Path defaultPath = new Path(tempDir.toString(), "immutable_default");
        SchemaManager defaultSm = new FileSystemSchemaManager(LocalFileIO.create(), defaultPath);
        defaultSm.createTable(
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("v", DataTypes.STRING())
                        .build());

        verifyDefaultTableAlterRules(defaultSm);
        writeOneRow(defaultPath, GenericRow.of(1, BinaryString.fromString("a")));
        verifyDefaultTableAlterRules(defaultSm);

        // Dynamic option copy on default table
        FileStoreTable defaultTable =
                FileStoreTableFactory.create(LocalFileIO.create(), defaultPath);
        assertThat(
                        defaultTable
                                .copy(
                                        Collections.singletonMap(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "false"))
                                .schema()
                                .options())
                .doesNotContainKey(CoreOptions.FIELD_ID_ONE_BASED.key());
        assertThatThrownBy(
                        () ->
                                defaultTable.copy(
                                        Collections.singletonMap(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "true")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());
        assertThatThrownBy(
                        () ->
                                defaultTable.copy(
                                        Collections.singletonMap(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "yes")))
                .isInstanceOf(IllegalArgumentException.class);

        // 2. One-based table (using uppercase 'TRUE' to test case normalization)
        Path oneBasedPath = new Path(tempDir.toString(), "immutable_one_based");
        SchemaManager oneBasedSm = new FileSystemSchemaManager(LocalFileIO.create(), oneBasedPath);
        oneBasedSm.createTable(
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("v", DataTypes.STRING())
                        .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "TRUE")
                        .build());

        verifyOneBasedTableAlterRules(oneBasedSm);
        writeOneRow(oneBasedPath, GenericRow.of(1, BinaryString.fromString("a")));
        verifyOneBasedTableAlterRules(oneBasedSm);

        FileStoreTable oneBasedTable =
                FileStoreTableFactory.create(LocalFileIO.create(), oneBasedPath);
        assertThat(
                        oneBasedTable
                                .copy(
                                        Collections.singletonMap(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "true"))
                                .coreOptions()
                                .fieldIdOneBased())
                .isTrue();
        assertThatThrownBy(
                        () ->
                                oneBasedTable.copy(
                                        Collections.singletonMap(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "false")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());
        assertThatThrownBy(
                        () ->
                                oneBasedTable.copy(
                                        Collections.singletonMap(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), null)))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());
    }

    private void verifyDefaultTableAlterRules(SchemaManager sm) throws Exception {
        java.util.Map<String, String> optionsBefore = sm.latest().get().options();

        assertThatThrownBy(
                        () ->
                                sm.commitChanges(
                                        SchemaChange.setOption(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "true")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());

        assertThatThrownBy(
                        () ->
                                sm.commitChanges(
                                        SchemaChange.setOption(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "yes")))
                .isInstanceOf(IllegalArgumentException.class);

        TableSchema afterSetFalse =
                sm.commitChanges(
                        SchemaChange.setOption(CoreOptions.FIELD_ID_ONE_BASED.key(), "false"));
        assertThat(afterSetFalse.options()).isEqualTo(optionsBefore);

        TableSchema afterReset =
                sm.commitChanges(SchemaChange.removeOption(CoreOptions.FIELD_ID_ONE_BASED.key()));
        assertThat(afterReset.options()).isEqualTo(optionsBefore);
    }

    private void verifyOneBasedTableAlterRules(SchemaManager sm) throws Exception {
        java.util.Map<String, String> optionsBefore = sm.latest().get().options();

        assertThatThrownBy(
                        () ->
                                sm.commitChanges(
                                        SchemaChange.setOption(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "false")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());

        assertThatThrownBy(
                        () ->
                                sm.commitChanges(
                                        SchemaChange.removeOption(
                                                CoreOptions.FIELD_ID_ONE_BASED.key())))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());

        assertThatThrownBy(
                        () ->
                                sm.commitChanges(
                                        SchemaChange.setOption(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "1")))
                .isInstanceOf(IllegalArgumentException.class);

        TableSchema afterSetTrue =
                sm.commitChanges(
                        SchemaChange.setOption(CoreOptions.FIELD_ID_ONE_BASED.key(), "true"));
        assertThat(afterSetTrue.options()).isEqualTo(optionsBefore);
    }

    @Test
    public void testCatalogDefaultAndReplaceTable() throws Exception {
        Options catalogOptions = new Options();
        catalogOptions.set(CatalogOptions.WAREHOUSE, new Path(tempDir.toString(), "wh").toString());
        catalogOptions.setString("table-default." + CoreOptions.FIELD_ID_ONE_BASED.key(), "true");

        try (Catalog catalog =
                CatalogFactory.createCatalog(CatalogContext.create(catalogOptions))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t_one_based");
            catalog.createTable(
                    id,
                    Schema.newBuilder()
                            .column("pt", DataTypes.STRING())
                            .column("k", DataTypes.INT())
                            .partitionKeys("pt")
                            .build(),
                    false);

            FileStoreTable table = (FileStoreTable) catalog.getTable(id);
            assertThat(table.schema().fields()).extracting(DataField::id).containsExactly(1, 2);

            writeOneRow(
                    table.location(), GenericRow.of(BinaryString.fromString("2026-01-01"), 100));

            // Replacing with a new schema that explicitly disables field-id.one-based must fail
            // BEFORE truncating existing data.
            Schema zeroBasedReplacement =
                    Schema.newBuilder()
                            .column("pt", DataTypes.STRING())
                            .column("k", DataTypes.INT())
                            .partitionKeys("pt")
                            .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "false")
                            .build();
            assertThatThrownBy(() -> catalog.replaceTable(id, zeroBasedReplacement, false))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());
            assertThat(readAllRows((FileStoreTable) catalog.getTable(id))).hasSize(1);

            // Replacing with a compatible 1-based schema succeeds and produces 1-based IDs.
            Schema oneBasedReplacement =
                    Schema.newBuilder()
                            .column("pt", DataTypes.STRING())
                            .column("v", DataTypes.STRING())
                            .column("extra", DataTypes.BIGINT())
                            .partitionKeys("pt")
                            .build();
            catalog.replaceTable(id, oneBasedReplacement, false);
            FileStoreTable replaced = (FileStoreTable) catalog.getTable(id);
            assertThat(replaced.schema().id()).isEqualTo(1L);
            assertThat(replaced.schema().fields())
                    .extracting(DataField::id)
                    .containsExactly(1, 2, 3);
            assertThat(readAllRows(replaced)).isEmpty();
        }

        // Also test replacing a 0-based table with a 1-based schema is rejected before truncation.
        Options defaultCatalogOptions = new Options();
        defaultCatalogOptions.set(
                CatalogOptions.WAREHOUSE, new Path(tempDir.toString(), "wh_default").toString());
        try (Catalog catalog =
                CatalogFactory.createCatalog(CatalogContext.create(defaultCatalogOptions))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t_zero_based");
            catalog.createTable(
                    id, Schema.newBuilder().column("k", DataTypes.INT()).build(), false);
            FileStoreTable table = (FileStoreTable) catalog.getTable(id);
            writeOneRow(table.location(), GenericRow.of(42));

            Schema oneBasedReplacement =
                    Schema.newBuilder()
                            .column("k", DataTypes.INT())
                            .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "true")
                            .build();
            assertThatThrownBy(() -> catalog.replaceTable(id, oneBasedReplacement, false))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());
            assertThat(readAllRows((FileStoreTable) catalog.getTable(id))).hasSize(1);
        }
    }

    private void writeOneRow(Path tablePath, InternalRow row) throws Exception {
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(row);
            commit.commit(write.prepareCommit());
        }
    }

    private List<String> readAllRows(FileStoreTable table) throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder();
        List<String> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(r -> rows.add(r.toString()));
        }
        return rows;
    }

    private static List<Integer> topLevelIds(TableSchema schema) {
        return schema.fields().stream().map(DataField::id).collect(Collectors.toList());
    }
}
