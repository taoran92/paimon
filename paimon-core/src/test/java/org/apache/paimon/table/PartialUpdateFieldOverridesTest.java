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

package org.apache.paimon.table;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.utils.InstantiationUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for explicit partial-update field options when a table changes schemas. */
public class PartialUpdateFieldOverridesTest extends TableTestBase {

    private static final String AMOUNT = "fields.amount.aggregate-function";
    private static final String TAX = "fields.tax.aggregate-function";
    private static final String GROUP = "fields.ts.sequence-group";
    private static final String SEQUENCE = CoreOptions.SEQUENCE_FIELD.key();
    private static final String SNAPSHOT = CoreOptions.SCAN_SNAPSHOT_ID.key();

    @Test
    public void testRefreshAfterNameSwap() throws Exception {
        FileStoreTable table = createTable();
        write(table, GenericRow.of(1, 100, 7, 9));
        write(table, GenericRow.of(1, 101, 5, 1));
        FileStoreTable copy = table.copy(Collections.singletonMap(AMOUNT, "min"));

        swapNames();
        FileStoreTable latest = getTableDefault();
        FileStoreTable direct = latest.copy(Collections.singletonMap(TAX, "min"));
        FileStoreTable refreshed = copy.copyWithLatestSchema();

        assertThat(refreshed.schema().fieldNames()).containsExactly("id", "ts", "tax", "amount");
        assertThat(readDirectly(latest)).containsExactly(GenericRow.of(1, 101, 7, 9));
        List<InternalRow> expected = readDirectly(direct);
        assertThat(expected).containsExactly(GenericRow.of(1, 101, 5, 9));
        assertThat(readDirectly(refreshed)).containsExactlyElementsOf(expected);
        assertThat(copy.options()).containsEntry(AMOUNT, "min").containsEntry(TAX, "max");
        assertThat(latest.options()).containsEntry(AMOUNT, "max").containsEntry(TAX, "max");
    }

    @Test
    public void testRefreshAfterAggregateChangeWithoutRename() throws Exception {
        FileStoreTable table = createTable();
        // Keep the latest value distinct from the minimum, maximum and sum.
        write(table, GenericRow.of(1, 100, 7, 9));
        write(table, GenericRow.of(1, 101, 3, 2));
        write(table, GenericRow.of(1, 102, 5, 1));
        FileStoreTable max = table.copy(Collections.singletonMap(AMOUNT, "max"));
        FileStoreTable min = table.copy(Collections.singletonMap(AMOUNT, "min"));
        FileStoreTable removed = max.copy(Collections.singletonMap(AMOUNT, null));

        catalog.alterTable(identifier(), SchemaChange.setOption(AMOUNT, "sum"), false);

        List<InternalRow> latest = readDirectly(getTableDefault());
        assertThat(latest).containsExactly(GenericRow.of(1, 102, 15, 9));
        assertThat(readDirectly(table.copyWithLatestSchema())).containsExactlyElementsOf(latest);
        assertThat(readDirectly(max.copyWithLatestSchema()))
                .containsExactly(GenericRow.of(1, 102, 7, 9));
        assertThat(readDirectly(min.copyWithLatestSchema()))
                .containsExactly(GenericRow.of(1, 102, 3, 9));
        assertThat(readDirectly(removed.copyWithLatestSchema()))
                .containsExactly(GenericRow.of(1, 102, 5, 9));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testHistoricalGroupAfterRefresh(boolean swap) throws Exception {
        catalog.createTable(identifier(), tableBuilder().option(GROUP, "amount").build(), false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, 100, 7, 9));
        write(table, GenericRow.of(1, 90, 5, 1));
        table.createTag("before", 2);
        FileStoreTable sum = table.copy(Collections.singletonMap(AMOUNT, "sum"));

        if (swap) {
            swapNames();
        } else {
            catalog.alterTable(identifier(), SchemaChange.renameColumn("amount", "total"), false);
        }
        write(getTableDefault(), GenericRow.of(2, 120, 4, 8));

        // Only amount was protected from the out-of-order update in snapshot 2.
        FileStoreTable refreshed = table.copyWithLatestSchema();
        Map<String, String> scan = Collections.singletonMap(SNAPSHOT, "2");
        FileStoreTable historical = refreshed.copy(scan);
        assertThat(read(historical)).containsExactly(GenericRow.of(1, 100, 7, 1));
        assertThat(historical.options()).containsEntry(GROUP, "amount");
        assertThat(refreshed.options()).containsEntry(GROUP, swap ? "tax" : "total");

        FileStoreTable tagged =
                InstantiationUtil.clone(sum.copyWithLatestSchema())
                        .copy(Collections.singletonMap(CoreOptions.SCAN_TAG_NAME.key(), "before"));
        assertThat(read(tagged)).containsExactly(GenericRow.of(1, 100, 12, 1));
    }

    @Test
    public void testHistoricalGroupsAfterMovingProtectedField() throws Exception {
        String revGroup = "fields.rev.sequence-group";
        catalog.createTable(
                identifier(),
                tableBuilder()
                        .column("rev", DataTypes.INT())
                        .column("discount", DataTypes.INT())
                        .option(GROUP, "amount")
                        .option(revGroup, "tax,discount")
                        .build(),
                false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, 100, 7, 9, 100, 8));
        write(table, GenericRow.of(1, 90, 5, 1, 90, 2));

        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.addColumn("fee", DataTypes.INT()),
                        SchemaChange.setOption(GROUP, "amount,tax,fee"),
                        SchemaChange.setOption(revGroup, "discount")),
                false);

        // Both schemas protect tax from the late update, but under different ordering fields.
        FileStoreTable refreshed = table.copyWithLatestSchema();
        FileStoreTable historical = refreshed.copy(Collections.singletonMap(SNAPSHOT, "2"));
        assertThat(read(historical)).containsExactly(GenericRow.of(1, 100, 7, 9, 100, 8));
        assertThat(historical.options())
                .containsEntry(GROUP, "amount")
                .containsEntry(revGroup, "tax,discount");
        assertThat(refreshed.options())
                .containsEntry(GROUP, "amount,tax,fee")
                .containsEntry(revGroup, "discount");
    }

    @Test
    public void testHistoricalSequenceSortOrderAfterRefresh() throws Exception {
        String sortOrder = CoreOptions.SEQUENCE_FIELD_SORT_ORDER.key();
        catalog.createTable(
                identifier(),
                tableBuilder().option(SEQUENCE, "ts").option(sortOrder, "descending").build(),
                false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, 101, 5, 1));
        write(table, GenericRow.of(1, 100, 7, 9));
        table.createTag("before", 2);

        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.addColumn("revision", DataTypes.INT()),
                        SchemaChange.setOption(SEQUENCE, "revision"),
                        SchemaChange.removeOption(sortOrder)),
                false);

        FileStoreTable refreshed = table.copyWithLatestSchema();
        FileStoreTable snapshot = refreshed.copy(Collections.singletonMap(SNAPSHOT, "2"));
        FileStoreTable tagged =
                refreshed.copy(Collections.singletonMap(CoreOptions.SCAN_TAG_NAME.key(), "before"));
        assertThat(readDirectly(snapshot)).containsExactly(GenericRow.of(1, 100, 7, 9));
        assertThat(readDirectly(tagged)).containsExactly(GenericRow.of(1, 100, 7, 9));
        assertThat(snapshot.options())
                .containsEntry(SEQUENCE, "ts")
                .containsEntry(sortOrder, "descending");
        assertThat(refreshed.options())
                .containsEntry(SEQUENCE, "revision")
                .doesNotContainKey(sortOrder);
    }

    @Test
    public void testHistoricalGroupAfterAddingOrderingField() throws Exception {
        String revGroup = "fields.rev.sequence-group";
        String composite = "fields.ts,offset.sequence-group";
        catalog.createTable(
                identifier(),
                tableBuilder()
                        .column("rev", DataTypes.INT())
                        .option(GROUP, "amount")
                        .option(GROUP + ".sort-order", "descending")
                        .option(revGroup, "tax")
                        .build(),
                false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, 90, 7, 9, 100));
        write(table, GenericRow.of(1, 100, 5, 1, 90));
        table.createTag("before", 2);
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.addColumn("offset", DataTypes.INT()),
                        SchemaChange.removeOption(GROUP),
                        SchemaChange.removeOption(GROUP + ".sort-order"),
                        SchemaChange.setOption(composite, "amount"),
                        SchemaChange.setOption(composite + ".sort-order", "descending"),
                        SchemaChange.setOption(revGroup + ".sort-order", "descending")),
                false);

        // Restore the original ordering key, keeping the independent group's current direction.
        FileStoreTable historical =
                table.copyWithLatestSchema()
                        .copy(Collections.singletonMap(CoreOptions.SCAN_TAG_NAME.key(), "before"));
        assertThat(read(historical)).containsExactly(GenericRow.of(1, 90, 7, 1, 90));
        assertThat(historical.options())
                .containsEntry(GROUP, "amount")
                .containsEntry(GROUP + ".sort-order", "descending")
                .doesNotContainKeys(composite, composite + ".sort-order");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testRefreshPreservesDefaultAggregateOfDroppedColumn(boolean useDefaultForAmount)
            throws Exception {
        String defaultAgg = CoreOptions.FIELDS_DEFAULT_AGG_FUNC.key();
        catalog.createTable(
                identifier(),
                tableBuilder()
                        .option(GROUP, "amount,tax")
                        .option(AMOUNT, "max")
                        .option(defaultAgg, "sum")
                        .build(),
                false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, 100, 7, 9));
        write(table, GenericRow.of(1, 101, 5, 1));
        table.createTag("before", 2);
        compact(table, BinaryRow.EMPTY_ROW, 0);

        List<SchemaChange> changes = new ArrayList<>();
        changes.add(SchemaChange.setOption(GROUP, "amount"));
        changes.add(SchemaChange.dropColumn("tax"));
        if (useDefaultForAmount) {
            // MAX still applies to amount after removing its redundant field option.
            changes.add(SchemaChange.setOption(defaultAgg, "max"));
            changes.add(SchemaChange.removeOption(AMOUNT));
        } else {
            changes.add(SchemaChange.removeOption(defaultAgg));
        }
        catalog.alterTable(identifier(), changes, false);

        FileStoreTable refreshed = table.copyWithLatestSchema();
        assertThat(refreshed.options())
                .containsEntry(useDefaultForAmount ? defaultAgg : AMOUNT, "max")
                .doesNotContainKey(useDefaultForAmount ? AMOUNT : defaultAgg);
        assertThat(readDirectly(refreshed)).containsExactly(GenericRow.of(1, 101, 7));

        // Snapshot 2 still needs SUM to merge the two files. Snapshot 3 stores the compacted sum.
        FileStoreTable snapshot = refreshed.copy(Collections.singletonMap(SNAPSHOT, "2"));
        FileStoreTable tagged =
                refreshed.copy(Collections.singletonMap(CoreOptions.SCAN_TAG_NAME.key(), "before"));
        FileStoreTable compacted = refreshed.copy(Collections.singletonMap(SNAPSHOT, "3"));
        GenericRow expected = GenericRow.of(1, 101, 7, 10);
        assertThat(readDirectly(snapshot)).containsExactly(expected);
        assertThat(readDirectly(tagged)).containsExactly(expected);
        assertThat(readDirectly(compacted)).containsExactly(expected);
        assertThat(readDirectly(snapshot.copy(Collections.singletonMap(defaultAgg, "max"))))
                .containsExactly(GenericRow.of(1, 101, 7, 9));

        // A default supplied for the snapshot only applies to tax, which inherited it.
        Map<String, String> scan = new HashMap<>();
        scan.put(SNAPSHOT, "2");
        scan.put(defaultAgg, "min");
        assertThat(readDirectly(refreshed.copy(scan))).containsExactly(GenericRow.of(1, 101, 7, 1));
        assertThat(readDirectly(snapshot.copy(Collections.singletonMap(defaultAgg, "min"))))
                .containsExactly(GenericRow.of(1, 101, 7, 1));
    }

    @Test
    public void testHistoricalDefaultAfterRemovingBothAggregates() throws Exception {
        String defaultAgg = CoreOptions.FIELDS_DEFAULT_AGG_FUNC.key();
        catalog.createTable(
                identifier(),
                tableBuilder()
                        .option(GROUP, "amount,tax")
                        .option(AMOUNT, "min")
                        .option(defaultAgg, "sum")
                        .build(),
                false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, 100, 7, 9));
        write(table, GenericRow.of(1, 101, 5, 1));
        table.createTag("before", 2);
        compact(table, BinaryRow.EMPTY_ROW, 0);

        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.setOption(GROUP, "amount"),
                        SchemaChange.dropColumn("tax"),
                        SchemaChange.removeOption(defaultAgg),
                        SchemaChange.removeOption(AMOUNT)),
                false);

        FileStoreTable refreshed = table.copyWithLatestSchema();
        assertThat(refreshed.options()).doesNotContainKeys(defaultAgg, AMOUNT);
        // Only tax inherited SUM. The two original files must agree with the compacted file.
        FileStoreTable snapshot = refreshed.copy(Collections.singletonMap(SNAPSHOT, "2"));
        FileStoreTable tagged =
                refreshed.copy(Collections.singletonMap(CoreOptions.SCAN_TAG_NAME.key(), "before"));
        FileStoreTable compacted = refreshed.copy(Collections.singletonMap(SNAPSHOT, "3"));
        GenericRow expected = GenericRow.of(1, 101, 5, 10);
        assertThat(readDirectly(snapshot)).containsExactly(expected);
        assertThat(readDirectly(tagged)).containsExactly(expected);
        assertThat(readDirectly(compacted)).containsExactly(expected);
    }

    @Test
    public void testRefreshKeepsCurrentAggregateOnUnchangedColumn() throws Exception {
        catalog.createTable(
                identifier(), tableBuilder().option(GROUP, "amount,tax").build(), false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, 100, 7, 9));
        write(table, GenericRow.of(1, 101, 5, 1));
        catalog.alterTable(identifier(), SchemaChange.renameColumn("amount", "total"), false);
        catalog.alterTable(identifier(), SchemaChange.setOption(TAX, "max"), false);

        // Only the group needs its historical names. The binding of tax did not change.
        FileStoreTable historical =
                table.copyWithLatestSchema().copy(Collections.singletonMap(SNAPSHOT, "2"));
        assertThat(read(historical)).containsExactly(GenericRow.of(1, 101, 5, 9));
    }

    @Test
    public void testCompactionAfterNameSwap() throws Exception {
        FileStoreTable table = createTable();
        Map<String, String> writeOnly = Collections.singletonMap("write-only", "true");
        FileStoreTable writer = table.copy(writeOnly);
        write(writer, GenericRow.of(1, 100, 7, 9));
        write(writer, GenericRow.of(1, 101, 5, 1));
        FileStoreTable compactor = table.copy(Collections.singletonMap(AMOUNT, "min"));

        swapNames();
        FileStoreTable latest = getTableDefault();
        // A file with the new schema triggers a refresh in streaming compaction.
        write(latest.copy(writeOnly), GenericRow.of(2, 102, 4, 8));
        FileStoreTable direct = latest.copy(Collections.singletonMap(TAX, "min"));
        List<InternalRow> expected = read(direct);
        assertThat(expected)
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 101, 5, 9), GenericRow.of(2, 102, 4, 8));

        compact(compactor.copyWithLatestSchema(), BinaryRow.EMPTY_ROW, 0);
        FileStoreTable reopened = getTableDefault();
        assertThat(reopened.latestSnapshot().get().commitKind())
                .isEqualTo(Snapshot.CommitKind.COMPACT);
        assertThat(reopened.options()).containsEntry(AMOUNT, "max").containsEntry(TAX, "max");
        assertThat(read(reopened)).containsExactlyInAnyOrderElementsOf(expected);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDeleteGroupFollowsOrderingColumn(boolean swap) throws Exception {
        String deleteGroup = CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP.key();
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("ts", DataTypes.INT())
                        .column("rev", DataTypes.INT())
                        .column("amount", DataTypes.INT())
                        .column("tax", DataTypes.INT())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("merge-engine", "partial-update")
                        .option(GROUP, "amount")
                        .option("fields.rev.sequence-group", "tax")
                        .option(deleteGroup, "ts")
                        .build(),
                false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, 10, 10, 2, 3));
        write(table, GenericRow.ofKind(RowKind.DELETE, 1, 20, null, 2, null));
        Map<String, String> overrides = Collections.singletonMap(TAX, "max");
        FileStoreTable copy = table.copy(overrides);
        assertThat(read(copy)).isEmpty();

        catalog.alterTable(identifier(), SchemaChange.renameColumn("ts", "event_time"), false);
        if (swap) {
            catalog.alterTable(identifier(), SchemaChange.renameColumn("rev", "ts"), false);
            catalog.alterTable(identifier(), SchemaChange.renameColumn("event_time", "rev"), false);
        }
        FileStoreTable refreshed = copy.copyWithLatestSchema();
        assertThat(read(getTableDefault().copy(overrides))).isEmpty();
        assertThat(read(refreshed)).isEmpty();
        assertThat(refreshed.options()).containsEntry(deleteGroup, swap ? "rev" : "event_time");

        Map<String, String> scan = Collections.singletonMap(SNAPSHOT, "2");
        assertThat(read(table.copyWithLatestSchema().copy(scan))).isEmpty();
        FileStoreTable historical = refreshed.copy(scan);
        assertThat(read(historical)).isEmpty();
        assertThat(historical.options()).containsEntry(deleteGroup, "ts");
    }

    @Test
    public void testLaterOverrideWinsWhenOldNameResolves() throws Exception {
        FileStoreTable table = createTable();
        write(table, GenericRow.of(1, 100, 7, 9));
        write(table, GenericRow.of(1, 101, 5, 1));
        catalog.alterTable(identifier(), SchemaChange.renameColumn("amount", "total"), false);
        FileStoreTable current = getTableDefault();
        Map<String, String> remove = Collections.singletonMap(AMOUNT, null);
        Map<String, String> sum =
                Collections.singletonMap("fields.total.aggregate-function", "sum");
        Map<String, String> scan = new HashMap<>();
        scan.put(SNAPSHOT, "2");
        scan.put(GROUP, "amount,tax");

        FileStoreTable copy = current.copy(remove).copy(sum);
        assertThat(read(InstantiationUtil.clone(copy).copy(scan)))
                .containsExactly(GenericRow.of(1, 101, 12, 9));
        assertThat(read(current.copy(sum).copy(remove).copy(scan)))
                .containsExactly(GenericRow.of(1, 101, 5, 9));
    }

    @Test
    public void testPendingRemovalCannotBindToALaterColumn() throws Exception {
        FileStoreTable table = createTable();
        String fee = "fields.fee.aggregate-function";
        FileStoreTable copy = table.copy(Collections.singletonMap(fee, null));
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.addColumn("fee", DataTypes.INT()),
                        SchemaChange.setOption(GROUP, "amount,tax,fee"),
                        SchemaChange.setOption(fee, "max")),
                false);
        FileStoreTable latest = getTableDefault();
        write(latest, GenericRow.of(1, 100, 7, 9, 7));
        write(latest, GenericRow.of(1, 101, 5, 1, 5));
        FileStoreTable refreshed = copy.copyWithLatestSchema();
        assertThat(refreshed.options()).containsEntry(fee, "max");

        // Snapshot 2 is historical now, but fee was added after the removal.
        catalog.alterTable(identifier(), SchemaChange.addColumn("extra", DataTypes.INT()), false);
        Map<String, String> scan = Collections.singletonMap(SNAPSHOT, "2");
        FileStoreTable historical =
                InstantiationUtil.clone(refreshed.copyWithLatestSchema()).copy(scan);
        assertThat(read(getTableDefault().copy(scan)))
                .containsExactly(GenericRow.of(1, 101, 7, 9, 7));
        assertThat(read(historical)).containsExactly(GenericRow.of(1, 101, 7, 9, 7));
    }

    @Test
    public void testRemovingMissingGroupDoesNotRemoveAnotherKey() throws Exception {
        FileStoreTable table = createOrderingTable();
        write(table, GenericRow.of(1, 100, 1, 1, 7, 9));
        write(table, GenericRow.of(1, 90, 1, 1, 5, 1));
        FileStoreTable copy =
                table.copy(Collections.singletonMap(GROUP, "amount"))
                        .copy(Collections.singletonMap("fields.ts,.sequence-group", null));
        assertThat(read(copy)).containsExactly(GenericRow.of(1, 100, 1, 1, 7, 1));
        assertThat(read(copy.copyWithLatestSchema())).containsExactlyElementsOf(read(copy));
    }

    @Test
    public void testRefreshPreservesUnmatchedSortOrderValidation() throws Exception {
        FileStoreTable copy =
                createTable()
                        .copy(
                                Collections.singletonMap(
                                        "fields.ts,.sequence-group.sort-order", "descending"));
        assertThatThrownBy(copy::store).hasMessageContaining("without defining");
        assertThatThrownBy(copy.copyWithLatestSchema()::store)
                .hasMessageContaining("without defining");
    }

    @Test
    public void testSameValueAndRemovalSurviveCopies() throws Exception {
        FileStoreTable table = createTable();
        FileStoreTable explicit = table.copy(Collections.singletonMap(AMOUNT, "max"));
        FileStoreTable removed = explicit.copy(Collections.singletonMap(AMOUNT, null));
        swapNames();
        catalog.alterTable(identifier(), SchemaChange.setOption(TAX, "sum"), false);

        assertThat(table.copyWithLatestSchema().options()).containsEntry(TAX, "sum");
        assertThat(explicit.copyWithLatestSchema().options()).containsEntry(TAX, "max");
        FileStoreTable refreshed = InstantiationUtil.clone(removed).copyWithLatestSchema();
        assertThat(refreshed.options()).doesNotContainKey(TAX).containsEntry(AMOUNT, "max");
        FileStoreTable reset =
                refreshed.copyWithoutTimeTravel(Collections.singletonMap(TAX, "min"));
        assertThat(InstantiationUtil.clone(reset).copyWithLatestSchema().options())
                .containsEntry(TAX, "min");
        assertThat(refreshed.copyWithLatestSchema().options()).doesNotContainKey(TAX);
        assertThat(getTableDefault().options()).containsEntry(TAX, "sum");
    }

    @Test
    public void testNewOptionsBindToTheSelectedSchema() throws Exception {
        FileStoreTable original = createTable();
        write(original, GenericRow.of(1, 100, 7, 9));
        write(original, GenericRow.of(1, 101, 5, 1));
        swapNames();
        FileStoreTable current = getTableDefault().copy(Collections.singletonMap(AMOUNT, "min"));

        // "amount" is ID 3 on current, but ID 2 in snapshot 2. Keep both operations.
        Map<String, String> scan = new HashMap<>();
        scan.put(SNAPSHOT, "2");
        scan.put(AMOUNT, "sum");
        FileStoreTable historical = current.copy(scan);
        assertThat(read(historical)).containsExactly(GenericRow.of(1, 101, 12, 1));
        FileStoreTable removed = historical.copy(Collections.singletonMap(TAX, null));
        FileStoreTable latest = InstantiationUtil.clone(removed).copyWithLatestSchema();
        assertThat(latest.options()).containsEntry(TAX, "sum").doesNotContainKey(AMOUNT);
        assertThat(latest.options()).containsEntry(SNAPSHOT, "2");
        assertThat(read(current)).containsExactly(GenericRow.of(1, 101, 7, 1));
        assertThat(read(historical)).containsExactly(GenericRow.of(1, 101, 12, 1));
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"min"})
    public void testDropAndRecreateDoesNotTransferOverride(String value) throws Exception {
        FileStoreTable table = createTable();
        write(table, GenericRow.of(1, 100, 7, 9));
        FileStoreTable before = table.copy(Collections.singletonMap(AMOUNT, value));
        table.schemaManager()
                .commitChanges(
                        SchemaChange.removeOption(AMOUNT),
                        SchemaChange.setOption(GROUP, "tax"),
                        SchemaChange.dropColumn("amount"));
        table.schemaManager()
                .commitChanges(
                        SchemaChange.addColumn("amount", DataTypes.INT()),
                        SchemaChange.setOption(GROUP, "tax,amount"),
                        SchemaChange.setOption(AMOUNT, "sum"));

        FileStoreTable latest = before.copyWithLatestSchema();
        assertThat(latest.schema().nameToFieldMap().get("amount").id()).isNotEqualTo(2);
        assertThat(latest.options()).containsEntry(AMOUNT, "sum");
        FileStoreTable changed = latest.copy(Collections.singletonMap(AMOUNT, "max"));
        FileStoreTable old =
                InstantiationUtil.clone(changed).copy(Collections.singletonMap(SNAPSHOT, "1"));
        if (value == null) {
            assertThat(old.options()).doesNotContainKey(AMOUNT);
        } else {
            assertThat(old.options()).containsEntry(AMOUNT, value);
        }
        assertThat(old.copyWithLatestSchema().options()).containsEntry(AMOUNT, "max");
    }

    @Test
    public void testRuntimeOptionsBindBeforeRefresh() throws Exception {
        FileStoreTable table = createTable();
        table.coreOptions().toConfiguration().setString(AMOUNT, "sum");
        table.coreOptions()
                .toConfiguration()
                .setString("fields.amount.sum.fail-on-overflow", "true");
        swapNames();
        assertThat(InstantiationUtil.clone(table).copyWithLatestSchema().options())
                .containsEntry(TAX, "max");
        FileStoreTable refreshed = table.copyWithLatestSchema();
        assertThat(refreshed.options())
                .containsEntry(TAX, "sum")
                .containsEntry("fields.tax.sum.fail-on-overflow", "true")
                .doesNotContainKey("fields.amount.sum.fail-on-overflow");
        assertThat(InstantiationUtil.clone(refreshed).copyWithLatestSchema().options())
                .containsEntry(TAX, "sum");
    }

    @Test
    public void testRuntimeRemovalSurvivesRefresh() throws Exception {
        FileStoreTable table = createTable();
        FileStoreTable copy = table.copy(Collections.singletonMap(AMOUNT, "min"));
        copy.coreOptions().toConfiguration().remove(AMOUNT);
        swapNames();
        assertThat(copy.copyWithLatestSchema().options())
                .doesNotContainKey(TAX)
                .containsEntry(AMOUNT, "max");
        assertThat(InstantiationUtil.clone(copy).copyWithLatestSchema().options())
                .containsEntry(TAX, "min");
    }

    @Test
    public void testSameSchemaCopyDoesNotLeaveAnOverrideUnderTheOldName() throws Exception {
        FileStoreTable original = createTable();
        write(original, GenericRow.of(1, 100, 7, 9));
        swapNames();
        FileStoreTable current = getTableDefault();
        Map<String, String> options = new HashMap<>(current.options());
        options.put(AMOUNT, "min");
        FileStoreTable copied = current.copy(current.schema().copy(options));
        FileStoreTable history = copied.copy(Collections.singletonMap(SNAPSHOT, "1"));
        assertThat(history.options()).containsEntry(AMOUNT, "max").containsEntry(TAX, "min");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", ","})
    public void testCompositeFieldsKeepOrderAndDirection(String trailing) throws Exception {
        FileStoreTable table = createOrderingTable();
        String group = "fields.ts,x" + trailing + ".sequence-group";
        String renamed = "fields.event_time,rev" + trailing + ".sequence-group";
        Map<String, String> changes = new HashMap<>();
        changes.put(group, "tax,amount");
        changes.put(group + ".sort-order", "descending");
        changes.put(SEQUENCE, " x, ts,");
        changes.put(CoreOptions.SEQUENCE_FIELD_SORT_ORDER.key(), "descending");
        FileStoreTable copy = table.copy(changes);
        copy.store();
        table.schemaManager()
                .commitChanges(
                        SchemaChange.renameColumn("ts", "event_time"),
                        SchemaChange.renameColumn("x", "rev"),
                        SchemaChange.renameColumn("amount", "total"));

        FileStoreTable refreshed = copy.copyWithLatestSchema();
        assertThat(refreshed.options())
                .containsEntry(renamed, "tax,total")
                .containsEntry(renamed + ".sort-order", "descending")
                .containsEntry(SEQUENCE, "rev,event_time")
                .containsEntry(CoreOptions.SEQUENCE_FIELD_SORT_ORDER.key(), "descending")
                .doesNotContainKeys(group, group + ".sort-order");
        refreshed.store();
        changes.replaceAll((key, value) -> null);
        assertThat(copy.copy(changes).copyWithLatestSchema().options())
                .doesNotContainKeys(renamed, renamed + ".sort-order", SEQUENCE);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "fields.ts,x.sequence-group",
                "fields.ts,x.sequence-group.sort-order",
                "fields.x.sequence-group",
                "sequence.field"
            })
    public void testMissingFieldCannotShortenAList(String key) throws Exception {
        FileStoreTable table = createOrderingTable();
        Map<String, String> options = new HashMap<>();
        if (key.endsWith(".sort-order")) {
            catalog.alterTable(
                    identifier(),
                    SchemaChange.setOption("fields.ts,x.sequence-group", "amount,tax"),
                    false);
            table = getTableDefault();
            options.put(key, "descending");
        } else {
            options.put(key, key.startsWith("fields.ts,") ? "amount,tax" : "ts,tax");
        }
        FileStoreTable copy = table.copy(options);
        copy.store();
        if (key.endsWith(".sort-order")) {
            table.schemaManager()
                    .commitChanges(SchemaChange.removeOption("fields.ts,x.sequence-group"));
        }
        table.schemaManager().commitChanges(SchemaChange.dropColumn("ts"));
        assertThatThrownBy(copy::copyWithLatestSchema)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("field ID 1")
                .hasMessageContaining(key.equals(SEQUENCE) ? SEQUENCE : "sequence-group");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {"fields.ts.sequence-group", "fields.x.sequence-group", "sequence.field"})
    public void testEncodedListMustResolveToTheSameFields(String key) throws Exception {
        FileStoreTable table = createOrderingTable();
        String value = key.startsWith("fields.ts.") ? "amount" : "ts";
        FileStoreTable copy = table.copy(Collections.singletonMap(key, value));
        copy.store();
        // Splitting the new name would silently replace ID 1 with two other existing fields.
        table.schemaManager().commitChanges(SchemaChange.renameColumn("ts", "x,y"));
        assertThatThrownBy(copy::copyWithLatestSchema)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("x,y")
                .hasMessageContaining("ID 1");
    }

    @Test
    public void testUnresolvedNamesOnlyBindWhenSelectingHistory() throws Exception {
        FileStoreTable table = createTable();
        write(table, GenericRow.of(1, 100, 7, 9));
        catalog.alterTable(identifier(), SchemaChange.renameColumn("amount", "total"), false);
        FileStoreTable current = getTableDefault();
        assertThat(current.schema().fieldNames()).doesNotContain("amount");
        FileStoreTable early = current.copy(Collections.singletonMap(AMOUNT, null));
        Map<String, String> scan = Collections.singletonMap(SNAPSHOT, "1");
        assertThat(early.copy(scan).options()).doesNotContainKey(AMOUNT);
        assertThat(early.copy(scan).copyWithLatestSchema().options())
                .doesNotContainKey("fields.total.aggregate-function");

        table.schemaManager()
                .commitChanges(
                        SchemaChange.addColumn("amount", DataTypes.INT()),
                        SchemaChange.setOption(GROUP, "total,tax,amount"),
                        SchemaChange.setOption(AMOUNT, "sum"));
        assertThat(early.copyWithLatestSchema().options()).containsEntry(AMOUNT, "sum");

        FileStoreTable invalid = current.copy(Collections.singletonMap(SEQUENCE, "bogus"));
        assertThatThrownBy(invalid::store).hasMessageContaining("bogus");
        assertThatThrownBy(invalid::copyWithLatestSchema).hasMessageContaining("bogus");
        Map<String, String> badScan = new HashMap<>(scan);
        badScan.put(SEQUENCE, "bogus");
        FileStoreTable badSnapshot = table.copy(badScan);
        assertThatThrownBy(badSnapshot::store).hasMessageContaining("bogus");
    }

    @Test
    public void testOrdinaryWriterKeepsSameSchemaOptions() throws Exception {
        FileStoreTable table = createTable();
        write(table, GenericRow.of(1, 100, 7, 9));
        write(table, GenericRow.of(1, 101, 5, 1));
        Map<String, String> options = new HashMap<>(table.options());
        options.put(AMOUNT, "min");
        FileStoreTable copy =
                table.copy(table.schema().copy(options))
                        .copy(Collections.singletonMap(GROUP, "amount,tax"));
        assertThat(read(copy)).containsExactly(GenericRow.of(1, 101, 5, 9));
        compact(copy, BinaryRow.EMPTY_ROW, 0);
        assertThat(read(getTableDefault())).containsExactly(GenericRow.of(1, 101, 5, 9));
    }

    // TableTestBase.read makes another copy, which would hide the state immediately after refresh.
    private static List<InternalRow> readDirectly(FileStoreTable table) throws IOException {
        ReadBuilder builder = table.newReadBuilder();
        InternalRowSerializer serializer = new InternalRowSerializer(builder.readType());
        List<InternalRow> rows = new ArrayList<>();
        builder.newRead()
                .createReader(builder.newScan().plan())
                .forEachRemaining(row -> rows.add(serializer.copy(row)));
        return rows;
    }

    private FileStoreTable createOrderingTable() throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("ts", DataTypes.INT())
                        .column("x", DataTypes.INT())
                        .column("y", DataTypes.INT())
                        .column("amount", DataTypes.INT())
                        .column("tax", DataTypes.INT())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("merge-engine", "partial-update")
                        .build(),
                false);
        return getTableDefault();
    }

    private Schema.Builder tableBuilder() {
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("ts", DataTypes.INT())
                .column("amount", DataTypes.INT())
                .column("tax", DataTypes.INT())
                .primaryKey("id")
                .option("bucket", "1")
                .option("merge-engine", "partial-update");
    }

    private FileStoreTable createTable() throws Exception {
        Schema schema =
                tableBuilder()
                        .option(GROUP, "amount,tax")
                        .option(AMOUNT, "max")
                        .option(TAX, "max")
                        .build();
        catalog.createTable(identifier(), schema, false);
        return getTableDefault();
    }

    private void swapNames() throws Exception {
        catalog.alterTable(identifier(), SchemaChange.renameColumn("amount", "tmp"), false);
        catalog.alterTable(identifier(), SchemaChange.renameColumn("tax", "amount"), false);
        catalog.alterTable(identifier(), SchemaChange.renameColumn("tmp", "tax"), false);
    }
}
