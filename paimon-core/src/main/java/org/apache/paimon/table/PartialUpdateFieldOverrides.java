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
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.DataField;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.AbstractMap;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.paimon.CoreOptions.FIELDS_SEPARATOR;
import static org.apache.paimon.mergetree.compact.PartialUpdateMergeFunction.SEQUENCE_GROUP;
import static org.apache.paimon.mergetree.compact.PartialUpdateMergeFunction.SEQUENCE_GROUP_SORT_ORDER;
import static org.apache.paimon.mergetree.compact.PartialUpdateMergeFunction.isSequenceGroupOption;
import static org.apache.paimon.mergetree.compact.PartialUpdateMergeFunction.sequenceGroupOrderingFields;
import static org.apache.paimon.mergetree.compact.PartialUpdateMergeFunction.sequenceGroupProtectedFields;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * Tracks explicit partial-update settings and removals across table copies.
 *
 * <p>For example, if {@code amount} has ID 2, we bind {@code fields.amount.aggregate-function=min}
 * to {@code fields.2.aggregate-function=min}. If a later schema swaps the names of {@code amount}
 * and {@code tax}, the override follows ID 2 to {@code fields.tax.aggregate-function=min}.
 */
final class PartialUpdateFieldOverrides implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final String PREFIX = CoreOptions.FIELDS_PREFIX + ".";
    private static final List<String> SUFFIXES =
            Arrays.asList(
                    SEQUENCE_GROUP,
                    SEQUENCE_GROUP_SORT_ORDER,
                    CoreOptions.AGG_FUNCTION,
                    CoreOptions.IGNORE_RETRACT,
                    CoreOptions.SUM_FAIL_ON_OVERFLOW,
                    CoreOptions.PRODUCT_FAIL_ON_OVERFLOW,
                    CoreOptions.DISTINCT,
                    CoreOptions.LIST_AGG_DELIMITER,
                    CoreOptions.MERGE_MAP_TS_FIELD,
                    CoreOptions.MERGE_MAP_OVERWRITE_ON_EQUAL_TS,
                    CoreOptions.NESTED_KEY,
                    CoreOptions.NESTED_SEQUENCE_FIELD,
                    CoreOptions.NESTED_KEY_NULL_STRATEGY,
                    CoreOptions.COUNT_LIMIT);

    /** One explicit change, including the schema and copy in which it was supplied. */
    private static final class Setting implements Serializable {
        private static final long serialVersionUID = 1L;

        // A null value explicitly removes the option, even if a later schema defines it.
        @Nullable private final String value;

        // A pending name may refer to an older schema, but never to a column added later.
        private final long schemaId;

        // Preserve the original override order even when a later copy resolves the name.
        private final long order;

        private Setting(@Nullable String value, long schemaId, long order) {
            this.value = value;
            this.schemaId = schemaId;
            this.order = order;
        }
    }

    // Bound options use field IDs in both keys and field lists, e.g. fields.1.sequence-group=2,3.
    private final Map<String, Setting> byId;

    // Keep the original key and value until all referenced names can be resolved together.
    private final Map<String, Setting> pending;

    // All new overrides in this copy share one order. Schema IDs can go backwards on time travel.
    private final long order;

    private PartialUpdateFieldOverrides(@Nullable PartialUpdateFieldOverrides previous) {
        byId = previous == null ? new HashMap<>() : new HashMap<>(previous.byId);
        pending = previous == null ? new HashMap<>() : new HashMap<>(previous.pending);
        order = previous == null ? 0 : previous.order + 1;
    }

    /**
     * Binds new overrides against the schema selected by this copy. Selecting a snapshot can also
     * resolve pending names from an older schema. Reuse the previous state if no binding is needed.
     */
    @Nullable
    static PartialUpdateFieldOverrides bind(
            @Nullable PartialUpdateFieldOverrides previous,
            TableSchema target,
            Map<String, String> overrides,
            boolean selectSnapshot) {
        boolean resolvePending = selectSnapshot && previous != null && !previous.pending.isEmpty();
        if (!resolvePending
                && overrides.keySet().stream()
                        .noneMatch(PartialUpdateFieldOverrides::isFieldOption)) {
            return previous;
        }

        PartialUpdateFieldOverrides result = new PartialUpdateFieldOverrides(previous);
        Map<String, String> ids = new HashMap<>();
        for (DataField field : target.fields()) {
            ids.put(field.name(), String.valueOf(field.id()));
        }
        if (resolvePending) {
            previous.pending.forEach(
                    (key, setting) -> {
                        // Only an older schema can supply a historical name.
                        if (target.id() < setting.schemaId && !overrides.containsKey(key)) {
                            result.bind(key, setting, ids);
                        }
                    });
        }
        overrides.forEach(
                (key, value) -> {
                    if (isFieldOption(key)) {
                        result.bind(key, new Setting(value, target.id(), result.order), ids);
                    }
                });
        return result;
    }

    // Old and new names can resolve to the same ID. The last explicit change wins, even if
    // the earlier change was pending and resolves last.
    private void bind(String key, Setting setting, Map<String, String> ids) {
        Map.Entry<String, String> bound = translate(key, setting.value, ids, false);
        if (bound == null) {
            pending.put(key, setting);
            return;
        }
        pending.remove(key);
        Setting existing = byId.get(bound.getKey());
        if (existing == null || existing.order < setting.order) {
            byId.put(
                    bound.getKey(), new Setting(bound.getValue(), setting.schemaId, setting.order));
        }
    }

    /**
     * Applies overrides to the target schema's options using its current field names. Keep the ID
     * bindings intact so a later copy can return to a schema where a missing field exists.
     *
     * <p>Updates both {@code options} and {@code keys} in place. An explicit removal deletes the
     * entry from {@code options} but keeps its mapped key in {@code keys}.
     */
    void apply(TableSchema target, Map<String, String> options, Set<String> keys, boolean refresh) {
        Map<String, String> names = new HashMap<>();
        for (DataField field : target.fields()) {
            names.put(String.valueOf(field.id()), field.name());
        }
        Map<String, String> mapped = new HashMap<>();
        byId.forEach(
                (key, setting) -> {
                    Map.Entry<String, String> option = translate(key, setting.value, names, true);
                    if (option != null) {
                        mapped.put(option.getKey(), option.getValue());
                    }
                });
        pending.forEach(
                (key, setting) -> {
                    if (refresh || target.id() > setting.schemaId) {
                        // An unresolved removal has no effect. Applying a value by name here
                        // could silently configure a newly added column.
                        checkArgument(
                                setting.value == null,
                                "Cannot resolve field option '%s' = '%s'.",
                                key,
                                setting.value);
                    } else {
                        // Leave unknown fields visible to the usual runtime validation.
                        mapped.put(key, setting.value);
                    }
                });

        // Track explicit removals in the dynamic keys even though compute removes them from
        // options. A later copy needs these keys to restore the schema's own settings.
        keys.removeIf(PartialUpdateFieldOverrides::isFieldOption);
        keys.addAll(mapped.keySet());
        mapped.forEach((key, value) -> options.compute(key, (k, v) -> value));
    }

    /**
     * A refreshed declaration can only be reused if every name still refers to the same ID. Check
     * both schemas so a rename removes the new key and brings back the historical one. Keep
     * independent groups and current aggregation settings on unchanged fields.
     */
    static void restoreHistoricalBindings(
            TableSchema current, TableSchema historical, Map<String, String> options) {
        Map<Integer, DataField> historicalFields = historical.idToFieldMap();
        Map<String, String> unchangedIds = new HashMap<>();
        for (DataField field : current.fields()) {
            DataField previous = historicalFields.get(field.id());
            if (previous != null && previous.name().equals(field.name())) {
                unchangedIds.put(field.name(), String.valueOf(field.id()));
            }
        }

        if (unchangedIds.size() == current.fields().size()
                && unchangedIds.size() == historical.fields().size()) {
            return;
        }

        Set<String> keys = new HashSet<>(current.options().keySet());
        keys.addAll(historical.options().keySet());
        String defaultAgg = CoreOptions.FIELDS_DEFAULT_AGG_FUNC.key();
        String historicalDefault = historical.options().get(defaultAgg);
        String currentDefault = current.options().get(defaultAgg);
        boolean restoreDefault = false;
        Map<String, Set<String>> groupFields = new HashMap<>();
        for (String key : keys) {
            if (!isFieldOption(key)) {
                continue;
            }
            String currentValue = current.options().get(key);
            String historicalValue = historical.options().get(key);
            if (isSequenceGroupOption(key)) {
                Set<String> fields = new HashSet<>(sequenceGroupOrderingFields(key));
                if (currentValue != null) {
                    fields.addAll(sequenceGroupProtectedFields(currentValue));
                }
                if (historicalValue != null) {
                    for (String field : sequenceGroupProtectedFields(historicalValue)) {
                        fields.add(field);
                        // A dropped or renamed member may have inherited the table default.
                        String aggregate = PREFIX + field + "." + CoreOptions.AGG_FUNCTION;
                        if (historicalDefault != null
                                && !historicalDefault.equals(currentDefault)
                                && !unchangedIds.containsKey(field)
                                && !historical.options().containsKey(aggregate)) {
                            restoreDefault = true;
                        }
                    }
                }
                groupFields.put(key, fields);
            } else if (translate(key, currentValue, unchangedIds, false) == null
                    || translate(key, historicalValue, unchangedIds, false) == null) {
                options.compute(key, (k, v) -> historicalValue);
                if (key.equals(CoreOptions.SEQUENCE_FIELD.key())) {
                    String sortOrder = CoreOptions.SEQUENCE_FIELD_SORT_ORDER.key();
                    options.compute(sortOrder, (k, v) -> historical.options().get(k));
                }
            }
        }
        if (restoreDefault) {
            options.put(defaultAgg, historicalDefault);
            // Fields with an explicit historical aggregate never inherited this default.
            // Keep their current aggregate or fall back to their own historical one.
            for (String field : unchangedIds.keySet()) {
                String aggregate = PREFIX + field + "." + CoreOptions.AGG_FUNCTION;
                String historicalAggregate = historical.options().get(aggregate);
                if (historicalAggregate != null) {
                    options.putIfAbsent(
                            aggregate,
                            currentDefault != null ? currentDefault : historicalAggregate);
                }
            }
        }
        for (String key : groupsToRestore(groupFields, unchangedIds.keySet())) {
            options.compute(key, (k, v) -> historical.options().get(k));
            // Restore the direction together with a removed or newly introduced group key.
            if (!current.options().containsKey(key) || !historical.options().containsKey(key)) {
                options.compute(key + ".sort-order", (k, v) -> historical.options().get(k));
            }
        }

        // The immutable deletion list must follow the ordering columns of its groups.
        String deleteGroup = CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP.key();
        options.compute(deleteGroup, (k, v) -> historical.options().get(k));
    }

    // A field can move between groups. Restoring only one side of the move can leave it
    // unprotected or assign it to two groups. Follow both schemas' memberships, including
    // ordering fields shared by an old key and its replacement.
    private static Set<String> groupsToRestore(
            Map<String, Set<String>> groupFields, Set<String> unchanged) {
        Map<String, List<String>> groupsByField = new HashMap<>();
        Deque<String> pending = new ArrayDeque<>();
        groupFields.forEach(
                (key, fields) -> {
                    if (!unchanged.containsAll(fields)) {
                        pending.add(key);
                    }
                    for (String field : fields) {
                        groupsByField.computeIfAbsent(field, k -> new ArrayList<>()).add(key);
                    }
                });

        Set<String> affected = new HashSet<>();
        while (!pending.isEmpty()) {
            String key = pending.remove();
            if (affected.add(key)) {
                for (String field : groupFields.get(key)) {
                    pending.addAll(groupsByField.get(field));
                }
            }
        }
        return affected;
    }

    /** Includes table-wide defaults and sort orders that accompany field-specific overrides. */
    static boolean isFieldOption(String key) {
        return key.equals(CoreOptions.SEQUENCE_FIELD.key())
                || key.equals(CoreOptions.SEQUENCE_FIELD_SORT_ORDER.key())
                || key.equals(CoreOptions.FIELDS_DEFAULT_AGG_FUNC.key())
                || suffix(key) != null;
    }

    @Nullable
    private static String suffix(String key) {
        if (key.startsWith(PREFIX)) {
            for (String suffix : SUFFIXES) {
                if (key.endsWith("." + suffix)
                        && key.length() > PREFIX.length() + suffix.length() + 1) {
                    return suffix;
                }
            }
        }
        return null;
    }

    /**
     * Converts names to IDs on bind and IDs to names on apply. A sequence group references fields
     * in both its key and its value. A null entry means the option could not be mapped, while an
     * entry with a null value represents an explicit removal.
     */
    @Nullable
    private static Map.Entry<String, String> translate(
            String key, @Nullable String value, Map<String, String> fields, boolean toNames) {
        String suffix = suffix(key);
        boolean group = SEQUENCE_GROUP.equals(suffix);
        String mappedKey = key;
        if (suffix != null) {
            String field = key.substring(PREFIX.length(), key.length() - suffix.length() - 1);
            String mapped =
                    group || SEQUENCE_GROUP_SORT_ORDER.equals(suffix)
                            ? translateList(key, field, fields, toNames)
                            : fields.get(field);
            if (mapped == null) {
                return null;
            }
            mappedKey = PREFIX + mapped + "." + suffix;
        }
        if (value != null && (group || key.equals(CoreOptions.SEQUENCE_FIELD.key()))) {
            value = translateList(key, value, fields, toNames);
            if (value == null) {
                return null;
            }
        }
        return new AbstractMap.SimpleImmutableEntry<>(mappedKey, value);
    }

    /**
     * Preserves field order and membership. An unknown name defers the entire option on bind. A
     * missing ID on apply must fail because shortening the list would change merge semantics.
     */
    @Nullable
    private static String translateList(
            String key, String list, Map<String, String> fields, boolean toNames) {
        // Group keys and their sort orders are matched literally, including trailing commas.
        // Only sequence.field trims whitespace.
        boolean trim = key.equals(CoreOptions.SEQUENCE_FIELD.key());
        String[] parts = list.split(FIELDS_SEPARATOR, trim ? 0 : -1);
        if (parts.length == 0) {
            return list;
        }
        int end = parts.length;
        while (end > 1 && parts[end - 1].isEmpty()) {
            end--;
        }
        for (int i = 0; i < end; i++) {
            String part = trim ? parts[i].trim() : parts[i];
            String mapped = fields.get(part);
            if (mapped == null) {
                checkArgument(!toNames, "Cannot map option '%s': missing field ID %s.", key, part);
                return null;
            }
            checkArgument(
                    !mapped.contains(FIELDS_SEPARATOR) && (!trim || mapped.equals(mapped.trim())),
                    "Cannot represent field '%s' (ID %s) in option '%s'.",
                    mapped,
                    part,
                    key);
            parts[i] = mapped;
        }
        return String.join(FIELDS_SEPARATOR, parts);
    }
}
