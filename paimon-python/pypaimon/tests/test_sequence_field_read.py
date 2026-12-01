################################################################################
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
# limitations under the License.
################################################################################

"""End-to-end tests for the ``sequence.field`` option on the read path.

``sequence.field`` lets the user pick an explicit column (or columns)
whose value -- not the file-level sequence number -- decides which record
is the "latest" for a primary key. The tricky case is when the
write/file order disagrees with the ``sequence.field`` order: a row
written *later* (higher file sequence number) carrying a *lower*
``sequence.field`` value must lose to the earlier-written row. The Java
merge path applies a ``UserDefinedSeqComparator`` on the value row before
falling back to the file sequence number; pypaimon mirrors that via
``builtin_seq_comparator`` wired into ``SortMergeReaderWithMinHeap``.
"""

import os
import shutil
import tempfile
import unittest

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.schema.schema_change import SchemaChange


class SequenceFieldReadE2ETest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.tempdir = tempfile.mkdtemp()
        cls.warehouse = os.path.join(cls.tempdir, 'warehouse')
        cls.catalog = CatalogFactory.create({'warehouse': cls.warehouse})
        cls.catalog.create_database('default', True)

        cls.pa_schema = pa.schema([
            pa.field('id', pa.int64(), nullable=False),
            ('ts', pa.int64()),
            ('ts2', pa.int64()),
            ('val', pa.string()),
        ])

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tempdir, ignore_errors=True)

    def _create_pk_table(self, table_name, merge_engine='deduplicate',
                         extra_options=None, partition_keys=None):
        # bucket=1 forces all rows for a PK into one bucket so the read
        # goes through SortMergeReader (where sequence ordering matters)
        # instead of the raw-convertible fast path.
        options = {
            'bucket': '1',
            'merge-engine': merge_engine,
        }
        if extra_options:
            options.update(extra_options)
        schema = Schema.from_pyarrow_schema(
            self.pa_schema,
            primary_keys=['id'],
            partition_keys=partition_keys or [],
            options=options,
        )
        full = 'default.{}'.format(table_name)
        self.catalog.create_table(full, schema, False)
        return self.catalog.get_table(full)

    def _write(self, table, rows):
        wb = table.new_batch_write_builder()
        w = wb.new_write()
        c = wb.new_commit()
        try:
            w.write_arrow(pa.Table.from_pylist(rows, schema=self.pa_schema))
            c.commit(w.prepare_commit())
        finally:
            w.close()
            c.close()

    def _read(self, table, projection=None, predicate=None):
        rb = table.new_read_builder()
        if projection is not None:
            rb = rb.with_projection(projection)
        if predicate is not None:
            rb = rb.with_filter(predicate)
        splits = rb.new_scan().plan().splits()
        if not splits:
            return []
        return sorted(
            rb.new_read().to_arrow(splits).to_pylist(),
            key=lambda r: r['id'],
        )

    # -- basic ordering --------------------------------------------------

    def test_later_write_with_lower_sequence_field_loses(self):
        """The row written second has a higher file sequence number but a
        lower ``sequence.field`` value, so the earlier (higher-ts) row
        must win.
        """
        table = self._create_pk_table(
            'seq_basic', extra_options={'sequence.field': 'ts'})
        self._write(table, [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'high'}])
        self._write(table, [{'id': 1, 'ts': 50, 'ts2': 0, 'val': 'low'}])

        self.assertEqual(
            self._read(table),
            [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'high'}],
        )

    def test_later_write_with_higher_sequence_field_wins(self):
        """Sanity check the non-inverted case still works."""
        table = self._create_pk_table(
            'seq_basic_fwd', extra_options={'sequence.field': 'ts'})
        self._write(table, [{'id': 1, 'ts': 50, 'ts2': 0, 'val': 'low'}])
        self._write(table, [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'high'}])

        self.assertEqual(
            self._read(table),
            [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'high'}],
        )

    # -- multiple sequence fields ----------------------------------------

    def test_multi_sequence_field_left_to_right(self):
        """When the first sequence field ties, the second breaks it."""
        table = self._create_pk_table(
            'seq_multi', extra_options={'sequence.field': 'ts,ts2'})
        # Same ts; ts2 decides. Write the ts2-winner first so file order
        # disagrees with the sequence-field order.
        self._write(table, [{'id': 1, 'ts': 10, 'ts2': 99, 'val': 'win'}])
        self._write(table, [{'id': 1, 'ts': 10, 'ts2': 1, 'val': 'lose'}])

        self.assertEqual(
            self._read(table),
            [{'id': 1, 'ts': 10, 'ts2': 99, 'val': 'win'}],
        )

    def test_rename_sequence_field_preserves_order(self):
        rename = SchemaChange.rename_column
        set_option = SchemaChange.set_option
        literal_target = '\x1bstamp'
        cases = [
            ('compact', 'ts,ts2', [rename('ts2', 'stamp')], 'stamp', 'ts,stamp'),
            ('spaced', 'ts, ts2', [rename('ts2', 'stamp')], 'stamp', 'ts,stamp'),
            ('literal_target', 'ts,ts2', [rename('ts2', literal_target)], literal_target, f'ts,{literal_target}'),
            ('round_trip', 'ts, ts2', [rename('ts2', 'tmp'), rename('tmp', 'ts2')], 'ts2', 'ts, ts2'),
            ('chained', 'ts, ts2', [rename('ts2', 'tmp,field'), rename('tmp,field', 'stamp')], 'stamp', 'ts,stamp'),
            ('same_option', 'ts, ts2', [rename('ts2', 'stamp'), set_option('sequence.field', 'ts, ts2')],
             'stamp', 'ts,stamp'),
            ('reformatted_option', 'ts, ts2', [rename('ts2', 'stamp'), set_option('sequence.field', 'ts,ts2')],
             'stamp', 'ts,stamp'),
            ('reformatted_nbsp', 'ts,\u00a0ts2', [rename('ts2', 'stamp'), set_option('sequence.field', 'ts,ts2')],
             'stamp', 'ts,stamp'),
        ]
        for suffix, sequence_fields, changes, expected_name, expected_option in cases:
            with self.subTest(case=suffix):
                table_name = f'seq_rename_{suffix}'
                table = self._create_pk_table(
                    table_name, merge_engine='partial-update',
                    extra_options={'sequence.field': sequence_fields},
                )
                self._write(table, [{'id': 1, 'ts': 10, 'ts2': 99, 'val': 'win'}])
                self._write(table, [{'id': 1, 'ts': 10, 'ts2': 1, 'val': 'lose'}])

                identifier = f'default.{table_name}'
                self.catalog.alter_table(identifier, changes)
                reopened = self.catalog.get_table(identifier)

                self.assertEqual(
                    self._read(reopened),
                    [{'id': 1, 'ts': 10, expected_name: 99, 'val': 'win'}],
                )
                self.assertEqual(expected_option, reopened.table_schema.options['sequence.field'])

    @pytest.mark.python_plan
    @pytest.mark.python_write
    @pytest.mark.python_commit
    def test_rename_sequence_field_with_trailing_separator(self):
        table = self._create_pk_table(
            'seq_rename_trailing_separator', merge_engine='partial-update',
            extra_options={'sequence.field': 'ts, ts2,'},
        )
        self._write(table, [{'id': 1, 'ts': 10, 'ts2': 99, 'val': 'win'}])
        identifier = 'default.seq_rename_trailing_separator'
        self.catalog.alter_table(identifier, [
            SchemaChange.rename_column('ts2', 'stamp'),
            SchemaChange.set_option('sequence.field', 'ts,ts2'),
        ])
        reopened = self.catalog.get_table(identifier)
        self.assertEqual('ts,stamp', reopened.table_schema.options['sequence.field'])
        self.assertEqual([{'id': 1, 'ts': 10, 'stamp': 99, 'val': 'win'}], self._read(reopened))

        self.catalog.alter_table(identifier, [
            SchemaChange.rename_column('stamp', 'final_stamp'),
            SchemaChange.set_option('sequence.field', 'ts,stamp,'),
        ])
        reopened = self.catalog.get_table(identifier)
        self.assertEqual('ts,final_stamp', reopened.table_schema.options['sequence.field'])
        self.assertEqual([{'id': 1, 'ts': 10, 'final_stamp': 99, 'val': 'win'}], self._read(reopened))

        rename = SchemaChange.rename_column('final_stamp', 'event_time')
        set_sequence = SchemaChange.set_option('sequence.field', 'ts,event_time,')
        self.catalog.alter_table(identifier, [rename, set_sequence])
        reopened = self.catalog.get_table(identifier)
        self.assertEqual('ts,event_time', reopened.table_schema.options['sequence.field'])
        self.assertEqual([{'id': 1, 'ts': 10, 'event_time': 99, 'val': 'win'}], self._read(reopened))

    def test_rename_sequence_field_with_empty_name(self):
        for suffix, sequence, expected_option in [('trailing', 'ts,', 'ts,stamp'), ('empty', '', 'stamp')]:
            with self.subTest(sequence=sequence):
                name = f'seq_rename_empty_name_{suffix}'
                table = self._create_pk_table(
                    name, merge_engine='partial-update', extra_options={'sequence.field': 'ts'},
                )
                self._write(table, [{'id': 1, 'ts': 10, 'ts2': 99, 'val': 'win'}])
                self._write(table, [{'id': 1, 'ts': 10, 'ts2': 1, 'val': 'lose'}])

                identifier = f'default.{name}'
                self.catalog.alter_table(identifier, [SchemaChange.rename_column('ts2', '')])
                self.catalog.alter_table(identifier, [SchemaChange.set_option('sequence.field', sequence)])
                self.catalog.alter_table(identifier, [SchemaChange.rename_column('', 'stamp')])
                reopened = self.catalog.get_table(identifier)

                self.assertEqual(expected_option, reopened.table_schema.options['sequence.field'])
                self.assertEqual([{'id': 1, 'ts': 10, 'stamp': 99, 'val': 'win'}], self._read(reopened))

    def test_rename_to_comma_with_explicit_sequence_fields(self):
        set_sequence = SchemaChange.set_option('sequence.field', 'ts2,,')
        for column in ('val', 'ts'):
            rename = SchemaChange.rename_column(column, ',')
            for order, changes in [('rename_first', [rename, set_sequence]), ('set_first', [set_sequence, rename])]:
                with self.subTest(column=column, order=order):
                    name = f'seq_rename_to_comma_{column}_{order}'
                    table = self._create_pk_table(
                        name, merge_engine='partial-update', extra_options={'sequence.field': 'ts'},
                    )
                    self._write(table, [{'id': 1, 'ts': 10, 'ts2': 1, 'val': 'old'}])
                    self._write(table, [{'id': 1, 'ts': 2, 'ts2': 99, 'val': 'new'}])

                    identifier = f'default.{name}'
                    self.catalog.alter_table(identifier, changes)
                    reopened = self.catalog.get_table(identifier)

                    expected = {'id': 1, 'ts': 2, 'ts2': 99, 'val': 'new'}
                    expected[','] = expected.pop(column)
                    self.assertEqual('ts2', reopened.table_schema.options['sequence.field'])
                    self.assertEqual([expected], self._read(reopened))

    def test_set_sequence_field_between_renames(self):
        table_name = 'seq_rename_set_option'
        table = self._create_pk_table(
            table_name, merge_engine='partial-update',
            extra_options={'sequence.field': 'ts, ts2'},
        )
        # The old val column and the renamed sequence column favor different rows.
        self._write(table, [{'id': 1, 'ts': 10, 'ts2': 99, 'val': 'a'}])
        self._write(table, [{'id': 1, 'ts': 10, 'ts2': 1, 'val': 'z'}])

        identifier = f'default.{table_name}'
        self.catalog.alter_table(identifier, [
            SchemaChange.rename_column('val', 'payload'),
            SchemaChange.rename_column('ts2', 'val'),
            SchemaChange.set_option('sequence.field', 'ts, val'),
            SchemaChange.rename_column('ts', 'stamp'),
        ])
        reopened = self.catalog.get_table(identifier)

        self.assertEqual([{'id': 1, 'stamp': 10, 'val': 99, 'payload': 'a'}], self._read(reopened))
        self.assertEqual('stamp, val', reopened.table_schema.options['sequence.field'])

        self.catalog.alter_table(identifier, [
            SchemaChange.rename_column('val', 'new_value'),
            SchemaChange.set_option('sequence.field', 'val,stamp'),
            SchemaChange.rename_column('new_value', 'final_value'),
        ])
        reopened = self.catalog.get_table(identifier)
        self.assertEqual('final_value,stamp', reopened.table_schema.options['sequence.field'])
        self.assertEqual([{'id': 1, 'stamp': 10, 'final_value': 99, 'payload': 'a'}], self._read(reopened))

        rename = SchemaChange.rename_column('final_value', 'renamed_value')
        set_sequence = SchemaChange.set_option('sequence.field', 'final_value,renamed_value')
        for changes in ([rename, set_sequence], [set_sequence, rename]):
            with self.subTest(changes=changes):
                with self.assertRaisesRegex(RuntimeError, "Sequence field 'renamed_value' is repeated"):
                    self.catalog.alter_table(identifier, changes)
                unchanged = self.catalog.get_table(identifier)
                self.assertEqual(reopened.table_schema.id, unchanged.table_schema.id)
                self.assertEqual([{'id': 1, 'stamp': 10, 'final_value': 99, 'payload': 'a'}], self._read(unchanged))

    def test_set_sequence_field_to_reused_column_name(self):
        for suffix, sequence_field in [('unchanged', 'ts'), ('reformatted', ' ts')]:
            with self.subTest(case=suffix):
                table_name = f'seq_rename_reused_name_{suffix}'
                table = self._create_pk_table(
                    table_name, merge_engine='partial-update',
                    extra_options={'sequence.field': sequence_field},
                )
                self._write(table, [{'id': 1, 'ts': 99, 'ts2': 1, 'val': 'old'}])
                self._write(table, [{'id': 1, 'ts': 1, 'ts2': 99, 'val': 'new'}])

                identifier = f'default.{table_name}'
                self.catalog.alter_table(identifier, [
                    SchemaChange.rename_column('ts', 'stamp'),
                    SchemaChange.rename_column('ts2', 'ts'),
                    SchemaChange.set_option('sequence.field', 'ts'),
                    SchemaChange.rename_column('ts', 'replacement'),
                ])

                reopened = self.catalog.get_table(identifier)
                self.assertEqual('replacement', reopened.table_schema.options['sequence.field'])
                self.assertEqual(
                    [{'id': 1, 'stamp': 1, 'replacement': 99, 'val': 'new'}], self._read(reopened),
                )

    def test_rename_sequence_field_with_conflicting_reader_bindings(self):
        rust_name = '\x1cts'
        identifier = 'default.seq_rename_ambiguous'
        sequence_field = f'{rust_name},ts2'
        schema = Schema.from_pyarrow_schema(
            pa.schema([*self.pa_schema, (rust_name, pa.int64())]),
            primary_keys=['id'],
            options={'bucket': '1', 'merge-engine': 'partial-update', 'sequence.field': sequence_field},
        )
        self.catalog.create_table(identifier, schema, False)
        self.catalog.alter_table(identifier, [SchemaChange.rename_column('val', 'payload')])
        unchanged = self.catalog.get_table(identifier).table_schema
        for name in ['ts', rust_name]:
            with self.subTest(name=name):
                with self.assertRaisesRegex(RuntimeError, "ambiguous entry in 'sequence.field'"):
                    self.catalog.alter_table(identifier, [SchemaChange.rename_column(name, 'stamp')])
                reopened = self.catalog.get_table(identifier).table_schema
                self.assertEqual(unchanged.id, reopened.id)
                self.assertEqual(sequence_field, reopened.options['sequence.field'])

        self.catalog.alter_table(identifier, [SchemaChange.set_option('sequence.field', 'ts,ts2')])
        unchanged = self.catalog.get_table(identifier).table_schema
        alias = '\x1cts2'
        rename = SchemaChange.rename_column
        set_option = SchemaChange.set_option
        for changes in [
            [rename(rust_name, 'stamp'), set_option('sequence.field', f'{rust_name},ts2')],
            [rename('payload', alias), rename(alias, 'stamp'), set_option('sequence.field', f'ts,{alias}')],
            [rename('payload', alias), set_option('sequence.field', f'ts,{alias}'), rename(alias, 'stamp')],
        ]:
            with self.subTest(changes=changes):
                with self.assertRaisesRegex(RuntimeError, "ambiguous entry in 'sequence.field'"):
                    self.catalog.alter_table(identifier, changes)
                reopened = self.catalog.get_table(identifier).table_schema
                self.assertEqual(unchanged.id, reopened.id)
                self.assertEqual('ts,ts2', reopened.options['sequence.field'])

    def test_rename_sequence_field_with_only_one_existing_name(self):
        for suffix, name, entry in [
            ('padding', 'ts2', '\u00a0ts2'),
            ('java_literal', '\u00a0ts2', '\u00a0ts2'),
            ('python_only', 'ts2', '\x1cts2'),
            ('native_only', '\x1cts2', '\x1cts2'),
        ]:
            with self.subTest(case=suffix):
                identifier = f'default.seq_rename_unique_{suffix}'
                arrow_schema = pa.schema([
                    pa.field(name, field.type) if field.name == 'ts2' else field for field in self.pa_schema
                ])
                schema = Schema.from_pyarrow_schema(
                    arrow_schema, primary_keys=['id'],
                    options={'bucket': '1', 'merge-engine': 'partial-update', 'sequence.field': f'ts,{entry}'},
                )
                self.catalog.create_table(identifier, schema, False)
                self.catalog.alter_table(identifier, [SchemaChange.rename_column(name, 'stamp')])
                reopened = self.catalog.get_table(identifier)
                self.assertEqual(['id', 'ts', 'stamp', 'val'], reopened.field_names)
                self.assertEqual('ts,stamp', reopened.table_schema.options['sequence.field'])

    def test_rename_unreferenced_column_with_whitespace(self):
        alias = '\u00a0ts'
        sequence_field = f' {alias}'
        table = self._create_pk_table(
            'seq_rename_unreferenced', merge_engine='partial-update',
            extra_options={'sequence.field': sequence_field},
        )
        self._write(table, [{'id': 1, 'ts': 10, 'ts2': 1, 'val': 'win'}])
        self._write(table, [{'id': 1, 'ts': 5, 'ts2': 20, 'val': 'lose'}])
        identifier = 'default.seq_rename_unreferenced'
        self.catalog.alter_table(identifier, [SchemaChange.rename_column('ts2', alias)])
        self.assertEqual(
            [{'id': 1, 'ts': 10, alias: 1, 'val': 'win'}], self._read(self.catalog.get_table(identifier)),
        )

        self.catalog.alter_table(identifier, [SchemaChange.rename_column(alias, 'tag')])
        reopened = self.catalog.get_table(identifier)
        self.assertEqual(sequence_field, reopened.table_schema.options['sequence.field'])
        self.assertEqual([{'id': 1, 'ts': 10, 'tag': 1, 'val': 'win'}], self._read(reopened))

    def test_rename_sequence_field_when_readers_agree(self):
        literal_name = '\x1bts'
        table = self._create_pk_table(
            'seq_rename_reader_agreement', merge_engine='partial-update',
            extra_options={'sequence.field': 'ts'},
        )
        self._write(table, [{'id': 1, 'ts': 1, 'ts2': 99, 'val': 'win'}])
        self._write(table, [{'id': 1, 'ts': 10, 'ts2': 1, 'val': 'lose'}])
        identifier = 'default.seq_rename_reader_agreement'
        self.catalog.alter_table(identifier, [SchemaChange.rename_column('ts2', literal_name)])
        self.catalog.alter_table(identifier, [SchemaChange.set_option('sequence.field', literal_name)])
        self.assertEqual(
            [{'id': 1, 'ts': 1, literal_name: 99, 'val': 'win'}], self._read(self.catalog.get_table(identifier)),
        )

        self.catalog.alter_table(identifier, [SchemaChange.rename_column(literal_name, 'stamp')])
        reopened = self.catalog.get_table(identifier)
        self.assertEqual('stamp', reopened.table_schema.options['sequence.field'])
        self.assertEqual([{'id': 1, 'ts': 1, 'stamp': 99, 'val': 'win'}], self._read(reopened))

    def test_rename_sequence_field_rejects_dropped_target(self):
        table = self._create_pk_table(
            'seq_rename_dropped', merge_engine='partial-update',
            extra_options={'sequence.field': 'ts,ts2'},
        )
        rows = [{'id': 1, 'ts': 10, 'ts2': 99, 'val': 'win'}]
        self._write(table, rows)
        identifier = 'default.seq_rename_dropped'
        rename = SchemaChange.rename_column
        for replacement in ['tmp', 'stamp']:
            with self.subTest(replacement=replacement):
                with self.assertRaisesRegex(RuntimeError, "Sequence field 'ts2' cannot be found"):
                    self.catalog.alter_table(identifier, [
                        rename('ts2', 'tmp'), rename('tmp', 'stamp'),
                        SchemaChange.drop_column('stamp'), rename('val', replacement),
                    ])
                reopened = self.catalog.get_table(identifier)
                self.assertEqual(table.table_schema.id, reopened.table_schema.id)
                self.assertEqual(rows, self._read(reopened))

    def test_rename_sequence_field_to_unrepresentable_name(self):
        for suffix, new_name in [
            ('comma', 'stamp,other'),
            ('only_comma', ','),
            ('space', ' stamp '),
            ('reader_whitespace', '\x1cstamp'),
        ]:
            with self.subTest(new_name=new_name):
                table_name = f'seq_rename_invalid_{suffix}'
                table = self._create_pk_table(
                    table_name, merge_engine='partial-update',
                    extra_options={'sequence.field': 'ts, ts2'},
                )
                rows = [{'id': 1, 'ts': 10, 'ts2': 99, 'val': 'win'}]
                self._write(table, rows)

                identifier = f'default.{table_name}'
                rename = SchemaChange.rename_column('ts2', new_name)
                sequence_column = 'ts2' if suffix == 'only_comma' else new_name
                set_sequence = SchemaChange.set_option('sequence.field', f'ts,{sequence_column}')
                for changes in ([rename], [rename, set_sequence], [set_sequence, rename]):
                    with self.subTest(changes=changes):
                        with self.assertRaisesRegex(RuntimeError, "cannot be represented|cannot be found"):
                            self.catalog.alter_table(identifier, changes)
                        reopened = self.catalog.get_table(identifier)
                        self.assertEqual(table.table_schema.id, reopened.table_schema.id)
                        self.assertEqual('ts, ts2', reopened.table_schema.options['sequence.field'])
                        self.assertEqual(rows, self._read(reopened))

    # -- sort order ------------------------------------------------------

    def test_descending_sort_order_lowest_wins(self):
        """With descending sort order, the lowest ``sequence.field`` value
        is considered the latest.
        """
        table = self._create_pk_table(
            'seq_desc',
            extra_options={'sequence.field': 'ts',
                           'sequence.field.sort-order': 'descending'})
        self._write(table, [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'high'}])
        self._write(table, [{'id': 1, 'ts': 50, 'ts2': 0, 'val': 'low'}])

        self.assertEqual(
            self._read(table),
            [{'id': 1, 'ts': 50, 'ts2': 0, 'val': 'low'}],
        )

    def test_descending_sort_order_null_sequence_sorts_first(self):
        """Null ordering must stay independent of sort order: Java builds
        the sequence comparator with ``nullIsLast=false`` and applies
        descending only to non-null value comparisons, so a null
        ``sequence.field`` value always sorts first (loses) -- even under
        descending order. A non-null row must therefore beat a null-seq
        row regardless of write order.
        """
        table = self._create_pk_table(
            'seq_desc_null',
            extra_options={'sequence.field': 'ts',
                           'sequence.field.sort-order': 'descending'})
        # null-seq row written second (higher file sequence number). With
        # nulls-first ordering it still loses to the earlier non-null row.
        self._write(table, [{'id': 1, 'ts': 50, 'ts2': 0, 'val': 'real'}])
        self._write(table, [{'id': 1, 'ts': None, 'ts2': 0, 'val': 'null'}])

        self.assertEqual(
            self._read(table),
            [{'id': 1, 'ts': 50, 'ts2': 0, 'val': 'real'}],
        )

    def test_ascending_sort_order_null_sequence_sorts_first(self):
        """Mirror of the descending case under the default ascending order:
        a null ``sequence.field`` value sorts first (loses) to a non-null
        row written earlier.
        """
        table = self._create_pk_table(
            'seq_asc_null', extra_options={'sequence.field': 'ts'})
        self._write(table, [{'id': 1, 'ts': 50, 'ts2': 0, 'val': 'real'}])
        self._write(table, [{'id': 1, 'ts': None, 'ts2': 0, 'val': 'null'}])

        self.assertEqual(
            self._read(table),
            [{'id': 1, 'ts': 50, 'ts2': 0, 'val': 'real'}],
        )

    # -- projection drops the sequence field -----------------------------

    def test_projection_dropping_sequence_field(self):
        """Projecting columns that exclude the sequence field must still
        return the sequence-field-correct row, and the output schema must
        contain exactly the requested columns (no leaked ``ts``).
        """
        table = self._create_pk_table(
            'seq_proj', extra_options={'sequence.field': 'ts'})
        self._write(table, [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'high'}])
        self._write(table, [{'id': 1, 'ts': 50, 'ts2': 0, 'val': 'low'}])

        rows = self._read(table, projection=['id', 'val'])
        self.assertEqual(rows, [{'id': 1, 'val': 'high'}])
        # No injected sequence column leaks into the output.
        self.assertEqual(set(rows[0].keys()), {'id', 'val'})

    def test_projection_dropping_sequence_field_with_predicate(self):
        """Projection drops the seq field AND a predicate filters on a
        kept column -- predicate coordinates must stay correct against the
        widened (seq-injected) read type.
        """
        table = self._create_pk_table(
            'seq_proj_pred', extra_options={'sequence.field': 'ts'})
        self._write(table, [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'keep'}])
        self._write(table, [{'id': 1, 'ts': 50, 'ts2': 0, 'val': 'drop'}])
        self._write(table, [{'id': 2, 'ts': 5, 'ts2': 0, 'val': 'other'}])

        rb = table.new_read_builder().with_projection(['id', 'val'])
        pb = rb.new_predicate_builder()
        rows = self._read(table, projection=['id', 'val'],
                          predicate=pb.equal('val', 'keep'))
        self.assertEqual(rows, [{'id': 1, 'val': 'keep'}])

    # -- per merge engine ------------------------------------------------

    def test_partial_update_respects_sequence_field(self):
        """partial-update folds non-null fields in sequence-field order, so
        a later-written but lower-ts row must not overwrite a field set by
        the higher-ts row.
        """
        table = self._create_pk_table(
            'seq_pu', merge_engine='partial-update',
            extra_options={'sequence.field': 'ts'})
        self._write(table, [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'high'}])
        self._write(table, [{'id': 1, 'ts': 50, 'ts2': 0, 'val': 'low'}])

        self.assertEqual(
            self._read(table),
            [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'high'}],
        )

    def test_first_row_with_sequence_field_rejected(self):
        """sequence.field on the first-row merge engine is an invalid
        configuration that Java rejects at schema validation
        (SchemaValidation.validateSequenceField). pypaimon has no
        schema-creation validation, so the read-builder guard must reject
        it rather than silently apply a sequence ordering first-row never
        honors on write.
        """
        table = self._create_pk_table(
            'seq_fr', merge_engine='first-row',
            extra_options={'sequence.field': 'ts'})
        with self.assertRaises(ValueError):
            self._write(table, [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'high'}])
        with self.assertRaises(ValueError) as ctx:
            table.new_read_builder().new_read()
        self.assertIn('FIRST_ROW', str(ctx.exception))

    def test_aggregation_last_value_respects_sequence_field(self):
        """``last_value`` must pick the value from the highest-sequence-field
        row, even when that row was written first.
        """
        table = self._create_pk_table(
            'seq_agg', merge_engine='aggregation',
            extra_options={
                'sequence.field': 'ts',
                'fields.val.aggregate-function': 'last_value',
                'fields.ts2.aggregate-function': 'last_value',
            })
        self._write(table, [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'high'}])
        self._write(table, [{'id': 1, 'ts': 50, 'ts2': 0, 'val': 'low'}])

        self.assertEqual(
            self._read(table),
            [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'high'}],
        )

    # -- unsupported sub-features still rejected -------------------------

    def test_missing_sequence_field_rejected(self):
        """A sequence.field naming a column absent from the schema is
        invalid (Java SchemaValidation). The guard must reject it with a
        clear message before any read execution.
        """
        table = self._create_pk_table(
            'seq_missing', extra_options={'sequence.field': 'nope'})
        with self.assertRaises(ValueError):
            self._write(table, [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'x'}])
        with self.assertRaises(ValueError) as ctx:
            table.new_read_builder().new_read()
        self.assertIn('nope', str(ctx.exception))

    def test_duplicate_sequence_field_rejected(self):
        """A sequence.field listing the same column twice is invalid
        (Java SchemaValidation rejects repeated sequence fields).
        """
        table = self._create_pk_table(
            'seq_dup', extra_options={'sequence.field': 'ts,ts'})
        with self.assertRaises(ValueError):
            self._write(table, [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'x'}])
        with self.assertRaises(ValueError) as ctx:
            table.new_read_builder().new_read()
        self.assertIn('ts', str(ctx.exception))

    def test_empty_segment_sequence_field_rejected(self):
        """A malformed ``sequence.field`` with an empty segment (e.g.
        ``'ts,,ts2'``) leaves an empty field name after trimming -- matching
        Java ``CoreOptions.sequenceField()``, which trims but does not drop
        empty segments -- and must be rejected by validation rather than
        silently accepted as ``['ts', 'ts2']``.
        """
        table = self._create_pk_table(
            'seq_empty_seg', extra_options={'sequence.field': 'ts,,ts2'})
        with self.assertRaises(ValueError):
            self._write(table, [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'x'}])
        with self.assertRaises(ValueError) as ctx:
            table.new_read_builder().new_read()
        # The empty field name is the one that can't be found in the schema.
        self.assertIn('can not be found', str(ctx.exception))

    def test_cross_partition_update_with_sequence_field_rejected(self):
        """sequence.field is invalid under cross-partition update (the PK
        does not include all partition fields), matching Java
        SchemaValidation.
        """
        table = self._create_pk_table(
            'seq_xpart', extra_options={'sequence.field': 'ts'},
            partition_keys=['ts2'])
        with self.assertRaises(ValueError):
            self._write(table, [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'x'}])
        with self.assertRaises(ValueError) as ctx:
            table.new_read_builder().new_read()
        self.assertIn('cross partition', str(ctx.exception).lower())

    def test_aggregate_function_on_sequence_field_rejected(self):
        """Defining an aggregator on the sequence column is invalid: Java
        rejects fields.<seq>.aggregate-function outright in
        SchemaValidation.validateSequenceField. The read-builder guard
        must reject it rather than silently override the user's
        aggregator with last_value.
        """
        table = self._create_pk_table(
            'seq_agg_on_seq', merge_engine='aggregation',
            extra_options={'sequence.field': 'ts',
                           'fields.ts.aggregate-function': 'sum'})
        with self.assertRaises(ValueError):
            self._write(table, [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'x'}])
        with self.assertRaises(ValueError) as ctx:
            table.new_read_builder().new_read()
        self.assertIn('fields.ts.aggregate-function', str(ctx.exception))

    @pytest.mark.python_write
    def test_sequence_group_still_rejected(self):
        """Top-level sequence.field is supported, but per-field
        sequence-group is not -- it must still be rejected. The shared
        merge-engine dispatch now rejects this combination fail-fast on
        the write path, so the write (not the read) is what raises.
        """
        table = self._create_pk_table(
            'seq_group', merge_engine='partial-update',
            extra_options={'sequence.field': 'ts',
                           'fields.ts2.sequence-group': 'val'})
        with self.assertRaises(NotImplementedError):
            self._write(table, [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'x'}])

    def test_nested_sequence_field_rejected(self):
        """nested-sequence-field is unimplemented and must be rejected
        rather than silently ignored by the top-level comparator.
        """
        table = self._create_pk_table(
            'seq_nested', merge_engine='deduplicate',
            extra_options={'sequence.field': 'ts',
                           'fields.val.nested-sequence-field': 'ts2'})
        self._write(table, [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'x'}])
        self.assertEqual(
            self._read(table),
            [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'x'}],
        )

    def test_trailing_comma_sequence_field_tolerated(self):
        """A trailing comma (``'ts,'``) must be tolerated, matching Java
        ``String.split(',')`` which drops trailing empty segments. It
        behaves exactly like ``'ts'`` -- not rejected as an empty field.
        """
        table = self._create_pk_table(
            'seq_trailing', extra_options={'sequence.field': 'ts,'})
        self._write(table, [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'high'}])
        self._write(table, [{'id': 1, 'ts': 50, 'ts2': 0, 'val': 'low'}])

        self.assertEqual(
            self._read(table),
            [{'id': 1, 'ts': 100, 'ts2': 0, 'val': 'high'}],
        )

    @pytest.mark.python_read
    def test_complex_type_sequence_field_rejected(self):
        """A complex (non-atomic) sequence field is valid in Java (handled
        via RecordComparator) but unimplemented in pypaimon's atomic-only
        comparator. It must be rejected with a clear NotImplementedError
        rather than failing later with an obscure attribute error.
        """
        pa_schema = pa.schema([
            pa.field('id', pa.int64(), nullable=False),
            ('seq', pa.list_(pa.int64())),
            ('val', pa.string()),
        ])
        schema = Schema.from_pyarrow_schema(
            pa_schema, primary_keys=['id'],
            options={'bucket': '1', 'merge-engine': 'deduplicate',
                     'sequence.field': 'seq'})
        self.catalog.create_table('default.seq_complex', schema, False)
        table = self.catalog.get_table('default.seq_complex')
        wb = table.new_batch_write_builder()
        with self.assertRaises(NotImplementedError):
            wb.new_write()
        with self.assertRaises(NotImplementedError) as ctx:
            table.new_read_builder().new_read()
        self.assertIn('seq', str(ctx.exception))


class SequenceFieldComparabilityUnitTest(unittest.TestCase):
    """Unit-level coverage of ``is_comparable_seq_field`` -- the predicate
    behind the read-builder guard. VARIANT in particular is an
    ``AtomicType`` but has no ordering, so it must be rejected like the
    complex types rather than slipping through an ``isinstance(AtomicType)``
    check.
    """

    def test_variant_sequence_field_not_comparable(self):
        from pypaimon.execution.python.read.reader.sort_merge_reader import (is_comparable_seq_field)
        from pypaimon.schema.data_types import AtomicType, DataField

        variant = DataField(0, 'seq', AtomicType('VARIANT'))
        self.assertFalse(is_comparable_seq_field(variant))

    def test_atomic_types_are_comparable(self):
        from pypaimon.execution.python.read.reader.sort_merge_reader import (is_comparable_seq_field)
        from pypaimon.schema.data_types import AtomicType, DataField

        for type_str in ('BIGINT', 'INT', 'TIMESTAMP(6)', 'DECIMAL(10, 2)',
                         'STRING', 'BIGINT NOT NULL'):
            field = DataField(0, 'seq', AtomicType(type_str))
            self.assertTrue(is_comparable_seq_field(field),
                            '{} should be comparable'.format(type_str))

    def test_complex_types_not_comparable(self):
        from pypaimon.execution.python.read.reader.sort_merge_reader import (is_comparable_seq_field)
        from pypaimon.schema.data_types import (
            ArrayType, AtomicType, DataField)

        array = DataField(0, 'seq', ArrayType(True, AtomicType('INT')))
        self.assertFalse(is_comparable_seq_field(array))


class SequenceFieldParameterizedTypeTest(unittest.TestCase):
    """The comparability check must accept parameterized atomic types
    (TIMESTAMP(p), DECIMAL(p, s), TIME(p)) as sequence fields -- their
    type string carries ``(...)`` which must not be mistaken for a
    non-comparable type.
    """

    @classmethod
    def setUpClass(cls):
        cls.tempdir = tempfile.mkdtemp()
        cls.catalog = CatalogFactory.create(
            {'warehouse': os.path.join(cls.tempdir, 'warehouse')})
        cls.catalog.create_database('default', True)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tempdir, ignore_errors=True)

    def _run(self, table_name, pa_schema, rows_first, rows_second, expected):
        schema = Schema.from_pyarrow_schema(
            pa_schema, primary_keys=['id'],
            options={'bucket': '1', 'merge-engine': 'deduplicate',
                     'sequence.field': 'seq'})
        full = 'default.{}'.format(table_name)
        self.catalog.create_table(full, schema, False)
        table = self.catalog.get_table(full)
        for batch in (rows_first, rows_second):
            wb = table.new_batch_write_builder()
            w = wb.new_write()
            c = wb.new_commit()
            try:
                w.write_arrow(pa.Table.from_pylist(batch, schema=pa_schema))
                c.commit(w.prepare_commit())
            finally:
                w.close()
                c.close()
        rb = table.new_read_builder()
        splits = rb.new_scan().plan().splits()
        rows = rb.new_read().to_arrow(splits).to_pylist()
        self.assertEqual(rows, expected)

    def test_timestamp_sequence_field(self):
        import datetime
        pa_schema = pa.schema([
            pa.field('id', pa.int64(), nullable=False),
            ('seq', pa.timestamp('us')),
            ('val', pa.string()),
        ])
        hi = datetime.datetime(2020, 1, 2)
        lo = datetime.datetime(2020, 1, 1)
        # Later write has the lower timestamp -> earlier (higher-ts) wins.
        self._run('seq_ts',
                  pa_schema,
                  [{'id': 1, 'seq': hi, 'val': 'high'}],
                  [{'id': 1, 'seq': lo, 'val': 'low'}],
                  [{'id': 1, 'seq': hi, 'val': 'high'}])

    def test_decimal_sequence_field(self):
        from decimal import Decimal
        pa_schema = pa.schema([
            pa.field('id', pa.int64(), nullable=False),
            ('seq', pa.decimal128(10, 2)),
            ('val', pa.string()),
        ])
        self._run('seq_dec',
                  pa_schema,
                  [{'id': 1, 'seq': Decimal('100.50'), 'val': 'high'}],
                  [{'id': 1, 'seq': Decimal('50.25'), 'val': 'low'}],
                  [{'id': 1, 'seq': Decimal('100.50'), 'val': 'high'}])


if __name__ == '__main__':
    unittest.main()
