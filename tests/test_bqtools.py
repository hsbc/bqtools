# -*- coding: utf-8 -*-
"""
This modules purpose is to test bqtools-json

"""
from __future__ import absolute_import
from __future__ import division
from __future__ import print_function
from __future__ import unicode_literals

import copy
import datetime
import difflib
import json
import logging
import pprint
import sys
import unittest
from unittest import mock

import google.auth.exceptions
import pytz
from deepdiff import DeepDiff
from google.cloud import bigquery, storage, exceptions

from src import bqtools


class MockDataset:
    def __init__(self, project, dataset):
        self._dataset = dataset
        self._project = project

    @property
    def dataset_id(self):
        return self._dataset

    @property
    def project(self):
        return self._project


class TestScannerMethods(unittest.TestCase):
    def load_data(self, file_name):
        with open(file_name) as json_file:
            return json.load(json_file)

    def setUp(self):
        logging.basicConfig()

        self.pp = pprint.PrettyPrinter(indent=4)
        # test 1 validate can create a schema from a dictionary
        self.schemaTest1 = self.load_data("tests/schemaTest1.json")
        self.schemaTest2 = self.load_data("tests/schemaTest2.json")

        # next  schemas are for testing bare array handling
        # this is a starting schema
        self.schema2startnobare = self.load_data("tests/schema2startnobare.json")

        # this adds 2 bare arrays
        self.schemaTest2bare = self.load_data("tests/schemaTest2bare.json")

        # resultant schema and objects shoulld loook like this
        self.schemaTest2nonbare = self.load_data("tests/schemaTest2nonbare.json")

        self.schemaTest4 = self.load_data("tests/schemaTest4.json")

        self.schemaTest3 = self.load_data("tests/schemaTest3.json")
        self.monsterSchema = self.load_data("tests/monsterSchema.json")

    def test_toDict(self):
        schema2Dict = (
            bigquery.SchemaField("string", "STRING"),
            bigquery.SchemaField("integer", "INTEGER"),
            bigquery.SchemaField("float", "FLOAT"),
            bigquery.SchemaField("boolean", "BOOLEAN"),
            bigquery.SchemaField(
                "record",
                "RECORD",
                fields=(
                    bigquery.SchemaField("string2", "STRING"),
                    bigquery.SchemaField("float", "FLOAT"),
                    bigquery.SchemaField("integer2", "INTEGER"),
                    bigquery.SchemaField("boolean2", "BOOLEAN"),
                ),
            ),
            bigquery.SchemaField(
                "array",
                "RECORD",
                mode="REPEATED",
                fields=(
                    bigquery.SchemaField("string3", "STRING"),
                    bigquery.SchemaField("integer3", "INTEGER"),
                ),
            ),
        )

        expectedResult = [
            {
                "name": "string",
                "type": "STRING",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "integer",
                "type": "INTEGER",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "float",
                "type": "FLOAT",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "boolean",
                "type": "BOOLEAN",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "record",
                "type": "RECORD",
                "description": None,
                "mode": "NULLABLE",
                "fields": [
                    {
                        "name": "string2",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "float",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "integer2",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "boolean2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "array",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "string3",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "integer3",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
        ]
        sa = []

        # print("showing each field")
        for bqi in schema2Dict:
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa.append(i)
        diff = DeepDiff(expectedResult, sa, ignore_order=True)
        self.assertEqual(
            diff,
            {},
            "Unexpected result in toDict expected nothing insteadest got {}".format(
                self.pp.pprint(diff)
            ),
        )

    def test_createschema(self):
        bqSchema = bqtools.create_schema(self.schemaTest1)
        expectedSchema = (
            bigquery.SchemaField(
                "array",
                "RECORD",
                mode="REPEATED",
                fields=(
                    bigquery.SchemaField("string3", "STRING"),
                    bigquery.SchemaField("integer3", "INTEGER"),
                ),
            ),
            bigquery.SchemaField("boolean", "BOOLEAN"),
            bigquery.SchemaField("float", "FLOAT"),
            bigquery.SchemaField("integer", "INTEGER"),
            bigquery.SchemaField(
                "record",
                "RECORD",
                fields=(
                    bigquery.SchemaField("string2", "STRING"),
                    bigquery.SchemaField("float", "FLOAT"),
                    bigquery.SchemaField("integer2", "INTEGER"),
                    bigquery.SchemaField("boolean2", "BOOLEAN"),
                ),
            ),
            bigquery.SchemaField("string", "STRING"),
        )

        # print("testing result")
        # self.pp.pprint(bqSchema)
        sa = []

        # print("showing each field")
        for bqi in bqSchema:
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa.append(i)
        # print("Schema as dict")
        # self.pp.pprint(sa)
        isa = sa

        # print("Expected result")
        # self.pp.pprint(expectedSchema)
        sa = []

        # print("showing each expected field")
        for bqi in expectedSchema:
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa.append(i)
        # print("expected Schema as dict")
        diff = DeepDiff(isa, sa, ignore_order=True)
        # self.pp.pprint(diff)
        a = "Schema test1 schema does not match target {}".format(len(diff))
        self.assertEqual(diff, {}, a)

    def test_createschema2(self):
        # print("Creating a new schema")

        bqSchema2 = bqtools.create_schema(self.schemaTest2)
        sa2 = []

        # print("showing each field schema2")
        for bqi in sorted(bqSchema2, key=lambda x: x.name):
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa2.append(i)

        # print("Schema2 as dict")
        # self.pp.pprint(sa2)
        expectedSchema2 = [
            bigquery.SchemaField(
                "anotherarray",
                "RECORD",
                mode="REPEATED",
                fields=(
                    bigquery.SchemaField("test1", "INTEGER"),
                    bigquery.SchemaField("test2", "BOOLEAN"),
                ),
            ),
            bigquery.SchemaField(
                "array",
                "RECORD",
                mode="REPEATED",
                fields=(
                    bigquery.SchemaField("foo", "FLOAT"),
                    bigquery.SchemaField("integer3", "INTEGER"),
                    bigquery.SchemaField("string3", "STRING"),
                ),
            ),
            bigquery.SchemaField("integer", "INTEGER"),
            bigquery.SchemaField(
                "record",
                "RECORD",
                fields=(
                    bigquery.SchemaField("appended1", "STRING"),
                    bigquery.SchemaField("boolean2", "BOOLEAN"),
                    bigquery.SchemaField("float", "FLOAT"),
                    bigquery.SchemaField("string2", "STRING"),
                ),
            ),
            bigquery.SchemaField("string", "STRING"),
        ]
        sa = []
        for bqi in sorted(expectedSchema2, key=lambda x: x.name):
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa.append(i)

        diff = DeepDiff(sa, sa2, ignore_order=True)
        # self.pp.pprint(diff)
        a = "Schema test1 schema does not match target {}".format(diff)
        self.assertEqual(diff, {}, a)
        logger = logging.getLogger("testBQTools")

        evolved = bqtools.match_and_addtoschema(
            {"string": "hello"}, expectedSchema2, logger=logger
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 1"
        )
        evolved = bqtools.match_and_addtoschema(
            {"string": "hello", "integer": 52}, expectedSchema2, logger=logger
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 2"
        )
        evolved = bqtools.match_and_addtoschema(
            {"string": "hello", "integer": 52, "record": {}},
            expectedSchema2,
            logger=logger,
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 3"
        )
        evolved = bqtools.match_and_addtoschema(
            {"string": "hello", "integer": 52, "record": {"string2": "hello2"}},
            expectedSchema2,
            logger=logger,
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 4"
        )
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
            },
            expectedSchema2,
            logger=logger,
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 6"
        )

        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [],
            },
            expectedSchema2,
            logger=logger,
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 7"
        )
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [{"string3": "hello"}],
            },
            expectedSchema2,
            logger=logger,
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 8"
        )
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [{"string3": "hello", "integer3": 42}],
            },
            expectedSchema2,
            logger=logger,
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 9"
        )
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [{"string3": "hello", "integer3": 42, "foo": 3.141}],
            },
            expectedSchema2,
            logger=logger,
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 10"
        )
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [
                    {"string3": "hello", "integer3": 42, "foo": 3.141},
                    {"integer3": 42, "foo": 3.141},
                ],
            },
            expectedSchema2,
            logger=logger,
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 11"
        )
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [
                    {"string3": "hello", "integer3": 42, "foo": 3.141},
                    {"integer3": 42, "foo": 3.141},
                ],
                "anotherarray": [
                    {"test1": 52, "test2": False},
                    {"test1": 52, "test2": True},
                ],
            },
            expectedSchema2,
            logger=logger,
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 12"
        )

        # evolve tests bbelow prepare baseline
        copyoforigschema = list(expectedSchema2)
        savedSchema = copy.deepcopy(copyoforigschema)

        sa = []
        for bqi in sorted(copyoforigschema, key=lambda x: x.name):
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa.append(i)

        # Evolutio test 1
        # add some stuff 2 layers down in an array
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [
                    {"string3": "hello", "integer3": 42, "foo": 3.141},
                    {"integer3": 42, "foo": 3.141},
                ],
                "anotherarray": [
                    {"test1": 52, "test2": False},
                    {
                        "test1": 52,
                        "test2": True,
                        # added
                        "fred": "I am an evolved string",
                        "iamanotherevolve": 32,
                    },
                ],
            },
            copyoforigschema,
            logger=logger,
        )
        self.assertEqual(
            evolved, True, "Expected evolve but got no evolve False for evolve test 13"
        )

        sa2 = []
        for bqi in copyoforigschema:
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa2.append(i)

        expected_sa2 = [
            {
                "name": "anotherarray",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "fred",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "iamanotherevolve",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "test1",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "test2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "array",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "foo",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "integer3",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string3",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "integer",
                "type": "INTEGER",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "record",
                "type": "RECORD",
                "description": None,
                "mode": "NULLABLE",
                "fields": [
                    {
                        "name": "appended1",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "boolean2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "float",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string2",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "string",
                "type": "STRING",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
        ]
        diff = DeepDiff(expected_sa2, sa2, ignore_order=True)
        diff = dict(diff)

        print(
            "============================================ evolve test 1 diff start  "
            "===================================="
        )
        print("Patched schema diff {} change{}".format(self.pp.pformat(diff), evolved))
        print(
            "============================================ evolve test 1 diff end  "
            "===================================="
        )

        self.assertEqual(
            {},
            diff,
            "Schema evolution not as expected {}".format(self.pp.pformat(diff)),
        )
        # Evolution test 2
        #  this just adds a fiedl at top level
        copyoforigschema = copy.deepcopy(savedSchema)
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                # new field here
                "hellomike": 3.1415926,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [
                    {"string3": "hello", "integer3": 42, "foo": 3.141},
                    {"integer3": 42, "foo": 3.141},
                ],
                "anotherarray": [
                    {"test1": 52, "test2": False},
                    {"test1": 52, "test2": True},
                ],
            },
            copyoforigschema,
            logger=logger,
        )
        self.assertEqual(
            evolved, True, "Expected evolve but got no evolve False for evolve test 14"
        )

        sa2 = []
        for bqi in sorted(copyoforigschema, key=lambda x: x.name):
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa2.append(i)

        expected_result_sa2 = [
            {
                "name": "anotherarray",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "test1",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "test2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "array",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "foo",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "integer3",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string3",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "hellomike",
                "type": "FLOAT",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "integer",
                "type": "INTEGER",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "record",
                "type": "RECORD",
                "description": None,
                "mode": "NULLABLE",
                "fields": [
                    {
                        "name": "appended1",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "boolean2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "float",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string2",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "string",
                "type": "STRING",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
        ]
        diff = DeepDiff(expected_result_sa2, sa2, ignore_order=True)

        print(
            "============================================ evolve test 2 diff start  "
            "===================================="
        )
        print("Patched schema diff {} change{}".format(self.pp.pformat(diff), evolved))
        print(
            "============================================ evolve test 2 diff end  "
            "===================================="
        )

        self.assertEqual(
            {},
            diff,
            "Schema evolution not as expected {}".format(self.pp.pformat(diff)),
        )

        # Evolution test 3
        # this is an object with root schema evolution
        # Plus child objects with 2 different changes in them
        # plus another with both
        copyoforigschema = copy.deepcopy(savedSchema)
        new_schema = {
            "string": "hello",
            "integer": 52,
            "hellomike": 3.1415926,
            "record": {
                "string2": "hello2",
                "float": 1.3,
                "boolean2": False,
                "appended1": "another string",
            },
            "array": [
                {"string3": "hello", "integer3": 42, "foo": 3.141},
                {"integer3": 42, "foo": 3.141},
            ],
            "anotherarray": [
                {
                    "test1": 52,
                    "test2": False,
                    # added fred
                    "fred": "I am an evolution",
                },
                {
                    "test1": 52,
                    "test2": True,
                    # add iamanotherevolution
                    "iamanotherevolution": 1.3,
                },
                {
                    "test1": 52,
                    "test2": True,
                    "iamanotherevolution": 1.3,
                    "fred": "I am same previous " "evolution",
                },
            ],
        }
        evolved = bqtools.match_and_addtoschema(
            new_schema,
            copyoforigschema,
            logger=logger,
        )
        self.assertEqual(
            evolved, True, "Expected evolve but got no evolve False for evolve test 14"
        )

        sa2 = []
        for bqi in sorted(copyoforigschema, key=lambda x: x.name):
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa2.append(i)

        expected_result_sa2 = [
            {
                "name": "anotherarray",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "test1",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "test2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "fred",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "iamanotherevolution",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "array",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "foo",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "integer3",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string3",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "hellomike",
                "type": "FLOAT",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "integer",
                "type": "INTEGER",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "record",
                "type": "RECORD",
                "description": None,
                "mode": "NULLABLE",
                "fields": [
                    {
                        "name": "appended1",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "boolean2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "float",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string2",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "string",
                "type": "STRING",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
        ]
        diff = DeepDiff(expected_result_sa2, sa2, ignore_order=True)

        print(
            "============================================ evolve test 3 diff start  "
            "===================================="
        )
        print("Patched schema diff {} change{}".format(self.pp.pformat(diff), evolved))
        print(
            "============================================ evolve test 3 diff end  "
            "===================================="
        )

        self.assertEqual(
            {},
            diff,
            "Schema evolution not as expected {}".format(self.pp.pformat(diff)),
        )
        # Evolution test 4
        # this is an object with root schema evolution
        # Plus child objects with 2 different changes in them
        copyoforigschema = copy.deepcopy(savedSchema)
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "hellomike": 3.1415926,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [
                    {"string3": "hello", "integer3": 42, "foo": 3.141},
                    {"integer3": 42, "foo": 3.141},
                ],
                "anotherarray": [
                    {"test1": 52, "test2": False, "fred": "I am an evolution"},
                    {"test1": 52, "test2": True, "iamanotherevolution": 1.3},
                ],
            },
            copyoforigschema,
            logger=logger,
        )
        self.assertEqual(
            evolved, True, "Expected evolve but got no evolve False for evolve test 14"
        )

        sa2 = []
        for bqi in copyoforigschema:
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa2.append(i)

        expected_sa2 = [
            {
                "name": "anotherarray",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "test1",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "test2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "fred",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "iamanotherevolution",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "array",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "foo",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "integer3",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string3",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "integer",
                "type": "INTEGER",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "record",
                "type": "RECORD",
                "description": None,
                "mode": "NULLABLE",
                "fields": [
                    {
                        "name": "appended1",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "boolean2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "float",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string2",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "string",
                "type": "STRING",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "hellomike",
                "type": "FLOAT",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
        ]
        diff = DeepDiff(expected_sa2, sa2, ignore_order=True)

        print(
            "============================================ evolve test 4 diff start  "
            "===================================="
        )
        print("Patched schema diff {} change{}".format(self.pp.pformat(diff), evolved))
        print(
            "============================================ evolve test 4 diff end  "
            "===================================="
        )

        self.assertEqual(
            {},
            diff,
            "Schema evolution not as expected",
        )
        # Evolution test 5
        # add an array with strings an dno key this should fail
        copyoforigschema = copy.deepcopy(savedSchema)
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "hellomike": 3.1415926,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [
                    {"string3": "hello", "integer3": 42, "foo": 3.141},
                    {"integer3": 42, "foo": 3.141},
                ],
                "anotherarray": [
                    {"test1": 52, "test2": False, "fred": "I am an evolution"},
                    {"test1": 52, "test2": True, "iamanotherevolution": 1.3},
                    {
                        "test1": 52,
                        "test2": True,
                        "iamanotherevolution": 1.3,
                        "bill": ["hello", "fred", "break this"],
                    },
                ],
            },
            copyoforigschema,
            logger=logger,
        )
        self.assertEqual(
            evolved, True, "Expected evolve but got no evolve False for evolve test 14"
        )

        sa2 = []
        for bqi in sorted(copyoforigschema, key=lambda x: x.name):
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa2.append(i)

        expected_sa2 = [
            {
                "name": "anotherarray",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "bill",
                        "type": "RECORD",
                        "description": None,
                        "mode": "REPEATED",
                        "fields": [
                            {
                                "name": "value",
                                "type": "STRING",
                                "description": None,
                                "mode": "NULLABLE",
                                "fields": [],
                            }
                        ],
                    },
                    {
                        "name": "fred",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "iamanotherevolution",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "test1",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "test2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "array",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "foo",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "integer3",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string3",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "hellomike",
                "type": "FLOAT",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "integer",
                "type": "INTEGER",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "record",
                "type": "RECORD",
                "description": None,
                "mode": "NULLABLE",
                "fields": [
                    {
                        "name": "appended1",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "boolean2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "float",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string2",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "string",
                "type": "STRING",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
        ]
        diff = DeepDiff(expected_sa2, sa2, ignore_order=True)

        print(
            "============================================ evolve test 5 diff start  "
            "===================================="
        )
        print("Patched schema diff {} change{}".format(self.pp.pformat(diff), evolved))
        print(
            "============================================ evolve test 5 diff end  "
            "===================================="
        )

        self.assertEqual(
            {},
            diff,
            "Schema evolution not as expected",
        )

        # Evolution test 6
        # add an array with strings an dno key this should fail
        copyoforigschema = copy.deepcopy(savedSchema)
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "hellomike": 3.1415926,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [
                    {"string3": "hello", "integer3": 42, "foo": 3.141},
                    {"integer3": 42, "foo": 3.141},
                ],
                "anotherarray": [
                    {"test1": 52, "test2": False, "fred": "I am an evolution"},
                    {"test1": 52, "test2": True, "iamanotherevolution": 1.3},
                    {
                        "test1": 52,
                        "test2": True,
                        "iamanotherevolution": 1.3,
                        "bill": {},
                    },
                ],
            },
            copyoforigschema,
            logger=logger,
        )
        self.assertEqual(
            evolved, True, "Expected evolve but got no evolve False for evolve test 14"
        )

        sa2 = []
        for bqi in sorted(copyoforigschema, key=lambda x: x.name):
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa2.append(i)

        expected_sa2 = [
            {
                "name": "anotherarray",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "bill",
                        "type": "RECORD",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [
                            {
                                "name": "xxxDummySchemaAsNoneDefinedxxx",
                                "type": "STRING",
                                "description": None,
                                "mode": "NULLABLE",
                                "fields": [],
                            }
                        ],
                    },
                    {
                        "name": "fred",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "iamanotherevolution",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "test1",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "test2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "array",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "foo",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "integer3",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string3",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "hellomike",
                "type": "FLOAT",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "integer",
                "type": "INTEGER",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "record",
                "type": "RECORD",
                "description": None,
                "mode": "NULLABLE",
                "fields": [
                    {
                        "name": "appended1",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "boolean2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "float",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string2",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "string",
                "type": "STRING",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
        ]
        diff = DeepDiff(expected_sa2, sa2, ignore_order=True)

        print(
            "============================================ evolve test 6 diff start  "
            "===================================="
        )
        print("Patched schema diff {} change{}".format(self.pp.pformat(diff), evolved))
        print(
            "============================================ evolve test 6 diff end  "
            "===================================="
        )

        self.assertEqual(
            {},
            diff,
            "Schema evolution not as expected",
        )

    # def test_patchbare(self):
    #     startschema = bqtools.create_schema(self.schema2startnobare)
    #     resultschema = bqtools.create_schema(self.schemaTest2nonbare)
    #
    #     origobject = copy.deepcopy(self.schemaTest2bare)
    #
    #     evolved = bqtools.match_and_addtoschema(self.schemaTest2bare, startschema)
    #     self.assertEqual(evolved, True,
    #                      "Bare llist and multi dict evolution has not happened as expected")
    #     diff = DeepDiff(resultschema, startschema, ignore_order=True)
    #
    #     print(
    #         "============================================ mixed arrays added  diff start  "
    #         "====================================")
    #     print("Patched schema diff {} change{}".format(self.pp.pformat(diff), evolved))
    #     print(
    #         "============================================ mixed arrays added  diff end  "
    #         "====================================")

    def test_patch(self):
        bqSchema2 = bqtools.create_schema(self.schemaTest2)
        bqSchema = bqtools.create_schema(self.schemaTest1)

        sa = []

        for bqi in sorted(bqSchema, key=lambda x: x.name):
            i = bqtools.to_dict(bqi)
            sa.append(i)

        osa = copy.deepcopy(sa)

        change, pschema = bqtools.recurse_and_add_to_schema(bqSchema2, sa)
        diff = DeepDiff(pschema, osa, ignore_order=True)

        # patching never removes fields so expect additions
        # so after list of root[] should be one longer
        expectedDiff = {
            "iterable_item_removed": {
                "root[0]['fields'][2]": {
                    "name": "foo",
                    "type": "FLOAT",
                    "description": None,
                    "mode": "NULLABLE",
                    "fields": [],
                },
                "root[4]['fields'][4]": {
                    "name": "appended1",
                    "type": "STRING",
                    "description": None,
                    "mode": "NULLABLE",
                    "fields": [],
                },
                "root[6]": {
                    "name": "anotherarray",
                    "type": "RECORD",
                    "description": None,
                    "mode": "REPEATED",
                    "fields": [
                        {
                            "name": "test1",
                            "type": "INTEGER",
                            "description": None,
                            "mode": "NULLABLE",
                            "fields": [],
                        },
                        {
                            "name": "test2",
                            "type": "BOOLEAN",
                            "description": None,
                            "mode": "NULLABLE",
                            "fields": [],
                        },
                    ],
                },
            }
        }

        self.assertEqual(
            diff,
            expectedDiff,
            "Patch diff is not what is expected {}".format(self.pp.pformat(diff)),
        )
        self.assertEqual(
            change,
            True,
            "Patch diff change result {} is not what is expected {}".format(
                change, self.pp.pformat(diff)
            ),
        )

        bqSchema3 = bqtools.create_schema(self.schemaTest3)
        bqSchema4 = bqtools.create_schema(self.schemaTest4)

        sa2 = []

        for bqi in bqSchema3:
            i = bqtools.to_dict(bqi)
            sa2.append(i)

        osa = copy.deepcopy(sa2)

        change, pschema = bqtools.recurse_and_add_to_schema(bqSchema4, sa2)
        diff = DeepDiff(pschema, osa, ignore_order=True)
        print("Patched schema diff {} change{}".format(self.pp.pformat(diff), change))

    #        print("old {}".format(self.pp.pformat(osa)))
    #        print("new {}".format(self.pp.pformat(pschema)))

    def test_patch2(self):
        bqSchema2 = bqtools.create_schema(self.schemaTest2)
        bqSchema = bqtools.create_schema(self.schemaTest2)

        sa = []

        for bqi in bqSchema:
            i = bqtools.to_dict(bqi)
            sa.append(i)

        osa = copy.deepcopy(sa)

        change, pschema = bqtools.recurse_and_add_to_schema(bqSchema2, sa)
        diff = DeepDiff(pschema, osa, ignore_order=True)

        # patching never removes fields so expect additions
        # so after list of root[] should be one longer
        expectedDiff = {}

        self.assertEqual(
            diff,
            expectedDiff,
            "Patch diff is not what is expected {}".format(self.pp.pformat(diff)),
        )

        self.assertEqual(
            change,
            False,
            "Patch diff change result {} is not what is expected {}".format(
                change, self.pp.pformat(diff)
            ),
        )

        #        print("Patched schema diff {}".format(self.pp.pformat(diff)))
        #        print("old {}".format(self.pp.pformat(osa)))
        #        print("new {}".format(self.pp.pformat(pschema)))

        # resultant schema and objects shoulld loook like this
        self.schemaTest2nonbare = self.load_data("tests/schemaTest2nonbare.json")

        self.schemaTest4 = self.load_data("tests/schemaTest4.json")

        self.schemaTest3 = self.load_data("tests/schemaTest3.json")
        self.monsterSchema = self.load_data("tests/monsterSchema.json")

    def test_toDict2(self):
        schema2Dict = (
            bigquery.SchemaField("string", "STRING"),
            bigquery.SchemaField("integer", "INTEGER"),
            bigquery.SchemaField("float", "FLOAT"),
            bigquery.SchemaField("boolean", "BOOLEAN"),
            bigquery.SchemaField(
                "record",
                "RECORD",
                fields=(
                    bigquery.SchemaField("string2", "STRING"),
                    bigquery.SchemaField("float", "FLOAT"),
                    bigquery.SchemaField("integer2", "INTEGER"),
                    bigquery.SchemaField("boolean2", "BOOLEAN"),
                ),
            ),
            bigquery.SchemaField(
                "array",
                "RECORD",
                mode="REPEATED",
                fields=(
                    bigquery.SchemaField("string3", "STRING"),
                    bigquery.SchemaField("integer3", "INTEGER"),
                ),
            ),
        )

        expectedResult = [
            {
                "name": "string",
                "type": "STRING",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "integer",
                "type": "INTEGER",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "float",
                "type": "FLOAT",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "boolean",
                "type": "BOOLEAN",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "record",
                "type": "RECORD",
                "description": None,
                "mode": "NULLABLE",
                "fields": [
                    {
                        "name": "string2",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "float",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "integer2",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "boolean2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "array",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "string3",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "integer3",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
        ]
        sa = []

        # print("showing each field")
        for bqi in schema2Dict:
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa.append(i)
        diff = DeepDiff(expectedResult, sa, ignore_order=True)
        self.assertEqual(
            diff,
            {},
            "Unexpected result in toDict expected nothing insteadest got {}".format(
                self.pp.pprint(diff)
            ),
        )

    def test_createschema3(self):
        bqSchema = bqtools.create_schema(self.schemaTest1)
        expectedSchema = (
            bigquery.SchemaField("string", "STRING"),
            bigquery.SchemaField("integer", "INTEGER"),
            bigquery.SchemaField("float", "FLOAT"),
            bigquery.SchemaField("boolean", "BOOLEAN"),
            bigquery.SchemaField(
                "record",
                "RECORD",
                fields=(
                    bigquery.SchemaField("string2", "STRING"),
                    bigquery.SchemaField("float", "FLOAT"),
                    bigquery.SchemaField("integer2", "INTEGER"),
                    bigquery.SchemaField("boolean2", "BOOLEAN"),
                ),
            ),
            bigquery.SchemaField(
                "array",
                "RECORD",
                mode="REPEATED",
                fields=(
                    bigquery.SchemaField("string3", "STRING"),
                    bigquery.SchemaField("integer3", "INTEGER"),
                ),
            ),
        )

        # print("testing result")
        # self.pp.pprint(bqSchema)
        sa = []

        # print("showing each field")
        for bqi in bqSchema:
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa.append(i)
        # print("Schema as dict")
        # self.pp.pprint(sa)
        isa = sa

        # print("Expected result")
        # self.pp.pprint(expectedSchema)
        sa = []

        # print("showing each expected field")
        for bqi in expectedSchema:
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa.append(i)
        # print("expected Schema as dict")
        diff = DeepDiff(isa, sa, ignore_order=True)
        # self.pp.pprint(diff)
        a = "Schema test1 schema does not match target {}".format(len(diff))
        self.assertEqual(diff, {}, a)

    def test_createschema4(self):
        # print("Creating a new schema")

        bqSchema2 = bqtools.create_schema(self.schemaTest2)
        sa2 = []

        # print("showing each field schema2")
        for bqi in bqSchema2:
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa2.append(i)
        # print("Schema2 as dict")
        # self.pp.pprint(sa2)
        expectedSchema2 = [
            bigquery.SchemaField("string", "STRING"),
            bigquery.SchemaField("integer", "INTEGER"),
            bigquery.SchemaField(
                "record",
                "RECORD",
                fields=(
                    bigquery.SchemaField("string2", "STRING"),
                    bigquery.SchemaField("float", "FLOAT"),
                    bigquery.SchemaField("boolean2", "BOOLEAN"),
                    bigquery.SchemaField("appended1", "STRING"),
                ),
            ),
            bigquery.SchemaField(
                "array",
                "RECORD",
                mode="REPEATED",
                fields=(
                    bigquery.SchemaField("string3", "STRING"),
                    bigquery.SchemaField("integer3", "INTEGER"),
                    bigquery.SchemaField("foo", "FLOAT"),
                ),
            ),
            bigquery.SchemaField(
                "anotherarray",
                "RECORD",
                mode="REPEATED",
                fields=(
                    bigquery.SchemaField("test1", "INTEGER"),
                    bigquery.SchemaField("test2", "BOOLEAN"),
                ),
            ),
        ]
        sa = []
        for bqi in expectedSchema2:
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa.append(i)

        diff = DeepDiff(sa, sa2, ignore_order=True)
        # self.pp.pprint(diff)
        a = "Schema test1 schema does not match target {}".format(diff)
        self.assertEqual(diff, {}, a)
        logger = logging.getLogger("testBQTools")

        evolved = bqtools.match_and_addtoschema(
            {"string": "hello"}, expectedSchema2, logger=logger
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 1"
        )
        evolved = bqtools.match_and_addtoschema(
            {"string": "hello", "integer": 52}, expectedSchema2, logger=logger
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 2"
        )
        evolved = bqtools.match_and_addtoschema(
            {"string": "hello", "integer": 52, "record": {}},
            expectedSchema2,
            logger=logger,
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 3"
        )
        evolved = bqtools.match_and_addtoschema(
            {"string": "hello", "integer": 52, "record": {"string2": "hello2"}},
            expectedSchema2,
            logger=logger,
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 4"
        )
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
            },
            expectedSchema2,
            logger=logger,
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 6"
        )

        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [],
            },
            expectedSchema2,
            logger=logger,
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 7"
        )
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [{"string3": "hello"}],
            },
            expectedSchema2,
            logger=logger,
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 8"
        )
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [{"string3": "hello", "integer3": 42}],
            },
            expectedSchema2,
            logger=logger,
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 9"
        )
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [{"string3": "hello", "integer3": 42, "foo": 3.141}],
            },
            expectedSchema2,
            logger=logger,
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 10"
        )
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [
                    {"string3": "hello", "integer3": 42, "foo": 3.141},
                    {"integer3": 42, "foo": 3.141},
                ],
            },
            expectedSchema2,
            logger=logger,
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 11"
        )
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [
                    {"string3": "hello", "integer3": 42, "foo": 3.141},
                    {"integer3": 42, "foo": 3.141},
                ],
                "anotherarray": [
                    {"test1": 52, "test2": False},
                    {"test1": 52, "test2": True},
                ],
            },
            expectedSchema2,
            logger=logger,
        )
        self.assertEqual(
            evolved, False, "Expected no evolve but got evolve true evolve test 12"
        )

        # evolve tests bbelow prepare baseline
        copyoforigschema = list(expectedSchema2)
        savedSchema = copy.deepcopy(copyoforigschema)

        sa = []
        for bqi in sorted(copyoforigschema, key=lambda x: x.name):
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa.append(i)

        # Evolutio test 1
        # add some stuff 2 layers down in an array
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [
                    {"string3": "hello", "integer3": 42, "foo": 3.141},
                    {"integer3": 42, "foo": 3.141},
                ],
                "anotherarray": [
                    {"test1": 52, "test2": False},
                    {
                        "test1": 52,
                        "test2": True,
                        "fred": "I am an evolved string",
                        "iamanotherevolve": 32,
                    },
                ],
            },
            copyoforigschema,
            logger=logger,
        )
        self.assertEqual(
            evolved, True, "Expected evolve but got no evolve False for evolve test 13"
        )

        sa2 = []
        for bqi in sorted(copyoforigschema, key=lambda x: x.name):
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa2.append(i)

        expected_sa2 = [
            {
                "name": "anotherarray",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "fred",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "iamanotherevolve",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "test1",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "test2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "array",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "foo",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "integer3",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string3",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "integer",
                "type": "INTEGER",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "record",
                "type": "RECORD",
                "description": None,
                "mode": "NULLABLE",
                "fields": [
                    {
                        "name": "appended1",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "boolean2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "float",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string2",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "string",
                "type": "STRING",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
        ]
        diff = DeepDiff(expected_sa2, sa2, ignore_order=True)
        diff = dict(diff)

        print(
            "============================================ evolve test 1 diff start  "
            "===================================="
        )
        print("Patched schema diff {} change{}".format(self.pp.pformat(diff), evolved))
        print(
            "============================================ evolve test 1 diff end  "
            "===================================="
        )

        self.assertEqual(
            {},
            diff,
            "Schema evolution not as expected {}".format(self.pp.pformat(diff)),
        )
        # Evolution test 2
        #  this just adds a fiedl at top level
        copyoforigschema = copy.deepcopy(savedSchema)
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "hellomike": 3.1415926,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [
                    {"string3": "hello", "integer3": 42, "foo": 3.141},
                    {"integer3": 42, "foo": 3.141},
                ],
                "anotherarray": [
                    {"test1": 52, "test2": False},
                    {"test1": 52, "test2": True},
                ],
            },
            copyoforigschema,
            logger=logger,
        )
        self.assertEqual(
            evolved, True, "Expected evolve but got no evolve False for evolve test 14"
        )

        sa2 = []
        for bqi in sorted(copyoforigschema, key=lambda x: x.name):
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa2.append(i)

        expected_sa2 = [
            {
                "name": "anotherarray",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "test1",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "test2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "array",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "foo",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "integer3",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string3",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "hellomike",
                "type": "FLOAT",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "integer",
                "type": "INTEGER",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "record",
                "type": "RECORD",
                "description": None,
                "mode": "NULLABLE",
                "fields": [
                    {
                        "name": "appended1",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "boolean2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "float",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string2",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "string",
                "type": "STRING",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
        ]
        diff = DeepDiff(expected_sa2, sa2, ignore_order=True)

        print(
            "============================================ evolve test 2 diff start  "
            "===================================="
        )
        print("Patched schema diff {} change{}".format(self.pp.pformat(diff), evolved))
        print(
            "============================================ evolve test 2 diff end  "
            "===================================="
        )

        self.assertEqual(
            {},
            diff,
            "Schema evolution not as expected {}".format(self.pp.pformat(diff)),
        )

        # Evolution test 3
        # this is an object with root schema evolution
        # Plus child objects with 2 different changes in them
        # plus another with both
        copyoforigschema = copy.deepcopy(savedSchema)
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "hellomike": 3.1415926,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [
                    {"string3": "hello", "integer3": 42, "foo": 3.141},
                    {"integer3": 42, "foo": 3.141},
                ],
                "anotherarray": [
                    {"test1": 52, "test2": False, "fred": "I am an evolution"},
                    {"test1": 52, "test2": True, "iamanotherevolution": 1.3},
                    {
                        "test1": 52,
                        "test2": True,
                        "iamanotherevolution": 1.3,
                        "fred": "I am same previous " "evolution",
                    },
                ],
            },
            copyoforigschema,
            logger=logger,
        )
        self.assertEqual(
            evolved, True, "Expected evolve but got no evolve False for evolve test 14"
        )

        sa2 = []
        for bqi in sorted(copyoforigschema, key=lambda x: x.name):
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa2.append(i)
        expected_sa2 = [
            {
                "name": "anotherarray",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "test1",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "test2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "fred",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "iamanotherevolution",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "array",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "foo",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "integer3",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string3",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "hellomike",
                "type": "FLOAT",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "integer",
                "type": "INTEGER",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "record",
                "type": "RECORD",
                "description": None,
                "mode": "NULLABLE",
                "fields": [
                    {
                        "name": "appended1",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "boolean2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "float",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string2",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "string",
                "type": "STRING",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
        ]
        diff = DeepDiff(expected_sa2, sa2, ignore_order=True)

        print(
            "============================================ evolve test 3 diff start  "
            "===================================="
        )
        print("Patched schema diff {} change{}".format(self.pp.pformat(diff), evolved))
        print(
            "============================================ evolve test 3 diff end  "
            "===================================="
        )

        self.assertEqual(
            {},
            diff,
            "Schema evolution not as expected {}".format(self.pp.pformat(diff)),
        )
        # Evolution test 4
        # this is an object with root schema evolution
        # Plus child objects with 2 different changes in them
        copyoforigschema = copy.deepcopy(savedSchema)
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "hellomike": 3.1415926,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [
                    {"string3": "hello", "integer3": 42, "foo": 3.141},
                    {"integer3": 42, "foo": 3.141},
                ],
                "anotherarray": [
                    {"test1": 52, "test2": False, "fred": "I am an evolution"},
                    {"test1": 52, "test2": True, "iamanotherevolution": 1.3},
                ],
            },
            copyoforigschema,
            logger=logger,
        )
        self.assertEqual(
            evolved, True, "Expected evolve but got no evolve False for evolve test 14"
        )

        sa2 = []
        for bqi in sorted(copyoforigschema, key=lambda x: x.name):
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa2.append(i)

        expected_sa2 = [
            {
                "name": "anotherarray",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "fred",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "iamanotherevolution",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "test1",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "test2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "array",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "foo",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "integer3",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string3",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "hellomike",
                "type": "FLOAT",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "integer",
                "type": "INTEGER",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "record",
                "type": "RECORD",
                "description": None,
                "mode": "NULLABLE",
                "fields": [
                    {
                        "name": "appended1",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "boolean2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "float",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string2",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "string",
                "type": "STRING",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
        ]
        diff = DeepDiff(expected_sa2, sa2, ignore_order=True)

        print(
            "============================================ evolve test 4 diff start  "
            "===================================="
        )
        print("Patched schema diff {} change{}".format(self.pp.pformat(diff), evolved))
        print(
            "============================================ evolve test 4 diff end  "
            "===================================="
        )

        self.assertEqual(
            {},
            diff,
            "Schema evolution not as expected",
        )
        # Evolution test 5
        # add an array with strings an dno key this should fail
        copyoforigschema = copy.deepcopy(savedSchema)
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "hellomike": 3.1415926,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [
                    {"string3": "hello", "integer3": 42, "foo": 3.141},
                    {"integer3": 42, "foo": 3.141},
                ],
                "anotherarray": [
                    {"test1": 52, "test2": False, "fred": "I am an evolution"},
                    {"test1": 52, "test2": True, "iamanotherevolution": 1.3},
                    {
                        "test1": 52,
                        "test2": True,
                        "iamanotherevolution": 1.3,
                        "bill": ["hello", "fred", "break this"],
                    },
                ],
            },
            copyoforigschema,
            logger=logger,
        )
        self.assertEqual(
            evolved, True, "Expected evolve but got no evolve False for evolve test 14"
        )

        sa2 = []
        for bqi in sorted(copyoforigschema, key=lambda x: x.name):
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa2.append(i)

        expected_sa2 = [
            {
                "name": "anotherarray",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "bill",
                        "type": "RECORD",
                        "description": None,
                        "mode": "REPEATED",
                        "fields": [
                            {
                                "name": "value",
                                "type": "STRING",
                                "description": None,
                                "mode": "NULLABLE",
                                "fields": [],
                            }
                        ],
                    },
                    {
                        "name": "fred",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "iamanotherevolution",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "test1",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "test2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "array",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "foo",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "integer3",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string3",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "hellomike",
                "type": "FLOAT",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "integer",
                "type": "INTEGER",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "record",
                "type": "RECORD",
                "description": None,
                "mode": "NULLABLE",
                "fields": [
                    {
                        "name": "appended1",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "boolean2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "float",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string2",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "string",
                "type": "STRING",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
        ]
        diff = DeepDiff(expected_sa2, sa2, ignore_order=True)

        print(
            "============================================ evolve test 5 diff start  "
            "===================================="
        )
        print("Patched schema diff {} change{}".format(self.pp.pformat(diff), evolved))
        print(
            "============================================ evolve test 5 diff end  "
            "===================================="
        )

        self.assertEqual(
            {},
            diff,
            "Schema evolution not as expected",
        )

        # Evolution test 6
        # add an array with strings an dno key this should fail
        copyoforigschema = copy.deepcopy(savedSchema)
        evolved = bqtools.match_and_addtoschema(
            {
                "string": "hello",
                "integer": 52,
                "hellomike": 3.1415926,
                "record": {
                    "string2": "hello2",
                    "float": 1.3,
                    "boolean2": False,
                    "appended1": "another string",
                },
                "array": [
                    {"string3": "hello", "integer3": 42, "foo": 3.141},
                    {"integer3": 42, "foo": 3.141},
                ],
                "anotherarray": [
                    {"test1": 52, "test2": False, "fred": "I am an evolution"},
                    {"test1": 52, "test2": True, "iamanotherevolution": 1.3},
                    {
                        "test1": 52,
                        "test2": True,
                        "iamanotherevolution": 1.3,
                        "bill": {},
                    },
                ],
            },
            copyoforigschema,
            logger=logger,
        )
        self.assertEqual(
            evolved, True, "Expected evolve but got no evolve False for evolve test 14"
        )

        sa2 = []
        for bqi in sorted(copyoforigschema, key=lambda x: x.name):
            i = bqtools.to_dict(bqi)
            # self.pp.pprint(i)
            sa2.append(i)

        expected_sa2 = [
            {
                "name": "anotherarray",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "bill",
                        "type": "RECORD",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [
                            {
                                "name": "xxxDummySchemaAsNoneDefinedxxx",
                                "type": "STRING",
                                "description": None,
                                "mode": "NULLABLE",
                                "fields": [],
                            }
                        ],
                    },
                    {
                        "name": "fred",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "iamanotherevolution",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "test1",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "test2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "array",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "foo",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "integer3",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string3",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "hellomike",
                "type": "FLOAT",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "integer",
                "type": "INTEGER",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
            {
                "name": "record",
                "type": "RECORD",
                "description": None,
                "mode": "NULLABLE",
                "fields": [
                    {
                        "name": "appended1",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "boolean2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "float",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                    {
                        "name": "string2",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [],
                    },
                ],
            },
            {
                "name": "string",
                "type": "STRING",
                "description": None,
                "mode": "NULLABLE",
                "fields": [],
            },
        ]
        diff = DeepDiff(expected_sa2, sa2, ignore_order=True)

        print(
            "============================================ evolve test 6 diff start  "
            "===================================="
        )
        print("Patched schema diff {} change{}".format(self.pp.pformat(diff), evolved))
        print(
            "============================================ evolve test 6 diff end  "
            "===================================="
        )

        self.assertEqual(
            {},
            diff,
            "Schema evolution not as expected",
        )

    def test_patchbare(self):
        startschema = bqtools.create_schema(self.schema2startnobare)
        resultschema = bqtools.create_schema(self.schemaTest2nonbare)

        origobject = copy.deepcopy(self.schemaTest2bare)

        evolved = bqtools.match_and_addtoschema(self.schemaTest2bare, startschema)
        self.assertEqual(
            evolved,
            True,
            "Bare llist and multi dict evolution has not happened as expected",
        )
        diff = DeepDiff(resultschema, startschema, ignore_order=True)

        print(
            "============================================ mixed arrays added  diff start  "
            "===================================="
        )
        print("Patched schema diff {} change{}".format(self.pp.pformat(diff), evolved))
        print(
            "============================================ mixed arrays added  diff end  "
            "===================================="
        )

        bare_schema = bqtools.create_schema(origobject)
        views = bqtools.gen_diff_views(
            "foo", "ar", "bob", bare_schema, description="A test schema"
        )
        expected_views = [
            {
                "query": """#standardSQL
SELECT
    _PARTITIONTIME AS scantime,
    xxrownumbering.partRowNumber,
    ifnull(A1.foo,0.0) as `arrayfoo`,
    ifnull(A1.integer3,0) as `arrayinteger3`,
    ifnull(A1.string3,"None") as `arraystring3`,
    ifnull(A2,0) as intarray,
    ifnull(tabob.integer,0) as `integer`,
    ifnull(A3.a,"None") as `mixArraya`,
    ifnull(A3.b,"None") as `mixArrayb`,
    ifnull(A3.c,0) as `mixArrayc`,
    ifnull(A3.d,"None") as `mixArrayd`,
    ifnull(tabob.record.appended1,"None") as `recordappended1`,
    ifnull(tabob.record.boolean2,False) as `recordboolean2`,
    ifnull(tabob.record.float,0.0) as `recordfloat`,
    ifnull(tabob.record.string2,"None") as `recordstring2`,
    ifnull(tabob.string,"None") as `string`,
    ifnull(A4,"None") as stringarray
from `foo.ar.bob` as tabob
LEFT JOIN UNNEST(tabob.array) as A1
LEFT JOIN UNNEST(tabob.intarray) as A2
LEFT JOIN UNNEST(tabob.mixArray) as A3
LEFT JOIN UNNEST(tabob.stringarray) as A4
    JOIN (
      SELECT
        scantime,
        ROW_NUMBER() OVER(ORDER BY scantime) AS partRowNumber
      FROM (
        SELECT
          DISTINCT _PARTITIONTIME AS scantime,
        FROM
          `foo.ar.bob`)) AS xxrownumbering
    ON
      _PARTITIONTIME = xxrownumbering.scantime
    """  # noqa: W293
            },
            {
                "query": """#standardSQL
SELECT
  *
FROM (
  SELECT
    ifnull(earlier.scantime,
      later.scantime) AS scantime,
    CASE
      WHEN earlier.scantime IS NULL AND later.scantime IS NOT NULL THEN 1
      WHEN earlier.scantime IS NOT NULL
    AND later.scantime IS NULL THEN -1
    ELSE
    0
  END
    AS action,
    ARRAY((
      SELECT
        field
      FROM (
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "arrayfoo"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "arrayinteger3"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "arraystring3"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "intarray"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "integer"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "mixArraya"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "mixArrayb"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "mixArrayc"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "mixArrayd"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "recordappended1"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "recordboolean2"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "recordfloat"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "recordstring2"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "string"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "stringarray"
             ELSE CAST(null as string) END as field

            
            )
      WHERE
        field IS NOT NULL) ) AS updatedFields,
    ifnull(later.arrayfoo,
      earlier.arrayfoo) AS `arrayfoo`,
ifnull(later.arrayinteger3,
      earlier.arrayinteger3) AS `arrayinteger3`,
ifnull(later.arraystring3,
      earlier.arraystring3) AS `arraystring3`,
ifnull(later.intarray,
      earlier.intarray) AS `intarray`,
ifnull(later.integer,
      earlier.integer) AS `integer`,
ifnull(later.mixArraya,
      earlier.mixArraya) AS `mixArraya`,
ifnull(later.mixArrayb,
      earlier.mixArrayb) AS `mixArrayb`,
ifnull(later.mixArrayc,
      earlier.mixArrayc) AS `mixArrayc`,
ifnull(later.mixArrayd,
      earlier.mixArrayd) AS `mixArrayd`,
ifnull(later.recordappended1,
      earlier.recordappended1) AS `recordappended1`,
ifnull(later.recordboolean2,
      earlier.recordboolean2) AS `recordboolean2`,
ifnull(later.recordfloat,
      earlier.recordfloat) AS `recordfloat`,
ifnull(later.recordstring2,
      earlier.recordstring2) AS `recordstring2`,
ifnull(later.string,
      earlier.string) AS `string`,
ifnull(later.stringarray,
      earlier.stringarray) AS `stringarray`
  FROM 
     (#standardSQL
SELECT
    _PARTITIONTIME AS scantime,
    xxrownumbering.partRowNumber,
    ifnull(A1.foo,0.0) as `arrayfoo`,
    ifnull(A1.integer3,0) as `arrayinteger3`,
    ifnull(A1.string3,"None") as `arraystring3`,
    ifnull(A2,0) as intarray,
    ifnull(tabob.integer,0) as `integer`,
    ifnull(A3.a,"None") as `mixArraya`,
    ifnull(A3.b,"None") as `mixArrayb`,
    ifnull(A3.c,0) as `mixArrayc`,
    ifnull(A3.d,"None") as `mixArrayd`,
    ifnull(tabob.record.appended1,"None") as `recordappended1`,
    ifnull(tabob.record.boolean2,False) as `recordboolean2`,
    ifnull(tabob.record.float,0.0) as `recordfloat`,
    ifnull(tabob.record.string2,"None") as `recordstring2`,
    ifnull(tabob.string,"None") as `string`,
    ifnull(A4,"None") as stringarray
from `foo.ar.bob` as tabob
LEFT JOIN UNNEST(tabob.array) as A1
LEFT JOIN UNNEST(tabob.intarray) as A2
LEFT JOIN UNNEST(tabob.mixArray) as A3
LEFT JOIN UNNEST(tabob.stringarray) as A4
    JOIN (
      SELECT
        scantime,
        ROW_NUMBER() OVER(ORDER BY scantime) AS partRowNumber
      FROM (
        SELECT
          DISTINCT _PARTITIONTIME AS scantime,
        FROM
          `foo.ar.bob`)) AS xxrownumbering
    ON
      _PARTITIONTIME = xxrownumbering.scantime
    ) as later 
  FULL OUTER JOIN 
     (#standardSQL
SELECT
    _PARTITIONTIME AS scantime,
    xxrownumbering.partRowNumber,
    ifnull(A1.foo,0.0) as `arrayfoo`,
    ifnull(A1.integer3,0) as `arrayinteger3`,
    ifnull(A1.string3,"None") as `arraystring3`,
    ifnull(A2,0) as intarray,
    ifnull(tabob.integer,0) as `integer`,
    ifnull(A3.a,"None") as `mixArraya`,
    ifnull(A3.b,"None") as `mixArrayb`,
    ifnull(A3.c,0) as `mixArrayc`,
    ifnull(A3.d,"None") as `mixArrayd`,
    ifnull(tabob.record.appended1,"None") as `recordappended1`,
    ifnull(tabob.record.boolean2,False) as `recordboolean2`,
    ifnull(tabob.record.float,0.0) as `recordfloat`,
    ifnull(tabob.record.string2,"None") as `recordstring2`,
    ifnull(tabob.string,"None") as `string`,
    ifnull(A4,"None") as stringarray
from `foo.ar.bob` as tabob
LEFT JOIN UNNEST(tabob.array) as A1
LEFT JOIN UNNEST(tabob.intarray) as A2
LEFT JOIN UNNEST(tabob.mixArray) as A3
LEFT JOIN UNNEST(tabob.stringarray) as A4
    JOIN (
      SELECT
        scantime,
        ROW_NUMBER() OVER(ORDER BY scantime) AS partRowNumber
      FROM (
        SELECT
          DISTINCT _PARTITIONTIME AS scantime,
        FROM
          `foo.ar.bob`)) AS xxrownumbering
    ON
      _PARTITIONTIME = xxrownumbering.scantime
    
     -- avoid last row as full outer join this will attempt to find a row later
     -- that won't exist showing as a false delete
     WHERE 
    partRowNumber < (SELECT 
        MAX(partRowNumber)
    FROM (
      SELECT
        scantime,
        ROW_NUMBER() OVER(ORDER BY scantime) AS partRowNumber
      FROM (
        SELECT
          DISTINCT _PARTITIONTIME AS scantime,
        FROM
          `foo.ar.bob`)
    ))
) as earlier
  ON
    earlier.partRowNumber = later.partRowNumber -1
    AND earlier.arrayfoo = later.arrayfoo
AND earlier.arrayinteger3 = later.arrayinteger3
AND earlier.arraystring3 = later.arraystring3
AND earlier.intarray = later.intarray
AND earlier.integer = later.integer
AND earlier.mixArraya = later.mixArraya
AND earlier.mixArrayb = later.mixArrayb
AND earlier.mixArrayc = later.mixArrayc
AND earlier.mixArrayd = later.mixArrayd
AND earlier.recordappended1 = later.recordappended1
AND earlier.recordboolean2 = later.recordboolean2
AND earlier.recordfloat = later.recordfloat
AND earlier.recordstring2 = later.recordstring2
AND earlier.string = later.string
AND earlier.stringarray = later.stringarray
)
WHERE
  (action != 0 or array_length(updatedFields) > 0)"""  # noqa: W293
            },
            {
                "query": """#standardSQL
SELECT
    o.scantime as origscantime,
    l.scantime as laterscantime,
    CASE
    WHEN o.arrayfoo IS NULL THEN 'Added'
    WHEN l.arrayfoo IS NULL THEN 'Deleted'
    WHEN o.arrayfoo = l.arrayfoo AND o.arrayinteger3 = l.arrayinteger3 AND o.arraystring3 = l.arraystring3 AND o.intarray = l.intarray AND o.integer = l.integer AND o.mixArraya = l.mixArraya AND o.mixArrayb = l.mixArrayb AND o.mixArrayc = l.mixArrayc AND o.mixArrayd = l.mixArrayd AND o.recordappended1 = l.recordappended1 AND o.recordboolean2 = l.recordboolean2 AND o.recordfloat = l.recordfloat AND o.recordstring2 = l.recordstring2 AND o.string = l.string AND o.stringarray = l.stringarray THEN 'Same'
    ELSE 'Updated'
  END AS action,
    o.arrayfoo as origarrayfoo,
    l.arrayfoo as laterarrayfoo,
    case when o.arrayfoo = l.arrayfoo then 0 else 1 end as diffarrayfoo,
    o.arrayinteger3 as origarrayinteger3,
    l.arrayinteger3 as laterarrayinteger3,
    case when o.arrayinteger3 = l.arrayinteger3 then 0 else 1 end as diffarrayinteger3,
    o.arraystring3 as origarraystring3,
    l.arraystring3 as laterarraystring3,
    case when o.arraystring3 = l.arraystring3 then 0 else 1 end as diffarraystring3,
    o.intarray as origintarray,
    l.intarray as laterintarray,
    case when o.intarray = l.intarray then 0 else 1 end as diffintarray,
    o.integer as originteger,
    l.integer as laterinteger,
    case when o.integer = l.integer then 0 else 1 end as diffinteger,
    o.mixArraya as origmixArraya,
    l.mixArraya as latermixArraya,
    case when o.mixArraya = l.mixArraya then 0 else 1 end as diffmixArraya,
    o.mixArrayb as origmixArrayb,
    l.mixArrayb as latermixArrayb,
    case when o.mixArrayb = l.mixArrayb then 0 else 1 end as diffmixArrayb,
    o.mixArrayc as origmixArrayc,
    l.mixArrayc as latermixArrayc,
    case when o.mixArrayc = l.mixArrayc then 0 else 1 end as diffmixArrayc,
    o.mixArrayd as origmixArrayd,
    l.mixArrayd as latermixArrayd,
    case when o.mixArrayd = l.mixArrayd then 0 else 1 end as diffmixArrayd,
    o.recordappended1 as origrecordappended1,
    l.recordappended1 as laterrecordappended1,
    case when o.recordappended1 = l.recordappended1 then 0 else 1 end as diffrecordappended1,
    o.recordboolean2 as origrecordboolean2,
    l.recordboolean2 as laterrecordboolean2,
    case when o.recordboolean2 = l.recordboolean2 then 0 else 1 end as diffrecordboolean2,
    o.recordfloat as origrecordfloat,
    l.recordfloat as laterrecordfloat,
    case when o.recordfloat = l.recordfloat then 0 else 1 end as diffrecordfloat,
    o.recordstring2 as origrecordstring2,
    l.recordstring2 as laterrecordstring2,
    case when o.recordstring2 = l.recordstring2 then 0 else 1 end as diffrecordstring2,
    o.string as origstring,
    l.string as laterstring,
    case when o.string = l.string then 0 else 1 end as diffstring,
    o.stringarray as origstringarray,
    l.stringarray as laterstringarray,
    case when o.stringarray = l.stringarray then 0 else 1 end as diffstringarray
  FROM (SELECT
     *
  FROM
    `foo.ar.bobdb`
  WHERE
    scantime = (
    SELECT
      MAX(_PARTITIONTIME)
    FROM
      `foo.ar.bob`
    WHERE
      _PARTITIONTIME < (
      SELECT
        MAX(_PARTITIONTIME)
      FROM
        `foo.ar.bob`)
      AND
      _PARTITIONTIME < TIMESTAMP_SUB(CURRENT_TIMESTAMP(),INTERVAL 1 DAY) ) ) o
FULL OUTER JOIN (
  SELECT
     *
  FROM
    `foo.ar.bobdb`
  WHERE
    scantime =(
    SELECT
      MAX(_PARTITIONTIME)
    FROM
      `foo.ar.bob` )) l
ON
    l.arrayfoo = o.arrayfoo
    AND l.arrayinteger3=o.arrayinteger3
    AND l.arraystring3=o.arraystring3
    AND l.intarray=o.intarray
    AND l.integer=o.integer
    AND l.mixArraya=o.mixArraya
    AND l.mixArrayb=o.mixArrayb
    AND l.mixArrayc=o.mixArrayc
    AND l.mixArrayd=o.mixArrayd
    AND l.recordappended1=o.recordappended1
    AND l.recordboolean2=o.recordboolean2
    AND l.recordfloat=o.recordfloat
    AND l.recordstring2=o.recordstring2
    AND l.string=o.string
    AND l.stringarray=o.stringarray"""
            },
            {
                "query": """#standardSQL
SELECT
    o.scantime as origscantime,
    l.scantime as laterscantime,
    CASE
    WHEN o.arrayfoo IS NULL THEN 'Added'
    WHEN l.arrayfoo IS NULL THEN 'Deleted'
    WHEN o.arrayfoo = l.arrayfoo AND o.arrayinteger3 = l.arrayinteger3 AND o.arraystring3 = l.arraystring3 AND o.intarray = l.intarray AND o.integer = l.integer AND o.mixArraya = l.mixArraya AND o.mixArrayb = l.mixArrayb AND o.mixArrayc = l.mixArrayc AND o.mixArrayd = l.mixArrayd AND o.recordappended1 = l.recordappended1 AND o.recordboolean2 = l.recordboolean2 AND o.recordfloat = l.recordfloat AND o.recordstring2 = l.recordstring2 AND o.string = l.string AND o.stringarray = l.stringarray THEN 'Same'
    ELSE 'Updated'
  END AS action,
    o.arrayfoo as origarrayfoo,
    l.arrayfoo as laterarrayfoo,
    case when o.arrayfoo = l.arrayfoo then 0 else 1 end as diffarrayfoo,
    o.arrayinteger3 as origarrayinteger3,
    l.arrayinteger3 as laterarrayinteger3,
    case when o.arrayinteger3 = l.arrayinteger3 then 0 else 1 end as diffarrayinteger3,
    o.arraystring3 as origarraystring3,
    l.arraystring3 as laterarraystring3,
    case when o.arraystring3 = l.arraystring3 then 0 else 1 end as diffarraystring3,
    o.intarray as origintarray,
    l.intarray as laterintarray,
    case when o.intarray = l.intarray then 0 else 1 end as diffintarray,
    o.integer as originteger,
    l.integer as laterinteger,
    case when o.integer = l.integer then 0 else 1 end as diffinteger,
    o.mixArraya as origmixArraya,
    l.mixArraya as latermixArraya,
    case when o.mixArraya = l.mixArraya then 0 else 1 end as diffmixArraya,
    o.mixArrayb as origmixArrayb,
    l.mixArrayb as latermixArrayb,
    case when o.mixArrayb = l.mixArrayb then 0 else 1 end as diffmixArrayb,
    o.mixArrayc as origmixArrayc,
    l.mixArrayc as latermixArrayc,
    case when o.mixArrayc = l.mixArrayc then 0 else 1 end as diffmixArrayc,
    o.mixArrayd as origmixArrayd,
    l.mixArrayd as latermixArrayd,
    case when o.mixArrayd = l.mixArrayd then 0 else 1 end as diffmixArrayd,
    o.recordappended1 as origrecordappended1,
    l.recordappended1 as laterrecordappended1,
    case when o.recordappended1 = l.recordappended1 then 0 else 1 end as diffrecordappended1,
    o.recordboolean2 as origrecordboolean2,
    l.recordboolean2 as laterrecordboolean2,
    case when o.recordboolean2 = l.recordboolean2 then 0 else 1 end as diffrecordboolean2,
    o.recordfloat as origrecordfloat,
    l.recordfloat as laterrecordfloat,
    case when o.recordfloat = l.recordfloat then 0 else 1 end as diffrecordfloat,
    o.recordstring2 as origrecordstring2,
    l.recordstring2 as laterrecordstring2,
    case when o.recordstring2 = l.recordstring2 then 0 else 1 end as diffrecordstring2,
    o.string as origstring,
    l.string as laterstring,
    case when o.string = l.string then 0 else 1 end as diffstring,
    o.stringarray as origstringarray,
    l.stringarray as laterstringarray,
    case when o.stringarray = l.stringarray then 0 else 1 end as diffstringarray
  FROM (SELECT
     *
  FROM
    `foo.ar.bobdb`
  WHERE
    scantime = (
    SELECT
      MAX(_PARTITIONTIME)
    FROM
      `foo.ar.bob`
    WHERE
      _PARTITIONTIME < (
      SELECT
        MAX(_PARTITIONTIME)
      FROM
        `foo.ar.bob`)
      AND
      _PARTITIONTIME < TIMESTAMP_SUB(CURRENT_TIMESTAMP(),INTERVAL 7 DAY) ) ) o
FULL OUTER JOIN (
  SELECT
     *
  FROM
    `foo.ar.bobdb`
  WHERE
    scantime =(
    SELECT
      MAX(_PARTITIONTIME)
    FROM
      `foo.ar.bob` )) l
ON
    l.arrayfoo = o.arrayfoo
    AND l.arrayinteger3=o.arrayinteger3
    AND l.arraystring3=o.arraystring3
    AND l.intarray=o.intarray
    AND l.integer=o.integer
    AND l.mixArraya=o.mixArraya
    AND l.mixArrayb=o.mixArrayb
    AND l.mixArrayc=o.mixArrayc
    AND l.mixArrayd=o.mixArrayd
    AND l.recordappended1=o.recordappended1
    AND l.recordboolean2=o.recordboolean2
    AND l.recordfloat=o.recordfloat
    AND l.recordstring2=o.recordstring2
    AND l.string=o.string
    AND l.stringarray=o.stringarray"""
            },
            {
                "query": """#standardSQL
SELECT
    o.scantime as origscantime,
    l.scantime as laterscantime,
    CASE
    WHEN o.arrayfoo IS NULL THEN 'Added'
    WHEN l.arrayfoo IS NULL THEN 'Deleted'
    WHEN o.arrayfoo = l.arrayfoo AND o.arrayinteger3 = l.arrayinteger3 AND o.arraystring3 = l.arraystring3 AND o.intarray = l.intarray AND o.integer = l.integer AND o.mixArraya = l.mixArraya AND o.mixArrayb = l.mixArrayb AND o.mixArrayc = l.mixArrayc AND o.mixArrayd = l.mixArrayd AND o.recordappended1 = l.recordappended1 AND o.recordboolean2 = l.recordboolean2 AND o.recordfloat = l.recordfloat AND o.recordstring2 = l.recordstring2 AND o.string = l.string AND o.stringarray = l.stringarray THEN 'Same'
    ELSE 'Updated'
  END AS action,
    o.arrayfoo as origarrayfoo,
    l.arrayfoo as laterarrayfoo,
    case when o.arrayfoo = l.arrayfoo then 0 else 1 end as diffarrayfoo,
    o.arrayinteger3 as origarrayinteger3,
    l.arrayinteger3 as laterarrayinteger3,
    case when o.arrayinteger3 = l.arrayinteger3 then 0 else 1 end as diffarrayinteger3,
    o.arraystring3 as origarraystring3,
    l.arraystring3 as laterarraystring3,
    case when o.arraystring3 = l.arraystring3 then 0 else 1 end as diffarraystring3,
    o.intarray as origintarray,
    l.intarray as laterintarray,
    case when o.intarray = l.intarray then 0 else 1 end as diffintarray,
    o.integer as originteger,
    l.integer as laterinteger,
    case when o.integer = l.integer then 0 else 1 end as diffinteger,
    o.mixArraya as origmixArraya,
    l.mixArraya as latermixArraya,
    case when o.mixArraya = l.mixArraya then 0 else 1 end as diffmixArraya,
    o.mixArrayb as origmixArrayb,
    l.mixArrayb as latermixArrayb,
    case when o.mixArrayb = l.mixArrayb then 0 else 1 end as diffmixArrayb,
    o.mixArrayc as origmixArrayc,
    l.mixArrayc as latermixArrayc,
    case when o.mixArrayc = l.mixArrayc then 0 else 1 end as diffmixArrayc,
    o.mixArrayd as origmixArrayd,
    l.mixArrayd as latermixArrayd,
    case when o.mixArrayd = l.mixArrayd then 0 else 1 end as diffmixArrayd,
    o.recordappended1 as origrecordappended1,
    l.recordappended1 as laterrecordappended1,
    case when o.recordappended1 = l.recordappended1 then 0 else 1 end as diffrecordappended1,
    o.recordboolean2 as origrecordboolean2,
    l.recordboolean2 as laterrecordboolean2,
    case when o.recordboolean2 = l.recordboolean2 then 0 else 1 end as diffrecordboolean2,
    o.recordfloat as origrecordfloat,
    l.recordfloat as laterrecordfloat,
    case when o.recordfloat = l.recordfloat then 0 else 1 end as diffrecordfloat,
    o.recordstring2 as origrecordstring2,
    l.recordstring2 as laterrecordstring2,
    case when o.recordstring2 = l.recordstring2 then 0 else 1 end as diffrecordstring2,
    o.string as origstring,
    l.string as laterstring,
    case when o.string = l.string then 0 else 1 end as diffstring,
    o.stringarray as origstringarray,
    l.stringarray as laterstringarray,
    case when o.stringarray = l.stringarray then 0 else 1 end as diffstringarray
  FROM (SELECT
     *
  FROM
    `foo.ar.bobdb`
  WHERE
    scantime = (
    SELECT
      MAX(_PARTITIONTIME)
    FROM
      `foo.ar.bob`
    WHERE
      _PARTITIONTIME < (
      SELECT
        MAX(_PARTITIONTIME)
      FROM
        `foo.ar.bob`)
      AND
      _PARTITIONTIME < TIMESTAMP_SUB(CURRENT_TIMESTAMP(),INTERVAL 30 DAY) ) ) o
FULL OUTER JOIN (
  SELECT
     *
  FROM
    `foo.ar.bobdb`
  WHERE
    scantime =(
    SELECT
      MAX(_PARTITIONTIME)
    FROM
      `foo.ar.bob` )) l
ON
    l.arrayfoo = o.arrayfoo
    AND l.arrayinteger3=o.arrayinteger3
    AND l.arraystring3=o.arraystring3
    AND l.intarray=o.intarray
    AND l.integer=o.integer
    AND l.mixArraya=o.mixArraya
    AND l.mixArrayb=o.mixArrayb
    AND l.mixArrayc=o.mixArrayc
    AND l.mixArrayd=o.mixArrayd
    AND l.recordappended1=o.recordappended1
    AND l.recordboolean2=o.recordboolean2
    AND l.recordfloat=o.recordfloat
    AND l.recordstring2=o.recordstring2
    AND l.string=o.string
    AND l.stringarray=o.stringarray"""
            },
            {
                "query": """#standardSQL
SELECT
    o.scantime as origscantime,
    l.scantime as laterscantime,
    CASE
    WHEN o.arrayfoo IS NULL THEN 'Added'
    WHEN l.arrayfoo IS NULL THEN 'Deleted'
    WHEN o.arrayfoo = l.arrayfoo AND o.arrayinteger3 = l.arrayinteger3 AND o.arraystring3 = l.arraystring3 AND o.intarray = l.intarray AND o.integer = l.integer AND o.mixArraya = l.mixArraya AND o.mixArrayb = l.mixArrayb AND o.mixArrayc = l.mixArrayc AND o.mixArrayd = l.mixArrayd AND o.recordappended1 = l.recordappended1 AND o.recordboolean2 = l.recordboolean2 AND o.recordfloat = l.recordfloat AND o.recordstring2 = l.recordstring2 AND o.string = l.string AND o.stringarray = l.stringarray THEN 'Same'
    ELSE 'Updated'
  END AS action,
    o.arrayfoo as origarrayfoo,
    l.arrayfoo as laterarrayfoo,
    case when o.arrayfoo = l.arrayfoo then 0 else 1 end as diffarrayfoo,
    o.arrayinteger3 as origarrayinteger3,
    l.arrayinteger3 as laterarrayinteger3,
    case when o.arrayinteger3 = l.arrayinteger3 then 0 else 1 end as diffarrayinteger3,
    o.arraystring3 as origarraystring3,
    l.arraystring3 as laterarraystring3,
    case when o.arraystring3 = l.arraystring3 then 0 else 1 end as diffarraystring3,
    o.intarray as origintarray,
    l.intarray as laterintarray,
    case when o.intarray = l.intarray then 0 else 1 end as diffintarray,
    o.integer as originteger,
    l.integer as laterinteger,
    case when o.integer = l.integer then 0 else 1 end as diffinteger,
    o.mixArraya as origmixArraya,
    l.mixArraya as latermixArraya,
    case when o.mixArraya = l.mixArraya then 0 else 1 end as diffmixArraya,
    o.mixArrayb as origmixArrayb,
    l.mixArrayb as latermixArrayb,
    case when o.mixArrayb = l.mixArrayb then 0 else 1 end as diffmixArrayb,
    o.mixArrayc as origmixArrayc,
    l.mixArrayc as latermixArrayc,
    case when o.mixArrayc = l.mixArrayc then 0 else 1 end as diffmixArrayc,
    o.mixArrayd as origmixArrayd,
    l.mixArrayd as latermixArrayd,
    case when o.mixArrayd = l.mixArrayd then 0 else 1 end as diffmixArrayd,
    o.recordappended1 as origrecordappended1,
    l.recordappended1 as laterrecordappended1,
    case when o.recordappended1 = l.recordappended1 then 0 else 1 end as diffrecordappended1,
    o.recordboolean2 as origrecordboolean2,
    l.recordboolean2 as laterrecordboolean2,
    case when o.recordboolean2 = l.recordboolean2 then 0 else 1 end as diffrecordboolean2,
    o.recordfloat as origrecordfloat,
    l.recordfloat as laterrecordfloat,
    case when o.recordfloat = l.recordfloat then 0 else 1 end as diffrecordfloat,
    o.recordstring2 as origrecordstring2,
    l.recordstring2 as laterrecordstring2,
    case when o.recordstring2 = l.recordstring2 then 0 else 1 end as diffrecordstring2,
    o.string as origstring,
    l.string as laterstring,
    case when o.string = l.string then 0 else 1 end as diffstring,
    o.stringarray as origstringarray,
    l.stringarray as laterstringarray,
    case when o.stringarray = l.stringarray then 0 else 1 end as diffstringarray
  FROM (SELECT
     *
  FROM
    `foo.ar.bobdb`
  WHERE
    scantime = (
    SELECT
      MAX(_PARTITIONTIME)
    FROM
      `foo.ar.bob`
    WHERE
      _PARTITIONTIME < (
      SELECT
        MAX(_PARTITIONTIME)
      FROM
        `foo.ar.bob`)
      AND
      _PARTITIONTIME < TIMESTAMP_SUB(CURRENT_TIMESTAMP(),INTERVAL 14 DAY) ) ) o
FULL OUTER JOIN (
  SELECT
     *
  FROM
    `foo.ar.bobdb`
  WHERE
    scantime =(
    SELECT
      MAX(_PARTITIONTIME)
    FROM
      `foo.ar.bob` )) l
ON
    l.arrayfoo = o.arrayfoo
    AND l.arrayinteger3=o.arrayinteger3
    AND l.arraystring3=o.arraystring3
    AND l.intarray=o.intarray
    AND l.integer=o.integer
    AND l.mixArraya=o.mixArraya
    AND l.mixArrayb=o.mixArrayb
    AND l.mixArrayc=o.mixArrayc
    AND l.mixArrayd=o.mixArrayd
    AND l.recordappended1=o.recordappended1
    AND l.recordboolean2=o.recordboolean2
    AND l.recordfloat=o.recordfloat
    AND l.recordstring2=o.recordstring2
    AND l.string=o.string
    AND l.stringarray=o.stringarray"""
            },
        ]
        for i, vi in enumerate(views):
            self.assertEqual(
                vi["query"].strip(),
                expected_views[i]["query"].strip(),
                "Bare list diff  {}".format(i),
            )

    def test_patch3(self):
        bqSchema2 = bqtools.create_schema(self.schemaTest2)
        bqSchema = bqtools.create_schema(self.schemaTest1)

        sa = []

        for bqi in sorted(bqSchema, key=lambda x: x.name):
            i = bqtools.to_dict(bqi)
            sa.append(i)

        osa = copy.deepcopy(sa)

        change, pschema = bqtools.recurse_and_add_to_schema(bqSchema2, sa)
        diff = DeepDiff(pschema, osa, ignore_order=True)

        # patching never removes fields so expect additions
        # so after list of root[] should be one longer
        expectedDiff = {
            "iterable_item_removed": {
                "root[0]['fields'][2]": {
                    "name": "foo",
                    "type": "FLOAT",
                    "description": None,
                    "mode": "NULLABLE",
                    "fields": [],
                },
                "root[4]['fields'][4]": {
                    "name": "appended1",
                    "type": "STRING",
                    "description": None,
                    "mode": "NULLABLE",
                    "fields": [],
                },
                "root[6]": {
                    "name": "anotherarray",
                    "type": "RECORD",
                    "description": None,
                    "mode": "REPEATED",
                    "fields": [
                        {
                            "name": "test1",
                            "type": "INTEGER",
                            "description": None,
                            "mode": "NULLABLE",
                            "fields": [],
                        },
                        {
                            "name": "test2",
                            "type": "BOOLEAN",
                            "description": None,
                            "mode": "NULLABLE",
                            "fields": [],
                        },
                    ],
                },
            }
        }

        self.assertEqual(
            diff,
            expectedDiff,
            "Patch diff is not what is expected {}".format(self.pp.pformat(diff)),
        )
        self.assertEqual(
            change,
            True,
            "Patch diff change result {} is not what is expected {}".format(
                change, self.pp.pformat(diff)
            ),
        )

        bqSchema3 = bqtools.create_schema(self.schemaTest3)
        bqSchema4 = bqtools.create_schema(self.schemaTest4)

        sa2 = []

        for bqi in bqSchema3:
            i = bqtools.to_dict(bqi)
            sa2.append(i)

        osa = copy.deepcopy(sa2)

        change, pschema = bqtools.recurse_and_add_to_schema(bqSchema4, sa2)
        diff = DeepDiff(pschema, osa, ignore_order=True)
        print("Patched schema diff {} change{}".format(self.pp.pformat(diff), change))

    #        print("old {}".format(self.pp.pformat(osa)))
    #        print("new {}".format(self.pp.pformat(pschema)))

    def test_compile(self):
        dataset = MockDataset("a", "b")
        datasetav = MockDataset("a", "c")
        # datasetin = MockDataset("a", "a")
        datasetav2 = MockDataset("b", "c")

        """
        graphviz  http://www.webgraphviz.com/
        to visualize what this does
        digraph G {
          "a.b.z"
          "a.b.x"
          "a.c.x" -> "a.b.x"
          "a.c.x2"-> "a.b.z"
          "a.c.x2"-> "a.b.x"
          "b.c.x3" -> "a.b.z" 
          "b.c.x3" -> "a.c.x2" 
          "a.c.x4" -> "a.b.z"
          "a.c.x4" -> "a.c.x"
          "a.c.x4" -> "b.c.x3"
        }
        """

        compiler = bqtools.ViewCompiler()
        # tranche 0 a.b.z
        compiler.add_view_to_process(
            dataset,
            "z",
            """#standardSQL
select 1 
from `a.a.input1`""",
        )
        # tranche 0 a.b.x
        compiler.add_view_to_process(
            dataset,
            "x",
            """#standardSQL
select 1 
from `a.a.input2`
where 1=0""",
        )
        # tranche 1 a.c.x
        compiler.add_view_to_process(
            datasetav,
            "x",
            """#standardSQL
select 1 
from `a.b.x`
where 1=0""",
        )
        # tranche 1 a.c.x2
        compiler.add_view_to_process(
            datasetav,
            "x2",
            """#standardSQL
select 1 
from `a.b.z`
join `a.b.x`
where 1=0""",
        )
        # tranche 2 b.c.x3
        compiler.add_view_to_process(
            datasetav2,
            "x3",
            """#standardSQL
select 1 
from `a.b.z`
join `a.c.x2`
where 1=0""",
        )
        # tranches 3 a.c.x4
        compiler.add_view_to_process(
            datasetav,
            "x4",
            """#standardSQL
select 1 
from `a.b.z`
join `a.c.x`
join `b.c.x3`
where 1=0""",
        )
        tranches = []
        for view_tranche in compiler.view_tranche:
            tranches.append(view_tranche)

        self.assertEqual(
            len(tranches), 4, "Unexpcted number of uncompiled view tranches"
        )
        self.assertEqual(len(tranches[0]), 2, "Unexpected number of tranche 0 views")
        self.assertEqual(
            "a.b.z" in tranches[0], True, "Unexpected view a.b.z missing from tranche 0"
        )
        self.assertEqual(
            "a.b.x" in tranches[0], True, "Unexpected view a.b.x missing from tranche 0"
        )
        self.assertEqual(len(tranches[1]), 2, "Unexpected number of tranche 1 views")
        self.assertEqual(
            "a.c.x" in tranches[1], True, "Unexpected view a.c.x missing from tranche 1"
        )
        self.assertEqual(
            "a.c.x2" in tranches[1],
            True,
            "Unexpected view a.c.x2 missing from tranche 1",
        )
        self.assertEqual(len(tranches[2]), 1, "Unexpected number of tranche 2 views")
        self.assertEqual(
            "b.c.x3" in tranches[2],
            True,
            "Unexpected view b.c.x3missing from tranche 2",
        )
        self.assertEqual(len(tranches[3]), 1, "Unexpected number of tranche 2 views")
        self.assertEqual(
            "a.c.x4" in tranches[3],
            True,
            "Unexpected view a.c.x4 missing from tranche 2",
        )

        compiler.compile_views()

        for view_tranche in compiler.view_tranche:
            for view in compiler.view_in_tranche(view_tranche):
                pass

    def test_patch5(self):
        bqSchema2 = bqtools.create_schema(self.schemaTest2)
        bqSchema = bqtools.create_schema(self.schemaTest2)

        sa = []

        for bqi in bqSchema:
            i = bqtools.to_dict(bqi)
            sa.append(i)

        osa = copy.deepcopy(sa)

        change, pschema = bqtools.recurse_and_add_to_schema(bqSchema2, sa)
        diff = DeepDiff(pschema, osa, ignore_order=True)

        # patching never removes fields so expect additions
        # so after list of root[] should be one longer
        expectedDiff = {}

        self.assertEqual(
            diff,
            expectedDiff,
            "Patch diff is not what is expected {}".format(self.pp.pformat(diff)),
        )

        self.assertEqual(
            change,
            False,
            "Patch diff change result {} is not what is expected {}".format(
                change, self.pp.pformat(diff)
            ),
        )

    #        print("Patched schema diff {}".format(self.pp.pformat(diff)))
    #        print("old {}".format(self.pp.pformat(osa)))
    #        print("new {}".format(self.pp.pformat(pschema)))

    def test_sync(self):
        logging.basicConfig(level=logging.INFO)

        # get target datasets ready uses app default credentials
        have_credentials = False
        try:
            bqclient = bigquery.Client()
            have_credentials = True
        except google.auth.exceptions.DefaultCredentialsError:
            pass

        if not have_credentials:
            return

        stclient = storage.Client()

        # will use default project and public datsets for testing
        destination_project = bqclient.project

        # going to copy data from various datasets in bigquery-public-data project
        # each destination will be of the form bqsynctest_<region>_<orignaldatasetname>
        # in region - will be replaced with _ to make valid dataset nae
        # as all public data is in us we will need for cross region a us bucket
        # and a target region bucket
        # tests are in region i.e. us to us
        # us to eu
        # us to europe-west2
        # bucket names will be created if they do not exist of
        # bqsynctest_<projectid>_<region>
        # eac  bucket will have a 1 day lifecycle added
        # source will be picked with various source attribute types, partitioning and clustering
        # strategy
        # success is tables are copied no errors in extract, load or copy
        # not tale numbers may vary
        # at end the test datasets will be deleted the buckets will remain
        # this as bucket names remain reserved for sometime after deletion
        test_buckets = []

        usbucket = "bqsynctest_{}_us".format(destination_project)
        test_buckets.append({"name": usbucket, "region": "us"})
        eubucket = "bqsynctest_{}_eu".format(destination_project)
        test_buckets.append({"name": eubucket, "region": "eu"})
        eu2bucket = "bqsynctest_{}_europe-west-2".format(destination_project)
        test_buckets.append({"name": eu2bucket, "region": "europe-west2"})

        logging.info(
            "Checking buckets for bqsync tests exist in right regions and with lifecycle rules..."
        )

        # loop through test bucket if they do not exist create in the right region and add
        # #lifecycle rule
        # if they do exist check they are in right region and have the expected lifecycle rule
        for bucket_dict in test_buckets:
            bucket = None
            try:
                bucket = stclient.get_bucket(bucket_dict["name"])
            except exceptions.NotFound:
                bucket_ref = storage.Bucket(stclient, name=bucket_dict["name"])
                bucket_ref.location = bucket_dict["region"]
                storage.Bucket.create(bucket_ref, stclient)
                bucket = stclient.get_bucket(bucket_dict["name"])
            rules = bucket.lifecycle_rules
            nrules = []
            found1daydeletrule = False
            for rule in rules:
                if isinstance(rule, dict):
                    if (
                        "condition" in rule
                        and "age" in rule["condition"]
                        and rule["condition"]["age"] == 1
                        and "isLive" in rule["condition"]
                        and rule["condition"]["isLive"]
                    ):
                        found1daydeletrule = True
                nrules.append(rule)
            if not found1daydeletrule:
                nrules.append(
                    {
                        "action": {"type": "Delete"},
                        "condition": {"age": 1, "isLive": True},
                    }
                )
            bucket.lifecycle_rules = nrules
            bucket.update(stclient)

        # starting datsets to test with form project bigquery-public-data
        # along with each entry is list of tables and length of maximum days for day partition
        test_source_configs = []

        # small dataset good to start tests basic types
        test_source_configs.append(
            {
                "description": "small dataset good to start tests basic types",
                "dataset_name": "fcc_political_ads",
                "table_filter_regexp": [
                    "broadcast_tv_radio_station",
                    "content_info",
                    "file_history",
                    "file_record",
                ],
                "max_last_days": 365,
            }
        )
        # small dataset good to start tests basic types
        test_source_configs.append(
            {
                "description": "date partitioned 1 date type field",
                "dataset_name": "wikipedia",
                "table_filter_regexp": ["wikidata"],
                "max_last_days": None,
            }
        )
        # a table with geography data type
        test_source_configs.append(
            {
                "description": "a table with geography data type",
                "dataset_name": "faa",
                "table_filter_regexp": ["us_airports"],
                "max_last_days": 365,
            }
        )
        # a dataset with a day partitioned table with  clustering
        # not using a specific partition column name so  just ingest time
        test_source_configs.append(
            {
                "description": "a dataset with a day partitioned table with  clustering not using "
                "a specific partition column name so  just ingest time",
                "dataset_name": "new_york_subway",
                "table_filter_regexp": ["geo_nyc_borough_boundaries"],
                "max_last_days": 365,
            }
        )
        # a dataset with view referencing it self to demo simple view copying
        test_source_configs.append(
            {
                "description": "a dataset with view referencing it self to demo simple view "
                "copying",
                "dataset_name": "noaa_goes16",
                "table_filter_regexp": [".*"],
                "max_last_days": 365,
            }
        )
        # a dataset with functions only
        test_source_configs.append(
            {
                "description": "a dataset with functions only",
                "dataset_name": "persistent_udfs",
                "table_filter_regexp": [".*"],
                "max_last_days": 365,
            }
        )
        # a dataset with nested table example and a model
        # models will fail
        test_source_configs.append(
            {
                "description": "a dataset with nested table example and a model",
                "dataset_name": "samples",
                "table_filter_regexp": ["github_nested", "model"],
                "max_last_days": 365,
            }
        )
        # a dataset with day partioned no clustering using natural load time
        test_source_configs.append(
            {
                "description": "a dataset with day partioned no clustering using natural load time",
                "dataset_name": "sec_quarterly_financials",
                "table_filter_regexp": [".*"],
                "max_last_days": 365 * 3,
            }
        )
        # a dataset with a day partitioned table with clustering
        # using a specific partition column name so not just ingest time
        # has repetade basic types
        # note this shows the issue of bq nit correctly supporting avro logical types
        # https://issuetracker.google.com/issues/35905894 will fail until resolved
        test_source_configs.append(
            {
                "description": "a dataset with a day partitioned table with clustering using a "
                "specific partition column name so not just ingest time",
                "dataset_name": "human_genome_variants",
                "table_filter_regexp": [
                    "platinum_genomes_deepvariant_variants_20180823"
                ],
                "max_last_days": None,
            }
        )
        test_source_configs = []
        test_destination_datasets_list = []
        for src_destination in test_source_configs:
            tests = []
            # set up local us test
            destdatset = "bqsynctest_{}_{}".format(
                "US", src_destination["dataset_name"]
            ).replace("-", "_")
            tests.append(
                {
                    "subtest": "us intra region",
                    "destdataset": destdatset,
                    "destregion": "US",
                }
            )
            test_destination_datasets_list.append(destdatset)
            # set up us to eu test
            destdatset = "bqsynctest_{}_{}".format(
                "EU", src_destination["dataset_name"]
            ).replace("-", "_")
            tests.append(
                {
                    "subtest": "us to eu cross region",
                    "destdataset": destdatset,
                    "destregion": "EU",
                    "dstbucket": eubucket,
                }
            )
            test_destination_datasets_list.append(destdatset)
            # set up us to europe-west2 test
            # set up us to eu test
            destdatset = "bqsynctest_{}_{}".format(
                "europe-west2", src_destination["dataset_name"]
            ).replace("-", "_")
            tests.append(
                {
                    "subtest": "us to eu cross region",
                    "destdataset": destdatset,
                    "destregion": "europe-west2",
                    "dstbucket": eu2bucket,
                }
            )
            test_destination_datasets_list.append(destdatset)
            src_destination["tests"] = tests

        logging.info(
            "Checking daatsets for bqsync tests exist in right regions and if exist empty them "
            "i.e. delete and recreate them..."
        )
        for datasetname in test_destination_datasets_list:
            dataset_ref = bqclient.dataset(datasetname)
            if bqtools.dataset_exists(bqclient, dataset_ref):
                bqclient.delete_dataset(
                    bqclient.get_dataset(dataset_ref), delete_contents=True
                )

        # for each source run sub tests
        logging.info("Staring tests...")
        # uncomment below if sync tests not required
        # test_source_configs =[]
        for test_config in test_source_configs:
            # run sub test basically an initial copy followed by
            # 2nd copy if no data latter should do nothing
            for dstconfig in test_config["tests"]:
                # create an empty dataset
                dataset_ref = bqclient.dataset(dstconfig["destdataset"])
                dataset = bigquery.Dataset(dataset_ref)
                dataset.location = dstconfig["destregion"]
                dataset = bqclient.create_dataset(dataset)

                # create initial sync
                # as source is all in US if not us must need buckets
                synctest = None
                if dstconfig["destregion"] == "US":
                    synctest = bqtools.MultiBQSyncCoordinator(
                        ["bigquery-public-data.{}".format(test_config["dataset_name"])],
                        ["{}.{}".format(destination_project, dstconfig["destdataset"])],
                        remove_deleted_tables=True,
                        copy_data=True,
                        copy_types=["TABLE", "VIEW", "ROUTINE", "MODEL"],
                        check_depth=0,
                        table_view_filter=test_config["table_filter_regexp"],
                        table_or_views_to_exclude=[],
                        latest_date=None,
                        days_before_latest_day=test_config["max_last_days"],
                        day_partition_deep_check=False,
                        analysis_project=destination_project,
                    )
                else:
                    synctest = bqtools.MultiBQSyncCoordinator(
                        ["bigquery-public-data.{}".format(test_config["dataset_name"])],
                        ["{}.{}".format(destination_project, dstconfig["destdataset"])],
                        srcbucket=usbucket,
                        dstbucket=dstconfig["dstbucket"],
                        remove_deleted_tables=True,
                        copy_data=True,
                        copy_types=["TABLE", "VIEW", "ROUTINE", "MODEL"],
                        check_depth=0,
                        table_view_filter=test_config["table_filter_regexp"],
                        table_or_views_to_exclude=[],
                        latest_date=None,
                        days_before_latest_day=test_config["max_last_days"],
                        day_partition_deep_check=False,
                        analysis_project=destination_project,
                    )
                synctest.sync()
                self.assertEqual(
                    True,
                    True,
                    "Initial Sync {} {} from bigquery-public-data..{} with {}.{}  completed".format(
                        test_config["description"],
                        dstconfig["subtest"],
                        test_config["dataset_name"],
                        destination_project,
                        dstconfig["destdataset"],
                    ),
                )
                synctest.reset_stats()
                synctest.sync()
                self.assertEqual(
                    synctest.tables_avoided,
                    synctest.tables_synced,
                    "Second Sync {} {} from bigquery-public-data..{} with {}.{}  "
                    "completed".format(
                        test_config["description"],
                        dstconfig["subtest"],
                        test_config["dataset_name"],
                        destination_project,
                        dstconfig["destdataset"],
                    ),
                )
            eutest = bqtools.MultiBQSyncCoordinator(
                [
                    "{}.{}".format(
                        destination_project, test_config["tests"][1]["destdataset"]
                    )
                ],
                [
                    "{}.{}".format(
                        destination_project, test_config["tests"][2]["destdataset"]
                    )
                ],
                srcbucket=eubucket,
                dstbucket=eu2bucket,
                remove_deleted_tables=True,
                copy_data=True,
                copy_types=["TABLE", "VIEW", "ROUTINE", "MODEL"],
                check_depth=0,
                table_view_filter=[".*"],
                table_or_views_to_exclude=[],
                latest_date=None,
                days_before_latest_day=None,
                day_partition_deep_check=False,
                analysis_project=destination_project,
            )
            eutest.sync()
            self.assertEqual(
                eutest.tables_avoided + eutest.view_avoided + eutest.routines_avoided,
                eutest.tables_synced + eutest.views_synced + eutest.routines_synced,
                "Inter europe Sync {} {} from {}.{} with {}.{}"
                "completed".format(
                    test_config["description"],
                    "EU to europe-west2",
                    destination_project,
                    test_config["tests"][1]["destdataset"],
                    destination_project,
                    test_config["tests"][2]["destdataset"],
                ),
            )

    def test_gendiff(self):
        bqSchema2 = bqtools.create_schema(self.schemaTest2)
        views = bqtools.gen_diff_views(
            "foo", "ar", "bob", bqSchema2, description="A test schema"
        )

        vexpected = {
            "bobdb": {
                "query": """#standardSQL
SELECT
    _PARTITIONTIME AS scantime,
    xxrownumbering.partRowNumber,
    ifnull(A1.test1,0) as `anotherarraytest1`,
    ifnull(A1.test2,False) as `anotherarraytest2`,
    ifnull(A2.foo,0.0) as `arrayfoo`,
    ifnull(A2.integer3,0) as `arrayinteger3`,
    ifnull(A2.string3,"None") as `arraystring3`,
    ifnull(tabob.integer,0) as `integer`,
    ifnull(tabob.record.appended1,"None") as `recordappended1`,
    ifnull(tabob.record.boolean2,False) as `recordboolean2`,
    ifnull(tabob.record.float,0.0) as `recordfloat`,
    ifnull(tabob.record.string2,"None") as `recordstring2`,
    ifnull(tabob.string,"None") as `string`
from `foo.ar.bob` as tabob
LEFT JOIN UNNEST(tabob.anotherarray) as A1
LEFT JOIN UNNEST(tabob.array) as A2
    JOIN (
      SELECT
        scantime,
        ROW_NUMBER() OVER(ORDER BY scantime) AS partRowNumber
      FROM (
        SELECT
          DISTINCT _PARTITIONTIME AS scantime,
        FROM
          `foo.ar.bob`)) AS xxrownumbering
    ON
      _PARTITIONTIME = xxrownumbering.scantime""",
                "description": "View used as basis for diffview:A test schema",
            },
            "bobdiff": {
                "query": """#standardSQL
SELECT
  *
FROM (
  SELECT
    ifnull(earlier.scantime,
      later.scantime) AS scantime,
    CASE
      WHEN earlier.scantime IS NULL AND later.scantime IS NOT NULL THEN 1
      WHEN earlier.scantime IS NOT NULL
    AND later.scantime IS NULL THEN -1
    ELSE
    0
  END
    AS action,
    ARRAY((
      SELECT
        field
      FROM (
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "anotherarraytest1"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "anotherarraytest2"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "arrayfoo"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "arrayinteger3"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "arraystring3"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "integer"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "recordappended1"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "recordboolean2"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "recordfloat"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "recordstring2"
             ELSE CAST(null as string) END as field

     UNION ALL
         SELECT 
           CASE 
              WHEN earlier.scantime IS NULL or later.scantime IS NULL then "string"
             ELSE CAST(null as string) END as field

            
            )
      WHERE
        field IS NOT NULL) ) AS updatedFields,
    ifnull(later.anotherarraytest1,
      earlier.anotherarraytest1) AS `anotherarraytest1`,
ifnull(later.anotherarraytest2,
      earlier.anotherarraytest2) AS `anotherarraytest2`,
ifnull(later.arrayfoo,
      earlier.arrayfoo) AS `arrayfoo`,
ifnull(later.arrayinteger3,
      earlier.arrayinteger3) AS `arrayinteger3`,
ifnull(later.arraystring3,
      earlier.arraystring3) AS `arraystring3`,
ifnull(later.integer,
      earlier.integer) AS `integer`,
ifnull(later.recordappended1,
      earlier.recordappended1) AS `recordappended1`,
ifnull(later.recordboolean2,
      earlier.recordboolean2) AS `recordboolean2`,
ifnull(later.recordfloat,
      earlier.recordfloat) AS `recordfloat`,
ifnull(later.recordstring2,
      earlier.recordstring2) AS `recordstring2`,
ifnull(later.string,
      earlier.string) AS `string`
  FROM 
     (#standardSQL
SELECT
    _PARTITIONTIME AS scantime,
    xxrownumbering.partRowNumber,
    ifnull(A1.test1,0) as `anotherarraytest1`,
    ifnull(A1.test2,False) as `anotherarraytest2`,
    ifnull(A2.foo,0.0) as `arrayfoo`,
    ifnull(A2.integer3,0) as `arrayinteger3`,
    ifnull(A2.string3,"None") as `arraystring3`,
    ifnull(tabob.integer,0) as `integer`,
    ifnull(tabob.record.appended1,"None") as `recordappended1`,
    ifnull(tabob.record.boolean2,False) as `recordboolean2`,
    ifnull(tabob.record.float,0.0) as `recordfloat`,
    ifnull(tabob.record.string2,"None") as `recordstring2`,
    ifnull(tabob.string,"None") as `string`
from `foo.ar.bob` as tabob
LEFT JOIN UNNEST(tabob.anotherarray) as A1
LEFT JOIN UNNEST(tabob.array) as A2
    JOIN (
      SELECT
        scantime,
        ROW_NUMBER() OVER(ORDER BY scantime) AS partRowNumber
      FROM (
        SELECT
          DISTINCT _PARTITIONTIME AS scantime,
        FROM
          `foo.ar.bob`)) AS xxrownumbering
    ON
      _PARTITIONTIME = xxrownumbering.scantime
    ) as later 
  FULL OUTER JOIN 
     (#standardSQL
SELECT
    _PARTITIONTIME AS scantime,
    xxrownumbering.partRowNumber,
    ifnull(A1.test1,0) as `anotherarraytest1`,
    ifnull(A1.test2,False) as `anotherarraytest2`,
    ifnull(A2.foo,0.0) as `arrayfoo`,
    ifnull(A2.integer3,0) as `arrayinteger3`,
    ifnull(A2.string3,"None") as `arraystring3`,
    ifnull(tabob.integer,0) as `integer`,
    ifnull(tabob.record.appended1,"None") as `recordappended1`,
    ifnull(tabob.record.boolean2,False) as `recordboolean2`,
    ifnull(tabob.record.float,0.0) as `recordfloat`,
    ifnull(tabob.record.string2,"None") as `recordstring2`,
    ifnull(tabob.string,"None") as `string`
from `foo.ar.bob` as tabob
LEFT JOIN UNNEST(tabob.anotherarray) as A1
LEFT JOIN UNNEST(tabob.array) as A2
    JOIN (
      SELECT
        scantime,
        ROW_NUMBER() OVER(ORDER BY scantime) AS partRowNumber
      FROM (
        SELECT
          DISTINCT _PARTITIONTIME AS scantime,
        FROM
          `foo.ar.bob`)) AS xxrownumbering
    ON
      _PARTITIONTIME = xxrownumbering.scantime
    
     -- avoid last row as full outer join this will attempt to find a row later
     -- that won't exist showing as a false delete
     WHERE 
    partRowNumber < (SELECT 
        MAX(partRowNumber)
    FROM (
      SELECT
        scantime,
        ROW_NUMBER() OVER(ORDER BY scantime) AS partRowNumber
      FROM (
        SELECT
          DISTINCT _PARTITIONTIME AS scantime,
        FROM
          `foo.ar.bob`)
    ))
) as earlier
  ON
    earlier.partRowNumber = later.partRowNumber -1
    AND earlier.anotherarraytest1 = later.anotherarraytest1
AND earlier.anotherarraytest2 = later.anotherarraytest2
AND earlier.arrayfoo = later.arrayfoo
AND earlier.arrayinteger3 = later.arrayinteger3
AND earlier.arraystring3 = later.arraystring3
AND earlier.integer = later.integer
AND earlier.recordappended1 = later.recordappended1
AND earlier.recordboolean2 = later.recordboolean2
AND earlier.recordfloat = later.recordfloat
AND earlier.recordstring2 = later.recordstring2
AND earlier.string = later.string
)
WHERE
  (action != 0 or array_length(updatedFields) > 0)""",  # noqa: W293
                "description": "View calculates what has changed at what time:A test schema",
            },
            "bobdiffday": {
                "query": """#standardSQL
SELECT
    o.scantime as origscantime,
    l.scantime as laterscantime,
    CASE
    WHEN o.anotherarraytest1 IS NULL THEN 'Added'
    WHEN l.anotherarraytest1 IS NULL THEN 'Deleted'
    WHEN o.anotherarraytest1 = l.anotherarraytest1 AND o.anotherarraytest2 = l.anotherarraytest2 AND o.arrayfoo = l.arrayfoo AND o.arrayinteger3 = l.arrayinteger3 AND o.arraystring3 = l.arraystring3 AND o.integer = l.integer AND o.recordappended1 = l.recordappended1 AND o.recordboolean2 = l.recordboolean2 AND o.recordfloat = l.recordfloat AND o.recordstring2 = l.recordstring2 AND o.string = l.string THEN 'Same'
    ELSE 'Updated'
  END AS action,
    o.anotherarraytest1 as origanotherarraytest1,
    l.anotherarraytest1 as lateranotherarraytest1,
    case when o.anotherarraytest1 = l.anotherarraytest1 then 0 else 1 end as diffanotherarraytest1,
    o.anotherarraytest2 as origanotherarraytest2,
    l.anotherarraytest2 as lateranotherarraytest2,
    case when o.anotherarraytest2 = l.anotherarraytest2 then 0 else 1 end as diffanotherarraytest2,
    o.arrayfoo as origarrayfoo,
    l.arrayfoo as laterarrayfoo,
    case when o.arrayfoo = l.arrayfoo then 0 else 1 end as diffarrayfoo,
    o.arrayinteger3 as origarrayinteger3,
    l.arrayinteger3 as laterarrayinteger3,
    case when o.arrayinteger3 = l.arrayinteger3 then 0 else 1 end as diffarrayinteger3,
    o.arraystring3 as origarraystring3,
    l.arraystring3 as laterarraystring3,
    case when o.arraystring3 = l.arraystring3 then 0 else 1 end as diffarraystring3,
    o.integer as originteger,
    l.integer as laterinteger,
    case when o.integer = l.integer then 0 else 1 end as diffinteger,
    o.recordappended1 as origrecordappended1,
    l.recordappended1 as laterrecordappended1,
    case when o.recordappended1 = l.recordappended1 then 0 else 1 end as diffrecordappended1,
    o.recordboolean2 as origrecordboolean2,
    l.recordboolean2 as laterrecordboolean2,
    case when o.recordboolean2 = l.recordboolean2 then 0 else 1 end as diffrecordboolean2,
    o.recordfloat as origrecordfloat,
    l.recordfloat as laterrecordfloat,
    case when o.recordfloat = l.recordfloat then 0 else 1 end as diffrecordfloat,
    o.recordstring2 as origrecordstring2,
    l.recordstring2 as laterrecordstring2,
    case when o.recordstring2 = l.recordstring2 then 0 else 1 end as diffrecordstring2,
    o.string as origstring,
    l.string as laterstring,
    case when o.string = l.string then 0 else 1 end as diffstring
  FROM (SELECT
     *
  FROM
    `foo.ar.bobdb`
  WHERE
    scantime = (
    SELECT
      MAX(_PARTITIONTIME)
    FROM
      `foo.ar.bob`
    WHERE
      _PARTITIONTIME < (
      SELECT
        MAX(_PARTITIONTIME)
      FROM
        `foo.ar.bob`)
      AND
      _PARTITIONTIME < TIMESTAMP_SUB(CURRENT_TIMESTAMP(),INTERVAL 1 DAY) ) ) o
FULL OUTER JOIN (
  SELECT
     *
  FROM
    `foo.ar.bobdb`
  WHERE
    scantime =(
    SELECT
      MAX(_PARTITIONTIME)
    FROM
      `foo.ar.bob` )) l
ON
    l.anotherarraytest1 = o.anotherarraytest1
    AND l.anotherarraytest2=o.anotherarraytest2
    AND l.arrayfoo=o.arrayfoo
    AND l.arrayinteger3=o.arrayinteger3
    AND l.arraystring3=o.arraystring3
    AND l.integer=o.integer
    AND l.recordappended1=o.recordappended1
    AND l.recordboolean2=o.recordboolean2
    AND l.recordfloat=o.recordfloat
    AND l.recordstring2=o.recordstring2
    AND l.string=o.string""",
                "description": "Diff of day of underlying table bob description: A test schema",
            },
            "bobdiffweek": {
                "query": """#standardSQL
SELECT
    o.scantime as origscantime,
    l.scantime as laterscantime,
    CASE
    WHEN o.anotherarraytest1 IS NULL THEN 'Added'
    WHEN l.anotherarraytest1 IS NULL THEN 'Deleted'
    WHEN o.anotherarraytest1 = l.anotherarraytest1 AND o.anotherarraytest2 = l.anotherarraytest2 AND o.arrayfoo = l.arrayfoo AND o.arrayinteger3 = l.arrayinteger3 AND o.arraystring3 = l.arraystring3 AND o.integer = l.integer AND o.recordappended1 = l.recordappended1 AND o.recordboolean2 = l.recordboolean2 AND o.recordfloat = l.recordfloat AND o.recordstring2 = l.recordstring2 AND o.string = l.string THEN 'Same'
    ELSE 'Updated'
  END AS action,
    o.anotherarraytest1 as origanotherarraytest1,
    l.anotherarraytest1 as lateranotherarraytest1,
    case when o.anotherarraytest1 = l.anotherarraytest1 then 0 else 1 end as diffanotherarraytest1,
    o.anotherarraytest2 as origanotherarraytest2,
    l.anotherarraytest2 as lateranotherarraytest2,
    case when o.anotherarraytest2 = l.anotherarraytest2 then 0 else 1 end as diffanotherarraytest2,
    o.arrayfoo as origarrayfoo,
    l.arrayfoo as laterarrayfoo,
    case when o.arrayfoo = l.arrayfoo then 0 else 1 end as diffarrayfoo,
    o.arrayinteger3 as origarrayinteger3,
    l.arrayinteger3 as laterarrayinteger3,
    case when o.arrayinteger3 = l.arrayinteger3 then 0 else 1 end as diffarrayinteger3,
    o.arraystring3 as origarraystring3,
    l.arraystring3 as laterarraystring3,
    case when o.arraystring3 = l.arraystring3 then 0 else 1 end as diffarraystring3,
    o.integer as originteger,
    l.integer as laterinteger,
    case when o.integer = l.integer then 0 else 1 end as diffinteger,
    o.recordappended1 as origrecordappended1,
    l.recordappended1 as laterrecordappended1,
    case when o.recordappended1 = l.recordappended1 then 0 else 1 end as diffrecordappended1,
    o.recordboolean2 as origrecordboolean2,
    l.recordboolean2 as laterrecordboolean2,
    case when o.recordboolean2 = l.recordboolean2 then 0 else 1 end as diffrecordboolean2,
    o.recordfloat as origrecordfloat,
    l.recordfloat as laterrecordfloat,
    case when o.recordfloat = l.recordfloat then 0 else 1 end as diffrecordfloat,
    o.recordstring2 as origrecordstring2,
    l.recordstring2 as laterrecordstring2,
    case when o.recordstring2 = l.recordstring2 then 0 else 1 end as diffrecordstring2,
    o.string as origstring,
    l.string as laterstring,
    case when o.string = l.string then 0 else 1 end as diffstring
  FROM (SELECT
     *
  FROM
    `foo.ar.bobdb`
  WHERE
    scantime = (
    SELECT
      MAX(_PARTITIONTIME)
    FROM
      `foo.ar.bob`
    WHERE
      _PARTITIONTIME < (
      SELECT
        MAX(_PARTITIONTIME)
      FROM
        `foo.ar.bob`)
      AND
      _PARTITIONTIME < TIMESTAMP_SUB(CURRENT_TIMESTAMP(),INTERVAL 7 DAY) ) ) o
FULL OUTER JOIN (
  SELECT
     *
  FROM
    `foo.ar.bobdb`
  WHERE
    scantime =(
    SELECT
      MAX(_PARTITIONTIME)
    FROM
      `foo.ar.bob` )) l
ON
    l.anotherarraytest1 = o.anotherarraytest1
    AND l.anotherarraytest2=o.anotherarraytest2
    AND l.arrayfoo=o.arrayfoo
    AND l.arrayinteger3=o.arrayinteger3
    AND l.arraystring3=o.arraystring3
    AND l.integer=o.integer
    AND l.recordappended1=o.recordappended1
    AND l.recordboolean2=o.recordboolean2
    AND l.recordfloat=o.recordfloat
    AND l.recordstring2=o.recordstring2
    AND l.string=o.string""",
                "description": "Diff of week of underlying table bob description: A "
                "test schema",
            },
            "bobdiffmonth": {
                "query": """#standardSQL
SELECT
    o.scantime as origscantime,
    l.scantime as laterscantime,
    CASE
    WHEN o.anotherarraytest1 IS NULL THEN 'Added'
    WHEN l.anotherarraytest1 IS NULL THEN 'Deleted'
    WHEN o.anotherarraytest1 = l.anotherarraytest1 AND o.anotherarraytest2 = l.anotherarraytest2 AND o.arrayfoo = l.arrayfoo AND o.arrayinteger3 = l.arrayinteger3 AND o.arraystring3 = l.arraystring3 AND o.integer = l.integer AND o.recordappended1 = l.recordappended1 AND o.recordboolean2 = l.recordboolean2 AND o.recordfloat = l.recordfloat AND o.recordstring2 = l.recordstring2 AND o.string = l.string THEN 'Same'
    ELSE 'Updated'
  END AS action,
    o.anotherarraytest1 as origanotherarraytest1,
    l.anotherarraytest1 as lateranotherarraytest1,
    case when o.anotherarraytest1 = l.anotherarraytest1 then 0 else 1 end as diffanotherarraytest1,
    o.anotherarraytest2 as origanotherarraytest2,
    l.anotherarraytest2 as lateranotherarraytest2,
    case when o.anotherarraytest2 = l.anotherarraytest2 then 0 else 1 end as diffanotherarraytest2,
    o.arrayfoo as origarrayfoo,
    l.arrayfoo as laterarrayfoo,
    case when o.arrayfoo = l.arrayfoo then 0 else 1 end as diffarrayfoo,
    o.arrayinteger3 as origarrayinteger3,
    l.arrayinteger3 as laterarrayinteger3,
    case when o.arrayinteger3 = l.arrayinteger3 then 0 else 1 end as diffarrayinteger3,
    o.arraystring3 as origarraystring3,
    l.arraystring3 as laterarraystring3,
    case when o.arraystring3 = l.arraystring3 then 0 else 1 end as diffarraystring3,
    o.integer as originteger,
    l.integer as laterinteger,
    case when o.integer = l.integer then 0 else 1 end as diffinteger,
    o.recordappended1 as origrecordappended1,
    l.recordappended1 as laterrecordappended1,
    case when o.recordappended1 = l.recordappended1 then 0 else 1 end as diffrecordappended1,
    o.recordboolean2 as origrecordboolean2,
    l.recordboolean2 as laterrecordboolean2,
    case when o.recordboolean2 = l.recordboolean2 then 0 else 1 end as diffrecordboolean2,
    o.recordfloat as origrecordfloat,
    l.recordfloat as laterrecordfloat,
    case when o.recordfloat = l.recordfloat then 0 else 1 end as diffrecordfloat,
    o.recordstring2 as origrecordstring2,
    l.recordstring2 as laterrecordstring2,
    case when o.recordstring2 = l.recordstring2 then 0 else 1 end as diffrecordstring2,
    o.string as origstring,
    l.string as laterstring,
    case when o.string = l.string then 0 else 1 end as diffstring
  FROM (SELECT
     *
  FROM
    `foo.ar.bobdb`
  WHERE
    scantime = (
    SELECT
      MAX(_PARTITIONTIME)
    FROM
      `foo.ar.bob`
    WHERE
      _PARTITIONTIME < (
      SELECT
        MAX(_PARTITIONTIME)
      FROM
        `foo.ar.bob`)
      AND
      _PARTITIONTIME < TIMESTAMP_SUB(CURRENT_TIMESTAMP(),INTERVAL 30 DAY) ) ) o
FULL OUTER JOIN (
  SELECT
     *
  FROM
    `foo.ar.bobdb`
  WHERE
    scantime =(
    SELECT
      MAX(_PARTITIONTIME)
    FROM
      `foo.ar.bob` )) l
ON
    l.anotherarraytest1 = o.anotherarraytest1
    AND l.anotherarraytest2=o.anotherarraytest2
    AND l.arrayfoo=o.arrayfoo
    AND l.arrayinteger3=o.arrayinteger3
    AND l.arraystring3=o.arraystring3
    AND l.integer=o.integer
    AND l.recordappended1=o.recordappended1
    AND l.recordboolean2=o.recordboolean2
    AND l.recordfloat=o.recordfloat
    AND l.recordstring2=o.recordstring2
    AND l.string=o.string""",
                "description": "Diff of month of underlying table bob description: A "
                "test schema",
            },
            "bobdifffortnight": {
                "query": """#standardSQL
SELECT
    o.scantime as origscantime,
    l.scantime as laterscantime,
    CASE
    WHEN o.anotherarraytest1 IS NULL THEN 'Added'
    WHEN l.anotherarraytest1 IS NULL THEN 'Deleted'
    WHEN o.anotherarraytest1 = l.anotherarraytest1 AND o.anotherarraytest2 = l.anotherarraytest2 AND o.arrayfoo = l.arrayfoo AND o.arrayinteger3 = l.arrayinteger3 AND o.arraystring3 = l.arraystring3 AND o.integer = l.integer AND o.recordappended1 = l.recordappended1 AND o.recordboolean2 = l.recordboolean2 AND o.recordfloat = l.recordfloat AND o.recordstring2 = l.recordstring2 AND o.string = l.string THEN 'Same'
    ELSE 'Updated'
  END AS action,
    o.anotherarraytest1 as origanotherarraytest1,
    l.anotherarraytest1 as lateranotherarraytest1,
    case when o.anotherarraytest1 = l.anotherarraytest1 then 0 else 1 end as diffanotherarraytest1,
    o.anotherarraytest2 as origanotherarraytest2,
    l.anotherarraytest2 as lateranotherarraytest2,
    case when o.anotherarraytest2 = l.anotherarraytest2 then 0 else 1 end as diffanotherarraytest2,
    o.arrayfoo as origarrayfoo,
    l.arrayfoo as laterarrayfoo,
    case when o.arrayfoo = l.arrayfoo then 0 else 1 end as diffarrayfoo,
    o.arrayinteger3 as origarrayinteger3,
    l.arrayinteger3 as laterarrayinteger3,
    case when o.arrayinteger3 = l.arrayinteger3 then 0 else 1 end as diffarrayinteger3,
    o.arraystring3 as origarraystring3,
    l.arraystring3 as laterarraystring3,
    case when o.arraystring3 = l.arraystring3 then 0 else 1 end as diffarraystring3,
    o.integer as originteger,
    l.integer as laterinteger,
    case when o.integer = l.integer then 0 else 1 end as diffinteger,
    o.recordappended1 as origrecordappended1,
    l.recordappended1 as laterrecordappended1,
    case when o.recordappended1 = l.recordappended1 then 0 else 1 end as diffrecordappended1,
    o.recordboolean2 as origrecordboolean2,
    l.recordboolean2 as laterrecordboolean2,
    case when o.recordboolean2 = l.recordboolean2 then 0 else 1 end as diffrecordboolean2,
    o.recordfloat as origrecordfloat,
    l.recordfloat as laterrecordfloat,
    case when o.recordfloat = l.recordfloat then 0 else 1 end as diffrecordfloat,
    o.recordstring2 as origrecordstring2,
    l.recordstring2 as laterrecordstring2,
    case when o.recordstring2 = l.recordstring2 then 0 else 1 end as diffrecordstring2,
    o.string as origstring,
    l.string as laterstring,
    case when o.string = l.string then 0 else 1 end as diffstring
  FROM (SELECT
     *
  FROM
    `foo.ar.bobdb`
  WHERE
    scantime = (
    SELECT
      MAX(_PARTITIONTIME)
    FROM
      `foo.ar.bob`
    WHERE
      _PARTITIONTIME < (
      SELECT
        MAX(_PARTITIONTIME)
      FROM
        `foo.ar.bob`)
      AND
      _PARTITIONTIME < TIMESTAMP_SUB(CURRENT_TIMESTAMP(),INTERVAL 14 DAY) ) ) o
FULL OUTER JOIN (
  SELECT
     *
  FROM
    `foo.ar.bobdb`
  WHERE
    scantime =(
    SELECT
      MAX(_PARTITIONTIME)
    FROM
      `foo.ar.bob` )) l
ON
    l.anotherarraytest1 = o.anotherarraytest1
    AND l.anotherarraytest2=o.anotherarraytest2
    AND l.arrayfoo=o.arrayfoo
    AND l.arrayinteger3=o.arrayinteger3
    AND l.arraystring3=o.arraystring3
    AND l.integer=o.integer
    AND l.recordappended1=o.recordappended1
    AND l.recordboolean2=o.recordboolean2
    AND l.recordfloat=o.recordfloat
    AND l.recordstring2=o.recordstring2
    AND l.string=o.string""",
                "description": "Diff of fortnight of underlying table bob "
                "description: A test schema",
            },
        }
        for vi in views:
            expected = vexpected[vi["name"]]["query"].splitlines(1)
            actual = vi["query"].splitlines(1)

            diff = difflib.unified_diff(expected, actual)
            diffstr = "".join(diff)

            print(diffstr)

            self.assertEqual(
                len(vi["query"].strip()),
                len(vexpected[vi["name"]]["query"].strip()),
                "Query len for view {} is not equal to what is expected\n:{}:\n:{"
                "}: diff{}".format(
                    vi["name"], vi["query"], vexpected[vi["name"]]["query"], diffstr
                ),
            )
            self.assertEqual(
                vi["query"].strip(),
                vexpected[vi["name"]]["query"].strip(),
                "Query for view {} is not equal to what is expected\n:{}:\n:{"
                "}:".format(vi["name"], vi["query"], vexpected[vi["name"]]["query"]),
            )
            self.assertEqual(
                vi["description"],
                vexpected[vi["name"]]["description"],
                "Description for view {} is not equal to what is expected\n:{}:\n:{"
                "}:".format(
                    vi["name"], vi["description"], vexpected[vi["name"]]["description"]
                ),
            )

    def test_calc_field_depth(self):
        toTest = [
            {
                "name": "string",
                "type": "STRING",
                "description": None,
                "mode": "NULLABLE",
            },
            {
                "name": "integer",
                "type": "INTEGER",
                "description": None,
                "mode": "NULLABLE",
            },
            {"name": "float", "type": "FLOAT", "description": None, "mode": "NULLABLE"},
            {
                "name": "boolean",
                "type": "BOOLEAN",
                "description": None,
                "mode": "NULLABLE",
            },
            {
                "name": "record",
                "type": "RECORD",
                "description": None,
                "mode": "NULLABLE",
                "fields": [
                    {
                        "name": "string2",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                    },
                    {
                        "name": "float",
                        "type": "FLOAT",
                        "description": None,
                        "mode": "NULLABLE",
                    },
                    {
                        "name": "integer2",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                    },
                    {
                        "name": "boolean2",
                        "type": "BOOLEAN",
                        "description": None,
                        "mode": "NULLABLE",
                    },
                    {
                        "name": "record",
                        "type": "RECORD",
                        "description": None,
                        "mode": "NULLABLE",
                        "fields": [
                            {
                                "name": "string2",
                                "type": "STRING",
                                "description": None,
                                "mode": "NULLABLE",
                            },
                            {
                                "name": "record",
                                "type": "RECORD",
                                "description": None,
                                "mode": "NULLABLE",
                                "fields": [
                                    {
                                        "name": "string2",
                                        "type": "STRING",
                                        "description": None,
                                        "mode": "NULLABLE",
                                    }
                                ],
                            },
                        ],
                    },
                ],
            },
            {
                "name": "array",
                "type": "RECORD",
                "description": None,
                "mode": "REPEATED",
                "fields": [
                    {
                        "name": "string3",
                        "type": "STRING",
                        "description": None,
                        "mode": "NULLABLE",
                    },
                    {
                        "name": "integer3",
                        "type": "INTEGER",
                        "description": None,
                        "mode": "NULLABLE",
                    },
                ],
            },
        ]
        depth = bqtools.calc_field_depth(toTest)
        self.assertEqual(depth, 3, "measured field depth should be 3")
        bqtools.trunc_field_depth(toTest, 2)
        depth = bqtools.calc_field_depth(toTest)
        self.assertEqual(
            depth, 2, "measured field depth should be 2 is {}".format(depth)
        )
        depth = bqtools.calc_field_depth(self.monsterSchema["schema"]["fields"])
        self.assertEqual(
            depth, 13, "measured field depth should be 13 is {}".format(depth)
        )
        newMonster = copy.deepcopy(self.monsterSchema)
        yamonster = bqtools.trunc_field_depth(newMonster["schema"]["fields"], 10)
        depth = bqtools.calc_field_depth(newMonster["schema"]["fields"])
        self.assertEqual(
            depth, 10, "measured field depth should be 10 is {}".format(depth)
        )
        depth = bqtools.calc_field_depth(yamonster)
        self.assertEqual(
            depth, 10, "measured field depth should be 10 is {}".format(depth)
        )

    def test_run_query(self):
        have_credentials = False
        try:
            client = bigquery.client.Client()
            have_credentials = True
        except google.auth.exceptions.DefaultCredentialsError:
            pass

        if have_credentials:
            query = """
SELECT word, word_count
FROM `bigquery-public-data.samples.shakespeare`
WHERE corpus = @corpus
AND word_count >= @min_word_count
ORDER BY word_count DESC;
                """
            for row in bqtools.run_query(
                client,
                query,
                logging,
                desctext="romeo and juliet",
                params={"corpus": "romeoandjuliet", "min_word_count": 250},
                location="US",
            ):
                dict(row)
            query = "SELECT @struct_value AS s;"
            for row in bqtools.run_query(
                client,
                query,
                logging,
                desctext="struct",
                params={"struct_value": {"x": 1, "y": "foo"}},
                location="US",
            ):
                dict(row)
            query = "SELECT TIMESTAMP_ADD(@ts_value, INTERVAL 1 HOUR);"
            for row in bqtools.run_query(
                client,
                query,
                logging,
                desctext="datetime",
                params={
                    "ts_value": datetime.datetime(2016, 12, 7, 8, 0, tzinfo=pytz.UTC)
                },
                location="US",
            ):
                dict(row)

            query = """
SELECT name, sum(number) as count
FROM `bigquery-public-data.usa_names.usa_1910_2013`
WHERE gender = @gender
AND state IN UNNEST(@states)
GROUP BY name
ORDER BY count DESC
LIMIT 10;
        """
            for row in bqtools.run_query(
                client,
                query,
                logging,
                desctext="array",
                params={"gender": "M", "states": ["WA", "WI", "WV", "WY"]},
                location="US",
            ):
                dict(row)
            query = """
SELECT * from unnest(@array_name)"""
            for row in bqtools.run_query(
                client,
                query,
                logging,
                desctext="array list",
                params={"array_name": ["WA", "WI", "WV", "WY"]},
                location="US",
            ):
                dict(row)
            query = """
SELECT * from unnest(@array_name)"""
            for row in bqtools.run_query(
                client,
                query,
                logging,
                desctext="array dict",
                params={
                    "array_name": [
                        {"state": "WA"},
                        {"state": "WI"},
                        {"state": "WV"},
                        {"state": "WY"},
                    ]
                },
                location="US",
            ):
                dict(row)
            query = """
 SELECT * from unnest(?)"""
            for row in bqtools.run_query(
                client,
                query,
                logging,
                desctext="array dict positional",
                params=[
                    [{"state": "WA"}, {"state": "WI"}, {"state": "WV"}, {"state": "WY"}]
                ],
                location="US",
            ):
                dict(row)


class TestAuthorisedAndLinkedDatasets(unittest.TestCase):
    def setUp(self):
        # Ensure thread-local BigQuery clients do not leak between tests
        bqtools.DefaultBQSyncDriver.threadLocal.__dict__.clear()

    def tearDown(self):
        bqtools.DefaultBQSyncDriver.threadLocal.__dict__.clear()

    @staticmethod
    def _make_dataset(
        project,
        dataset_id,
        location="US",
        access=None,
        dataset_type=None,
        linked_source=None,
        linked_metadata=None,
    ):
        api_repr = {
            "datasetReference": {
                "projectId": project,
                "datasetId": dataset_id,
            },
            "location": location,
            "labels": {},
        }
        if access is not None:
            api_repr["access"] = access
        if dataset_type is not None:
            api_repr["type"] = dataset_type
        if linked_source is not None:
            api_repr["linkedDatasetSource"] = {"sourceDataset": linked_source}
        if linked_metadata is not None:
            api_repr["linkedDatasetMetadata"] = linked_metadata
        return bigquery.Dataset.from_api_repr(api_repr)

    @staticmethod
    def _make_mock_client(datasets_by_key):
        def _client_factory(project=None, _http=None):
            client = mock.MagicMock()
            client.project = project
            client.dataset.side_effect = lambda ds_id: bigquery.DatasetReference(
                project, ds_id
            )

            def _get_dataset(ds_ref):
                key = (ds_ref.project, ds_ref.dataset_id)
                if key not in datasets_by_key:
                    raise exceptions.NotFound("Dataset not found: {}".format(key))
                return datasets_by_key[key]

            client.get_dataset.side_effect = _get_dataset
            return client

        return _client_factory

    def test_is_linked_dataset_and_source(self):
        standard_ds = self._make_dataset("proj", "std_ds", dataset_type="DEFAULT")
        self.assertFalse(bqtools.is_linked_dataset(standard_ds))
        self.assertIsNone(bqtools.get_linked_dataset_source(standard_ds))
        self.assertFalse(bqtools.is_linked_dataset(None))
        self.assertIsNone(bqtools.get_linked_dataset_source(None))

        linked_ds = self._make_dataset(
            "sub-proj",
            "linked_ds",
            dataset_type="LINKED",
            linked_source={"projectId": "pub-proj", "datasetId": "pub_ds"},
            linked_metadata={"linkState": "LINKED"},
        )
        self.assertTrue(bqtools.is_linked_dataset(linked_ds))
        source = bqtools.get_linked_dataset_source(linked_ds)
        self.assertEqual(source, {"projectId": "pub-proj", "datasetId": "pub_ds"})
        # Mutating returned source dict must not mutate underlying dataset properties
        source["projectId"] = "mutated"
        self.assertEqual(
            bqtools.get_linked_dataset_source(linked_ds),
            {"projectId": "pub-proj", "datasetId": "pub_ds"},
        )

        unlinked_meta_ds = self._make_dataset(
            "sub-proj",
            "unlinked_ds",
            linked_metadata={"linkState": "UNLINKED"},
        )
        self.assertTrue(bqtools.is_linked_dataset(unlinked_meta_ds))
        self.assertIsNone(bqtools.get_linked_dataset_source(unlinked_meta_ds))

    def test_copy_access_authorised_views_routines_datasets(self):
        src_access = [
            {"role": "OWNER", "userByEmail": "owner@example.com"},
            {
                "view": {
                    "projectId": "src-proj",
                    "datasetId": "src_ds",
                    "tableId": "v1",
                }
            },
            {
                "view": {
                    "projectId": "ext-proj",
                    "datasetId": "ext_ds",
                    "tableId": "ext_v",
                }
            },
            {
                "routine": {
                    "projectId": "src-proj",
                    "datasetId": "src_ds",
                    "routineId": "fn1",
                }
            },
            {
                "routine": {
                    "projectId": "ext-proj",
                    "datasetId": "ext_ds",
                    "routineId": "ext_fn",
                }
            },
            {
                "dataset": {
                    "dataset": {"projectId": "src-proj", "datasetId": "src_ds"},
                    "targetTypes": ["VIEWS"],
                }
            },
            {
                "dataset": {
                    "dataset": {"projectId": "ext-proj", "datasetId": "ext_ds"},
                    "targetTypes": ["VIEWS"],
                }
            },
        ]
        src_ds = self._make_dataset("src-proj", "src_ds", access=src_access)
        dst_ds = self._make_dataset("dst-proj", "dst_ds", access=[])
        datasets = {
            ("src-proj", "src_ds"): src_ds,
            ("dst-proj", "dst_ds"): dst_ds,
        }

        with mock.patch.object(
            bqtools.bigquery,
            "Client",
            side_effect=self._make_mock_client(datasets),
        ):
            driver = bqtools.DefaultBQSyncDriver(
                "src-proj", "src_ds", "dst_ds", dstproject="dst-proj"
            )
            driver.copy_access_to_destination()

            driver.destination_client.update_dataset.assert_called_once()
            updated_ds, fields = driver.destination_client.update_dataset.call_args[0]
            self.assertIn("access_entries", fields)

            entries = updated_ds.access_entries
            self.assertEqual(len(entries), 7)

            self.assertEqual(entries[0].role, "OWNER")
            self.assertEqual(entries[0].entity_type, "userByEmail")

            self.assertIsNone(entries[1].role)
            self.assertEqual(entries[1].entity_type, "view")
            self.assertEqual(
                entries[1].entity_id,
                {"projectId": "dst-proj", "datasetId": "dst_ds", "tableId": "v1"},
            )

            self.assertEqual(entries[2].entity_type, "view")
            self.assertEqual(
                entries[2].entity_id,
                {"projectId": "ext-proj", "datasetId": "ext_ds", "tableId": "ext_v"},
            )

            self.assertIsNone(entries[3].role)
            self.assertEqual(entries[3].entity_type, "routine")
            self.assertEqual(
                entries[3].entity_id,
                {"projectId": "dst-proj", "datasetId": "dst_ds", "routineId": "fn1"},
            )

            self.assertEqual(entries[4].entity_type, "routine")
            self.assertEqual(
                entries[4].entity_id,
                {"projectId": "ext-proj", "datasetId": "ext_ds", "routineId": "ext_fn"},
            )

            self.assertIsNone(entries[5].role)
            self.assertEqual(entries[5].entity_type, "dataset")
            self.assertEqual(
                entries[5].entity_id,
                {
                    "dataset": {"projectId": "dst-proj", "datasetId": "dst_ds"},
                    "targetTypes": ["VIEWS"],
                },
            )

            self.assertEqual(entries[6].entity_type, "dataset")
            self.assertEqual(
                entries[6].entity_id,
                {
                    "dataset": {"projectId": "ext-proj", "datasetId": "ext_ds"},
                    "targetTypes": ["VIEWS"],
                },
            )

            # Verify source dataset access entries were not mutated in place
            self.assertEqual(
                src_ds.access_entries[1].entity_id["projectId"], "src-proj"
            )
            self.assertEqual(
                src_ds.access_entries[3].entity_id["projectId"], "src-proj"
            )
            self.assertEqual(
                src_ds.access_entries[5].entity_id["dataset"]["projectId"], "src-proj"
            )

    def test_copy_access_respects_copy_types(self):
        src_access = [
            {"role": "READER", "groupByEmail": "readers@example.com"},
            {
                "view": {
                    "projectId": "src-proj",
                    "datasetId": "src_ds",
                    "tableId": "v1",
                }
            },
            {
                "routine": {
                    "projectId": "src-proj",
                    "datasetId": "src_ds",
                    "routineId": "fn1",
                }
            },
            {
                "dataset": {
                    "dataset": {"projectId": "src-proj", "datasetId": "src_ds"},
                    "targetTypes": ["VIEWS"],
                }
            },
        ]

        # VIEW enabled, ROUTINE disabled -> routine skipped, view & dataset kept
        src_ds = self._make_dataset("src-proj", "src_ds", access=src_access)
        dst_ds = self._make_dataset("dst-proj", "dst_ds", access=[])
        datasets = {("src-proj", "src_ds"): src_ds, ("dst-proj", "dst_ds"): dst_ds}

        with mock.patch.object(
            bqtools.bigquery,
            "Client",
            side_effect=self._make_mock_client(datasets),
        ):
            driver = bqtools.DefaultBQSyncDriver(
                "src-proj",
                "src_ds",
                "dst_ds",
                dstproject="dst-proj",
                copy_types=["TABLE", "VIEW"],
            )
            driver.copy_access_to_destination()
            updated_ds = driver.destination_client.update_dataset.call_args[0][0]
            types = [e.entity_type for e in updated_ds.access_entries]
            self.assertEqual(types, ["groupByEmail", "view", "dataset"])

        # ROUTINE enabled, VIEW disabled -> view skipped, routine & dataset kept
        bqtools.DefaultBQSyncDriver.threadLocal.__dict__.clear()
        dst_ds2 = self._make_dataset("dst-proj", "dst_ds", access=[])
        datasets2 = {("src-proj", "src_ds"): src_ds, ("dst-proj", "dst_ds"): dst_ds2}

        with mock.patch.object(
            bqtools.bigquery,
            "Client",
            side_effect=self._make_mock_client(datasets2),
        ):
            driver2 = bqtools.DefaultBQSyncDriver(
                "src-proj",
                "src_ds",
                "dst_ds",
                dstproject="dst-proj",
                copy_types=["TABLE", "ROUTINE"],
            )
            driver2.copy_access_to_destination()
            updated_ds2 = driver2.destination_client.update_dataset.call_args[0][0]
            types2 = [e.entity_type for e in updated_ds2.access_entries]
            self.assertEqual(types2, ["groupByEmail", "routine", "dataset"])

    def test_copy_access_preserves_unknown_roleless_entry(self):
        src_ds = self._make_dataset("src-proj", "src_ds", access=[])
        src_ds.access_entries = [
            bigquery.AccessEntry(None, "futureEntity", {"id": "abc"})
        ]
        dst_ds = self._make_dataset("dst-proj", "dst_ds", access=[])
        datasets = {("src-proj", "src_ds"): src_ds, ("dst-proj", "dst_ds"): dst_ds}

        with mock.patch.object(
            bqtools.bigquery,
            "Client",
            side_effect=self._make_mock_client(datasets),
        ):
            driver = bqtools.DefaultBQSyncDriver(
                "src-proj", "src_ds", "dst_ds", dstproject="dst-proj"
            )
            mock_logger = mock.MagicMock()
            driver.logger = mock_logger
            driver.copy_access_to_destination()

            mock_logger.warning.assert_called_once()
            updated_ds = driver.destination_client.update_dataset.call_args[0][0]
            self.assertEqual(len(updated_ds.access_entries), 1)
            self.assertEqual(updated_ds.access_entries[0].entity_type, "futureEntity")
            self.assertEqual(updated_ds.access_entries[0].entity_id, {"id": "abc"})

    def test_multi_coordinator_remaps_cross_dataset_and_ref_access(self):
        datasets = {
            ("p1", "ds_data"): self._make_dataset("p1", "ds_data"),
            ("p2", "ds_data_dst"): self._make_dataset("p2", "ds_data_dst"),
            ("p1", "ds_views"): self._make_dataset("p1", "ds_views"),
            ("p2", "ds_views_dst"): self._make_dataset("p2", "ds_views_dst"),
            # Chained pair to ensure no double remapping
            ("p1", "ds_a"): self._make_dataset("p1", "ds_a"),
            ("p1", "ds_b"): self._make_dataset("p1", "ds_b"),
            ("p1", "ds_c"): self._make_dataset("p1", "ds_c"),
        }

        with mock.patch.object(
            bqtools.bigquery,
            "Client",
            side_effect=self._make_mock_client(datasets),
        ):
            coord = bqtools.MultiBQSyncCoordinator(
                ["p1.ds_data", "p1.ds_views", "p1.ds_a", "p1.ds_b"],
                ["p2.ds_data_dst", "p2.ds_views_dst", "p1.ds_b", "p1.ds_c"],
                src_ref_project_datasets=["ref_src.ref_ds"],
                dst_ref_project_datasets=["ref_dst.ref_ds_eu"],
            )

            # Cross-dataset view, routine, and authorised dataset
            v = coord.create_access_view(
                {"projectId": "p1", "datasetId": "ds_views", "tableId": "v1"}
            )
            self.assertEqual(v.entity_type, "view")
            self.assertEqual(
                v.entity_id,
                {"projectId": "p2", "datasetId": "ds_views_dst", "tableId": "v1"},
            )

            r = coord.create_access_routine(
                {"projectId": "p1", "datasetId": "ds_views", "routineId": "r1"}
            )
            self.assertEqual(r.entity_type, "routine")
            self.assertEqual(
                r.entity_id,
                {"projectId": "p2", "datasetId": "ds_views_dst", "routineId": "r1"},
            )

            d = coord.create_access_dataset(
                {
                    "dataset": {"projectId": "p1", "datasetId": "ds_views"},
                    "targetTypes": ["VIEWS"],
                }
            )
            self.assertEqual(d.entity_type, "dataset")
            self.assertEqual(
                d.entity_id,
                {
                    "dataset": {"projectId": "p2", "datasetId": "ds_views_dst"},
                    "targetTypes": ["VIEWS"],
                },
            )

            # Referenced dataset remapping (src_ref_project_datasets -> dst_ref_project_datasets)
            ref_v = coord.create_access_view(
                {"projectId": "ref_src", "datasetId": "ref_ds", "tableId": "v_ref"}
            )
            self.assertEqual(
                ref_v.entity_id,
                {
                    "projectId": "ref_dst",
                    "datasetId": "ref_ds_eu",
                    "tableId": "v_ref",
                },
            )

            ref_r = coord.create_access_routine(
                {"projectId": "ref_src", "datasetId": "ref_ds", "routineId": "r_ref"}
            )
            self.assertEqual(
                ref_r.entity_id,
                {
                    "projectId": "ref_dst",
                    "datasetId": "ref_ds_eu",
                    "routineId": "r_ref",
                },
            )

            ref_d = coord.create_access_dataset(
                {
                    "dataset": {"projectId": "ref_src", "datasetId": "ref_ds"},
                    "targetTypes": ["VIEWS"],
                }
            )
            self.assertEqual(
                ref_d.entity_id,
                {
                    "dataset": {"projectId": "ref_dst", "datasetId": "ref_ds_eu"},
                    "targetTypes": ["VIEWS"],
                },
            )

            # Chained mapping p1.ds_a -> p1.ds_b must NOT double-remap to p1.ds_c
            chained_r = coord.create_access_routine(
                {"projectId": "p1", "datasetId": "ds_a", "routineId": "fn_a"}
            )
            self.assertEqual(
                chained_r.entity_id,
                {"projectId": "p1", "datasetId": "ds_b", "routineId": "fn_a"},
            )
            chained_d = coord.create_access_dataset(
                {
                    "dataset": {"projectId": "p1", "datasetId": "ds_a"},
                    "targetTypes": ["VIEWS"],
                }
            )
            self.assertEqual(
                chained_d.entity_id["dataset"],
                {"projectId": "p1", "datasetId": "ds_b"},
            )

    def test_linked_destination_dataset_skipped_gracefully(self):
        src_ds = self._make_dataset("src-proj", "src_ds", location="US")
        dst_ds = self._make_dataset(
            "dst-proj",
            "linked_dst",
            location="EU",
            dataset_type="LINKED",
            linked_source={"projectId": "pub-proj", "datasetId": "pub_ds"},
        )
        datasets = {
            ("src-proj", "src_ds"): src_ds,
            ("dst-proj", "linked_dst"): dst_ds,
        }

        with mock.patch.object(
            bqtools.bigquery,
            "Client",
            side_effect=self._make_mock_client(datasets),
        ), mock.patch.object(bqtools, "run_query") as mock_run_query:
            # Cross-region without buckets should still construct cleanly since skipped
            driver = bqtools.DefaultBQSyncDriver(
                "src-proj",
                "src_ds",
                "linked_dst",
                dstproject="dst-proj",
                skip_linked_datasets=False,
            )
            self.assertTrue(driver.is_destination_linked_dataset)
            self.assertFalse(driver.is_source_linked_dataset)
            self.assertTrue(driver.should_skip_linked_dataset)
            self.assertEqual(
                driver.destination_linked_dataset_source,
                {"projectId": "pub-proj", "datasetId": "pub_ds"},
            )

            mock_logger = mock.MagicMock()
            driver.logger = mock_logger

            bqtools.sync_bq_datset(driver)
            mock_run_query.assert_not_called()
            self.assertIsNotNone(driver.start_time)
            self.assertIsNotNone(driver.end_time)
            self.assertTrue(
                any(
                    "read-only" in str(call)
                    for call in mock_logger.warning.call_args_list
                )
            )

            driver.copy_access_to_destination()
            driver.destination_client.update_dataset.assert_not_called()

    def test_linked_source_dataset_skip_and_opt_in(self):
        linked_src = self._make_dataset(
            "src-proj",
            "linked_src",
            location="US",
            dataset_type="LINKED",
            linked_source={"projectId": "pub-proj", "datasetId": "pub_ds"},
            access=[{"role": "OWNER", "userByEmail": "owner@example.com"}],
        )
        dst_ds = self._make_dataset("dst-proj", "dst_ds", location="US", access=[])
        datasets = {
            ("src-proj", "linked_src"): linked_src,
            ("dst-proj", "dst_ds"): dst_ds,
        }

        # Default skip_linked_datasets=True skips sync and access copy
        with mock.patch.object(
            bqtools.bigquery,
            "Client",
            side_effect=self._make_mock_client(datasets),
        ), mock.patch.object(bqtools, "run_query") as mock_run_query:
            coord = bqtools.MultiBQSyncCoordinator(
                ["src-proj.linked_src"],
                ["dst-proj.dst_ds"],
            )
            mock_logger = mock.MagicMock()
            coord.logger = mock_logger
            coord.sync()
            mock_run_query.assert_not_called()
            self.assertTrue(
                any(
                    "pub-proj.pub_ds" in str(call)
                    for call in mock_logger.warning.call_args_list
                )
            )

        # Opt-in skip_linked_datasets=False proceeds with sync and access copy
        bqtools.DefaultBQSyncDriver.threadLocal.__dict__.clear()
        with mock.patch.object(
            bqtools.bigquery,
            "Client",
            side_effect=self._make_mock_client(datasets),
        ), mock.patch.object(
            bqtools, "run_query", side_effect=lambda *args, **kwargs: iter([])
        ) as mock_run_query:
            driver = bqtools.DefaultBQSyncDriver(
                "src-proj",
                "linked_src",
                "dst_ds",
                dstproject="dst-proj",
                copy_types=["TABLE"],
                skip_linked_datasets=False,
            )
            self.assertTrue(driver.is_source_linked_dataset)
            self.assertFalse(driver.should_skip_linked_dataset)

            bqtools.sync_bq_datset(driver)
            self.assertGreater(mock_run_query.call_count, 0)

            driver.copy_access_to_destination()
            driver.destination_client.update_dataset.assert_called_once()

    def test_view_compiler_authorised_datasets_and_routines(self):
        compiler = bqtools.ViewCompiler()
        compiler.add_auth_view(
            "data-proj",
            "data_ds",
            {"projectId": "view-proj", "datasetId": "view_ds", "tableId": "v1"},
        )
        compiler.add_auth_view(
            "data-proj",
            "data_ds",
            {"projectId": "view-proj", "datasetId": "view_ds", "tableId": "v2"},
        )

        existing_entries = [
            bigquery.AccessEntry("OWNER", "userByEmail", "owner@example.com"),
            bigquery.AccessEntry(
                None,
                "view",
                {
                    "projectId": "view-proj",
                    "datasetId": "view_ds",
                    "tableId": "stale_v",
                },
            ),
            bigquery.AccessEntry(
                None,
                "routine",
                {
                    "projectId": "view-proj",
                    "datasetId": "view_ds",
                    "routineId": "auth_fn",
                },
            ),
            bigquery.AccessEntry(
                None,
                "dataset",
                {
                    "dataset": {"projectId": "view-proj", "datasetId": "view_ds"},
                    "targetTypes": ["VIEWS"],
                },
            ),
            bigquery.AccessEntry(
                None,
                "dataset",
                {
                    "dataset": {"projectId": "other-proj", "datasetId": "other_ds"},
                    "targetTypes": ["VIEWS"],
                },
            ),
        ]

        # Default mode preserves authorised routines and authorised datasets
        view_mode_entries = compiler.update_authorised_view_access(
            "data-proj", "data_ds", existing_entries
        )
        view_ids = [
            e.entity_id["tableId"]
            for e in view_mode_entries
            if e.entity_type == "view"
        ]
        self.assertEqual(sorted(view_ids), ["v1", "v2"])
        self.assertEqual(
            len([e for e in view_mode_entries if e.entity_type == "routine"]), 1
        )
        self.assertEqual(
            len([e for e in view_mode_entries if e.entity_type == "dataset"]), 2
        )

        # Authorised dataset mode emits one dataset entry per managed view dataset
        # and deduplicates existing managed VIEWS dataset & view entries
        ds_mode_entries = compiler.update_authorised_view_access(
            "data-proj",
            "data_ds",
            existing_entries,
            use_authorised_datasets=True,
        )
        self.assertEqual(
            len([e for e in ds_mode_entries if e.entity_type == "view"]), 0
        )
        self.assertEqual(
            len([e for e in ds_mode_entries if e.entity_type == "routine"]), 1
        )
        ds_entries = [e for e in ds_mode_entries if e.entity_type == "dataset"]
        self.assertEqual(len(ds_entries), 2)
        ds_refs = sorted(
            (e.entity_id["dataset"]["projectId"], e.entity_id["dataset"]["datasetId"])
            for e in ds_entries
        )
        self.assertEqual(
            ds_refs, [("other-proj", "other_ds"), ("view-proj", "view_ds")]
        )


def main(argv):
    unittest.main()


if __name__ == "__main__":
    main(sys.argv)
