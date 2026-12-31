# This file is part of daf_butler.
#
# Developed for the LSST Data Management System.
# This product includes software developed by the LSST Project
# (http://www.lsst.org).
# See the COPYRIGHT file at the top-level directory of this distribution
# for details of code ownership.
#
# This software is dual licensed under the GNU General Public License and also
# under a 3-clause BSD license. Recipients may choose which of these licenses
# to use; please see the files gpl-3.0.txt and/or bsd_license.txt,
# respectively.  If you choose the GPL option then the following text applies
# (but note that there is still no warranty even if you opt for BSD instead):
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <http://www.gnu.org/licenses/>.

import copy
import os
import pickle
import unittest
import unittest.mock
import uuid

from lsst.daf.butler import (
    DataCoordinate,
    DatasetProvenance,
    DatasetRef,
    DatasetType,
    DimensionConfig,
    DimensionUniverse,
    FileDataset,
    InconsistentUniverseError,
    SerializedDatasetRefContainerV1,
    StorageClass,
    StorageClassFactory,
    UnknownComponentError,
)
from lsst.daf.butler._config_support import LookupKey
from lsst.daf.butler.datastore.stored_file_info import StoredFileInfo
from lsst.daf.butler.datastores.file_datastore.retrieve_artifacts import ZipIndex
from lsst.daf.butler.formatters.yaml import YamlFormatter
from lsst.resources import ResourcePath

TESTDIR = os.path.abspath(os.path.dirname(__file__))

"""Tests for datasets module.
"""


class DatasetTypeTestCase(unittest.TestCase):
    """Test for DatasetType."""

    def setUp(self) -> None:
        self.universe = DimensionUniverse()

    def testConstructor(self) -> None:
        """Test construction preserves values.

        Note that construction doesn't check for valid storageClass.
        This can only be verified for a particular schema.
        """
        datasetTypeName = "test"
        storageClass = StorageClass("test_StructuredData")
        dimensions = self.universe.conform(("visit", "instrument"))
        datasetType = DatasetType(datasetTypeName, dimensions, storageClass)
        self.assertEqual(datasetType.name, datasetTypeName)
        self.assertEqual(datasetType.storageClass, storageClass)
        self.assertEqual(datasetType.dimensions, dimensions)

        with self.assertRaises(ValueError, msg="Construct component without parent storage class"):
            DatasetType(DatasetType.nameWithComponent(datasetTypeName, "comp"), dimensions, storageClass)
        with self.assertRaises(ValueError, msg="Construct non-component with parent storage class"):
            DatasetType(datasetTypeName, dimensions, storageClass, parentStorageClass="NotAllowed")

    def testConstructor2(self) -> None:
        """Test construction from StorageClass name."""
        datasetTypeName = "test"
        storageClass = StorageClass("test_constructor2")
        StorageClassFactory().registerStorageClass(storageClass)
        dimensions = self.universe.conform(("instrument", "visit"))
        datasetType = DatasetType(datasetTypeName, dimensions, "test_constructor2")
        self.assertEqual(datasetType.name, datasetTypeName)
        self.assertEqual(datasetType.storageClass, storageClass)
        self.assertEqual(datasetType.dimensions, dimensions)

    def testLookupNames(self) -> None:
        """Test lookup keys are derived without loading storage classes."""
        dimensions = self.universe.conform(("instrument", "visit"))

        # Storage class names that are deliberately not registered. Deriving
        # lookup keys must not require the definitions to be available.
        datasetType = DatasetType("test_lookup", dimensions, "test_lookup_unregistered")
        factory = StorageClassFactory()
        self.assertNotIn("test_lookup_unregistered", factory)

        names = datasetType._lookupNames()
        self.assertEqual(
            names,
            (
                LookupKey(name="test_lookup"),
                LookupKey(dimensions=dimensions),
                LookupKey(name="test_lookup_unregistered"),
            ),
        )

        # A component adds the parent name and the parent storage class name.
        componentType = DatasetType(
            "test_lookup.comp",
            dimensions,
            "test_lookup_comp_unregistered",
            parentStorageClass="test_lookup_unregistered",
        )
        self.assertEqual(
            componentType._lookupNames(),
            (
                LookupKey(name="test_lookup.comp"),
                LookupKey(name="test_lookup"),
                LookupKey(dimensions=dimensions),
                LookupKey(name="test_lookup_comp_unregistered"),
                LookupKey(name="test_lookup_unregistered"),
            ),
        )

        # Registered storage classes give the same answer.
        registered = StorageClass("test_lookup_registered")
        factory.registerStorageClass(registered)
        self.assertEqual(
            DatasetType("test_lookup2", dimensions, registered)._lookupNames(),
            (
                LookupKey(name="test_lookup2"),
                LookupKey(dimensions=dimensions),
                LookupKey(name="test_lookup_registered"),
            ),
        )

    def testNameValidation(self) -> None:
        """Test that dataset type names only contain certain characters
        in certain positions.
        """
        dimensions = self.universe.conform(("instrument", "visit"))
        goodNames = ("a", "A", "z1", "Z1", "a_1B", "A_1b", "_a")
        badNames = ("1", "a%b", "B+Z", "T[0]")

        # Construct storage class with all the good names included as
        # components so that we can test internal consistency
        storageClass = StorageClass(
            "test_StructuredData", components={n: StorageClass("component") for n in goodNames}
        )

        for name in goodNames:
            composite = DatasetType(name, dimensions, storageClass)
            self.assertEqual(composite.name, name)
            for suffix in goodNames:
                full = DatasetType.nameWithComponent(name, suffix)
                component = composite.makeComponentDatasetType(suffix)
                self.assertEqual(component.name, full)
                assert component.parentStorageClass is not None
                self.assertEqual(component.parentStorageClass.name, "test_StructuredData")
            for suffix in badNames:
                full = DatasetType.nameWithComponent(name, suffix)
                with self.subTest(full=full):
                    with self.assertRaises(ValueError):
                        DatasetType(full, dimensions, storageClass)
        for name in badNames:
            with self.subTest(name=name):
                with self.assertRaises(ValueError):
                    DatasetType(name, dimensions, storageClass)

    def testEquality(self) -> None:
        storageA = StorageClass("test_a")
        storageB = StorageClass("test_b")
        parent = StorageClass("test")
        dimensionsA = self.universe.conform(["instrument"])
        dimensionsB = self.universe.conform(["skymap"])
        self.assertEqual(
            DatasetType(
                "a",
                dimensionsA,
                storageA,
            ),
            DatasetType(
                "a",
                dimensionsA,
                storageA,
            ),
        )
        self.assertEqual(
            DatasetType(
                "a",
                dimensionsA,
                "test_a",
            ),
            DatasetType(
                "a",
                dimensionsA,
                storageA,
            ),
        )
        self.assertEqual(
            DatasetType(
                "a",
                dimensionsA,
                storageA,
            ),
            DatasetType(
                "a",
                dimensionsA,
                "test_a",
            ),
        )
        self.assertEqual(
            DatasetType(
                "a",
                dimensionsA,
                "test_a",
            ),
            DatasetType(
                "a",
                dimensionsA,
                "test_a",
            ),
        )
        self.assertEqual(
            DatasetType("a.b", dimensionsA, "test_b", parentStorageClass=parent),
            DatasetType("a.b", dimensionsA, "test_b", parentStorageClass=parent),
        )
        self.assertEqual(
            DatasetType("a.b", dimensionsA, "test_b", parentStorageClass="parent"),
            DatasetType("a.b", dimensionsA, "test_b", parentStorageClass="parent"),
        )
        self.assertNotEqual(
            DatasetType("a.b", dimensionsA, "test_b", parentStorageClass="parent", isCalibration=True),
            DatasetType("a.b", dimensionsA, "test_b", parentStorageClass="parent", isCalibration=False),
        )
        self.assertNotEqual(
            DatasetType(
                "a",
                dimensionsA,
                storageA,
            ),
            DatasetType(
                "b",
                dimensionsA,
                storageA,
            ),
        )
        self.assertNotEqual(
            DatasetType(
                "a",
                dimensionsA,
                storageA,
            ),
            DatasetType(
                "b",
                dimensionsA,
                "test_a",
            ),
        )
        self.assertNotEqual(
            DatasetType(
                "a",
                dimensionsA,
                storageA,
            ),
            DatasetType(
                "a",
                dimensionsA,
                storageB,
            ),
        )
        self.assertNotEqual(
            DatasetType(
                "a",
                dimensionsA,
                storageA,
            ),
            DatasetType(
                "a",
                dimensionsA,
                "test_b",
            ),
        )
        self.assertNotEqual(
            DatasetType(
                "a",
                dimensionsA,
                storageA,
            ),
            DatasetType(
                "a",
                dimensionsB,
                storageA,
            ),
        )
        self.assertNotEqual(
            DatasetType(
                "a",
                dimensionsA,
                storageA,
            ),
            DatasetType(
                "a",
                dimensionsB,
                "test_a",
            ),
        )
        self.assertNotEqual(
            DatasetType("a.b", dimensionsA, "test_b", parentStorageClass=storageA),
            DatasetType("a.b", dimensionsA, "test_b", parentStorageClass=storageB),
        )
        self.assertNotEqual(
            DatasetType("a.b", dimensionsA, "test_b", parentStorageClass="storageA"),
            DatasetType("a.b", dimensionsA, "test_b", parentStorageClass="storageB"),
        )

    def testCompatibility(self) -> None:
        storageA = StorageClass("test_a", pytype=set, converters={"list": "builtins.set"})
        storageB = StorageClass("test_b", pytype=list)
        storageC = StorageClass("test_c", pytype=dict)
        self.assertTrue(storageA.can_convert(storageB))
        dimensionsA = self.universe.conform(["instrument"])

        dA = DatasetType("a", dimensionsA, storageA)
        dA2 = DatasetType("a", dimensionsA, storageB)
        self.assertNotEqual(dA, dA2)
        self.assertTrue(dA.is_compatible_with(dA))
        self.assertTrue(dA.is_compatible_with(dA2))
        self.assertFalse(dA2.is_compatible_with(dA))

        dA3 = DatasetType("a", dimensionsA, storageC)
        self.assertFalse(dA.is_compatible_with(dA3))

    def testOverrideStorageClass(self) -> None:
        storageA = StorageClass("test_a", pytype=list, converters={"dict": "builtins.list"})
        storageB = StorageClass("test_b", pytype=dict, converters={"list": "dict"})
        dimensions = self.universe.conform(["instrument"])

        dA = DatasetType("a", dimensions, storageA)
        dB = dA.overrideStorageClass(storageB)
        self.assertNotEqual(dA, dB)
        self.assertEqual(dB.storageClass, storageB)

        round_trip = dB.overrideStorageClass(storageA)
        self.assertEqual(round_trip, dA)

        # Check that parents move over. Assign a pytype to avoid using
        # object in later tests.
        parent = StorageClass("composite", pytype=tuple, components={"a": storageA, "c": storageA})
        dP = DatasetType("comp", dimensions, parent)
        dP_A = dP.makeComponentDatasetType("a")
        dp_B = dP_A.overrideStorageClass(storageB)
        self.assertEqual(dp_B.storageClass, storageB)
        self.assertEqual(dp_B.parentStorageClass, parent)

        # Check that components are checked for compatibility but parents
        # can be different.
        parent2 = StorageClass(
            "composite2",
            pytype=frozenset,
            components={"a": storageB, "c": storageB},
        )
        dP2 = DatasetType("comp", dimensions, parent2)
        # Components are compatible even though parents aren't.
        self.assertFalse(dP.is_compatible_with(dP2))
        self.assertTrue(dP2.makeComponentDatasetType("a").is_compatible_with(dP_A))

    def testJson(self) -> None:
        storageA = StorageClass("test_a")
        dimensionsA = self.universe.conform(["instrument"])
        self.assertEqual(
            DatasetType(
                "a",
                dimensionsA,
                storageA,
            ),
            DatasetType.from_json(
                DatasetType(
                    "a",
                    dimensionsA,
                    storageA,
                ).to_json(),
                self.universe,
            ),
        )
        self.assertEqual(
            DatasetType("a.b", dimensionsA, "test_b", parentStorageClass="parent"),
            DatasetType.from_json(
                DatasetType("a.b", dimensionsA, "test_b", parentStorageClass="parent").to_json(),
                self.universe,
            ),
        )

    def testSorting(self) -> None:
        """Can we sort a DatasetType"""
        storage = StorageClass("test_a")
        dimensions = self.universe.conform(["instrument"])

        d_a = DatasetType("a", dimensions, storage)
        d_f = DatasetType("f", dimensions, storage)
        d_p = DatasetType("p", dimensions, storage)

        sort = sorted([d_p, d_f, d_a])
        self.assertEqual(sort, [d_a, d_f, d_p])

        # Now with strings
        with self.assertRaises(TypeError):
            sort = sorted(["z", d_p, "c", d_f, d_a, "d"])  # type: ignore [list-item]

    def testHashability(self) -> None:
        """Test `DatasetType.__hash__`.

        This test is performed by checking that `DatasetType` entries can
        be inserted into a `set` and that unique values of its
        (`name`, `storageClass`, `dimensions`) parameters result in separate
        entries (and equal ones don't).

        This does not check for uniformity of hashing or the actual values
        of the hash function.
        """
        types: list[DatasetType] = []
        unique = 0
        storageC = StorageClass("test_c")
        storageD = StorageClass("test_d")
        for name in ["a", "b"]:
            for storageClass in [storageC, storageD]:
                for dims in [("instrument",), ("skymap",)]:
                    datasetType = DatasetType(name, self.universe.conform(dims), storageClass)
                    datasetTypeCopy = DatasetType(name, self.universe.conform(dims), storageClass)
                    types.extend((datasetType, datasetTypeCopy))
                    unique += 1  # datasetType should always equal its copy
        self.assertEqual(len(set(types)), unique)  # all other combinations are unique

        # also check that hashes of instances constructed with StorageClass
        # name matches hashes of instances constructed with instances
        dimensions = self.universe.conform(["instrument"])
        self.assertEqual(
            hash(DatasetType("a", dimensions, storageC)), hash(DatasetType("a", dimensions, "test_c"))
        )
        self.assertEqual(
            hash(DatasetType("a", dimensions, "test_c")), hash(DatasetType("a", dimensions, "test_c"))
        )
        self.assertNotEqual(
            hash(DatasetType("a", dimensions, storageC)), hash(DatasetType("a", dimensions, "test_d"))
        )
        self.assertNotEqual(
            hash(DatasetType("a", dimensions, storageD)), hash(DatasetType("a", dimensions, "test_c"))
        )
        self.assertNotEqual(
            hash(DatasetType("a", dimensions, "test_c")), hash(DatasetType("a", dimensions, "test_d"))
        )

    def testDeepCopy(self) -> None:
        """Test that we can copy a dataset type."""
        storageClass = StorageClass("test_copy")
        datasetTypeName = "test"
        dimensions = self.universe.conform(("instrument", "visit"))
        datasetType = DatasetType(datasetTypeName, dimensions, storageClass)
        dcopy = copy.deepcopy(datasetType)
        self.assertEqual(dcopy, datasetType)

        # Now with calibration flag set
        datasetType = DatasetType(datasetTypeName, dimensions, storageClass, isCalibration=True)
        dcopy = copy.deepcopy(datasetType)
        self.assertEqual(dcopy, datasetType)
        self.assertTrue(dcopy.isCalibration())

        # And again with a composite
        componentStorageClass = StorageClass("copy_component")
        componentDatasetType = DatasetType(
            DatasetType.nameWithComponent(datasetTypeName, "comp"),
            dimensions,
            componentStorageClass,
            parentStorageClass=storageClass,
        )
        dcopy = copy.deepcopy(componentDatasetType)
        self.assertEqual(dcopy, componentDatasetType)

    def testPickle(self) -> None:
        """Test pickle support."""
        storageClass = StorageClass("test_pickle")
        datasetTypeName = "test"
        dimensions = self.universe.conform(("instrument", "visit"))
        # Un-pickling requires that storage class is registered with factory.
        StorageClassFactory().registerStorageClass(storageClass)
        datasetType = DatasetType(datasetTypeName, dimensions, storageClass)
        datasetTypeOut = pickle.loads(pickle.dumps(datasetType))
        self.assertIsInstance(datasetTypeOut, DatasetType)
        self.assertEqual(datasetType.name, datasetTypeOut.name)
        self.assertEqual(datasetType.dimensions, datasetTypeOut.dimensions)
        self.assertEqual(datasetType.storageClass, datasetTypeOut.storageClass)
        self.assertIsNone(datasetTypeOut.parentStorageClass)
        self.assertIs(datasetType.isCalibration(), datasetTypeOut.isCalibration())
        self.assertFalse(datasetTypeOut.isCalibration())

        datasetType = DatasetType(datasetTypeName, dimensions, storageClass, isCalibration=True)
        datasetTypeOut = pickle.loads(pickle.dumps(datasetType))
        self.assertIs(datasetType.isCalibration(), datasetTypeOut.isCalibration())
        self.assertTrue(datasetTypeOut.isCalibration())

        # And again with a composite
        componentStorageClass = StorageClass("pickle_component")
        StorageClassFactory().registerStorageClass(componentStorageClass)
        componentDatasetType = DatasetType(
            DatasetType.nameWithComponent(datasetTypeName, "comp"),
            dimensions,
            componentStorageClass,
            parentStorageClass=storageClass,
        )
        datasetTypeOut = pickle.loads(pickle.dumps(componentDatasetType))
        self.assertIsInstance(datasetTypeOut, DatasetType)
        self.assertEqual(componentDatasetType.name, datasetTypeOut.name)
        self.assertEqual(componentDatasetType.dimensions.names, datasetTypeOut.dimensions.names)
        self.assertEqual(componentDatasetType.storageClass, datasetTypeOut.storageClass)
        self.assertEqual(componentDatasetType.parentStorageClass, datasetTypeOut.parentStorageClass)
        self.assertEqual(datasetTypeOut.parentStorageClass.name, storageClass.name)
        self.assertEqual(datasetTypeOut, componentDatasetType)

        # Now with a string and not a real storage class to test that
        # pickling doesn't force the StorageClass to be resolved
        componentDatasetType = DatasetType(
            DatasetType.nameWithComponent(datasetTypeName, "comp"),
            dimensions,
            "StrangeComponent",
            parentStorageClass="UnknownParent",
        )
        datasetTypeOut = pickle.loads(pickle.dumps(componentDatasetType))
        self.assertEqual(datasetTypeOut, componentDatasetType)
        self.assertEqual(datasetTypeOut._parentStorageClassName, componentDatasetType._parentStorageClassName)

    def test_composites(self) -> None:
        """Test components within composite DatasetTypes."""
        storageClassA = StorageClass("compA")
        storageClassB = StorageClass("compB")
        storageClass = StorageClass(
            "test_composite", components={"compA": storageClassA, "compB": storageClassB}
        )
        self.assertTrue(storageClass.isComposite())
        self.assertFalse(storageClassA.isComposite())
        self.assertFalse(storageClassB.isComposite())

        dimensions = self.universe.conform(("instrument", "visit"))

        datasetTypeComposite = DatasetType("composite", dimensions, storageClass)
        datasetTypeComponentA = datasetTypeComposite.makeComponentDatasetType("compA")
        datasetTypeComponentB = datasetTypeComposite.makeComponentDatasetType("compB")

        self.assertTrue(datasetTypeComposite.isComposite())
        self.assertFalse(datasetTypeComponentA.isComposite())
        self.assertTrue(datasetTypeComponentB.isComponent())
        self.assertFalse(datasetTypeComposite.isComponent())

        self.assertEqual(datasetTypeComposite.name, "composite")
        self.assertEqual(datasetTypeComponentA.name, "composite.compA")
        self.assertEqual(datasetTypeComponentB.component(), "compB")
        self.assertEqual(datasetTypeComposite.nameAndComponent(), ("composite", None))
        self.assertEqual(datasetTypeComponentA.nameAndComponent(), ("composite", "compA"))

        self.assertEqual(datasetTypeComponentA.parentStorageClass, storageClass)
        self.assertEqual(datasetTypeComponentB.parentStorageClass, storageClass)
        self.assertIsNone(datasetTypeComposite.parentStorageClass)

        with self.assertRaises(UnknownComponentError):
            datasetTypeComposite.makeComponentDatasetType("compF")

        with self.assertRaises(UnknownComponentError):
            datasetTypeComposite.componentTypeName("unknown")


class DatasetRefTestCase(unittest.TestCase):
    """Test for DatasetRef."""

    def setUp(self) -> None:
        self.universe = DimensionUniverse()
        datasetTypeName = "test"
        self.componentStorageClass1 = StorageClass("Component1")
        self.componentStorageClass2 = StorageClass("Component2")
        self.parentStorageClass = StorageClass(
            "Parent", components={"a": self.componentStorageClass1, "b": self.componentStorageClass2}
        )
        sc_factory = StorageClassFactory()
        sc_factory.registerStorageClass(self.componentStorageClass1)
        sc_factory.registerStorageClass(self.componentStorageClass2)
        sc_factory.registerStorageClass(self.parentStorageClass)
        dimensions = self.universe.conform(("instrument", "visit"))
        self.dataId = DataCoordinate.standardize(
            dict(instrument="DummyCam", visit=42), universe=self.universe
        )
        self.datasetType = DatasetType(datasetTypeName, dimensions, self.parentStorageClass)

    def _make_datastore_records(self, ref: DatasetRef, *paths: str) -> DatasetRef:
        """Return an updated dataset ref with datastore records."""
        opaque_table_name = "datastore_records"
        datastore_records = {
            opaque_table_name: [
                StoredFileInfo(
                    formatter="",
                    path=path,
                    storageClass=ref.datasetType.storageClass,
                    component=None,
                    checksum=None,
                    file_size=1,
                )
                for path in paths
            ]
        }
        return ref.replace(datastore_records=datastore_records)

    def testConstructor(self) -> None:
        """Test that construction preserves and validates values."""
        # Constructing a ref requires a run.
        with self.assertRaises(TypeError):
            DatasetRef(self.datasetType, self.dataId, id=uuid.uuid4())  # type: ignore [call-arg]

        # Constructing an unresolved ref with run and/or components should
        # issue a ref with an id.
        run = "somerun"
        ref = DatasetRef(self.datasetType, self.dataId, run=run)
        self.assertEqual(ref.datasetType, self.datasetType)
        self.assertEqual(
            ref.dataId, DataCoordinate.standardize(self.dataId, universe=self.universe), msg=ref.dataId
        )
        self.assertIsNotNone(ref.id)

        # Passing a data ID that is missing dimensions should fail.
        # Create a full DataCoordinate to ensure that we are testing the
        # right thing.
        dimensions = self.universe.conform(("instrument",))
        dataId = DataCoordinate.standardize(instrument="DummyCam", dimensions=dimensions)
        with self.assertRaises(KeyError):
            DatasetRef(self.datasetType, dataId, run="run")
        # Constructing a resolved ref should preserve run as well as everything
        # else.
        id_ = uuid.uuid4()
        ref = DatasetRef(self.datasetType, self.dataId, id=id_, run=run)
        self.assertEqual(ref.datasetType, self.datasetType)
        self.assertEqual(
            ref.dataId, DataCoordinate.standardize(self.dataId, universe=self.universe), msg=ref.dataId
        )
        self.assertIsInstance(ref.dataId, DataCoordinate)
        self.assertEqual(ref.id, id_)
        self.assertEqual(ref.run, run)

        with self.assertRaises(ValueError):
            DatasetRef(self.datasetType, self.dataId, run=run, id_generation_mode=42)  # type: ignore

    def testSorting(self) -> None:
        """Can we sort a DatasetRef"""
        # All refs have the same run.
        dimensions = self.universe.conform(("instrument", "visit"))
        ref1 = DatasetRef(
            self.datasetType,
            DataCoordinate.standardize(instrument="DummyCam", visit=1, dimensions=dimensions),
            run="run",
        )
        ref2 = DatasetRef(
            self.datasetType,
            DataCoordinate.standardize(instrument="DummyCam", visit=10, dimensions=dimensions),
            run="run",
        )
        ref3 = DatasetRef(
            self.datasetType,
            DataCoordinate.standardize(instrument="DummyCam", visit=22, dimensions=dimensions),
            run="run",
        )

        # Enable detailed diff report
        self.maxDiff = None

        # This will sort them on visit number
        sort = sorted([ref3, ref1, ref2])
        self.assertEqual(sort, [ref1, ref2, ref3], msg=f"Got order: {[r.dataId for r in sort]}")

        # Now include different runs.
        ref1 = DatasetRef(
            self.datasetType,
            DataCoordinate.standardize(instrument="DummyCam", visit=43, dimensions=dimensions),
            run="b",
        )
        self.assertEqual(ref1.run, "b")
        ref4 = DatasetRef(
            self.datasetType,
            DataCoordinate.standardize(instrument="DummyCam", visit=10, dimensions=dimensions),
            run="b",
        )
        ref2 = DatasetRef(
            self.datasetType,
            DataCoordinate.standardize(instrument="DummyCam", visit=4, dimensions=dimensions),
            run="a",
        )
        ref3 = DatasetRef(
            self.datasetType,
            DataCoordinate.standardize(instrument="DummyCam", visit=104, dimensions=dimensions),
            run="c",
        )

        # This will sort them on run before visit
        sort = sorted([ref3, ref1, ref2, ref4])
        self.assertEqual(sort, [ref2, ref4, ref1, ref3], msg=f"Got order: {[r.dataId for r in sort]}")

        # Now with strings
        with self.assertRaises(TypeError):
            sort = sorted(["z", ref1, "c"])  # type: ignore [list-item]

    def testOverrideStorageClass(self) -> None:
        storageA = StorageClass("test_a", pytype=list)

        ref = DatasetRef(self.datasetType, self.dataId, run="somerun")

        ref_new = ref.overrideStorageClass(storageA)
        self.assertNotEqual(ref, ref_new)
        self.assertEqual(ref_new.datasetType.storageClass, storageA)
        self.assertEqual(ref_new.overrideStorageClass(ref.datasetType.storageClass), ref)
        self.assertTrue(ref.is_compatible_with(ref_new))
        with self.assertRaises(AttributeError):
            ref_new.is_compatible_with(None)  # type: ignore

        # Check different code paths of incompatibility.
        ref_incompat = DatasetRef(ref.datasetType, ref.dataId, run="somerun2", id=ref.id)
        self.assertFalse(ref.is_compatible_with(ref_incompat))  # bad run
        ref_incompat = DatasetRef(ref.datasetType, ref.dataId, run="somerun")
        self.assertFalse(ref.is_compatible_with(ref_incompat))  # bad ID

        incompatible_sc = StorageClass("my_int", pytype=int)
        with self.assertRaises(ValueError):
            # Do not test against "ref" because it has a default storage class
            # of "object" which is compatible with everything.
            ref_new.overrideStorageClass(incompatible_sc)

    def testReplace(self) -> None:
        """Test for `DatasetRef.replace` method."""
        ref = DatasetRef(self.datasetType, self.dataId, run="somerun")

        ref2 = ref.replace(run="somerun2")
        self.assertEqual(ref2.run, "somerun2")
        self.assertIsNotNone(ref2.id)
        self.assertNotEqual(ref2.id, ref.id)

        ref3 = ref.replace(run="somerun3", id=ref2.id)
        self.assertEqual(ref3.run, "somerun3")
        self.assertEqual(ref3.id, ref2.id)

        ref4 = ref.replace(id=ref2.id)
        self.assertEqual(ref4.run, "somerun")
        self.assertEqual(ref4.id, ref2.id)

        ref5 = ref.replace()
        self.assertEqual(ref5.run, "somerun")
        self.assertEqual(ref5, ref)

        self.assertIsNone(ref5._datastore_records)
        ref5 = ref5.replace(datastore_records={})
        self.assertEqual(ref5._datastore_records, {})
        ref5 = ref5.replace(datastore_records=None)
        self.assertIsNone(ref5._datastore_records)

    def testPickle(self) -> None:
        ref = DatasetRef(self.datasetType, self.dataId, run="somerun")
        s = pickle.dumps(ref)
        self.assertEqual(pickle.loads(s), ref)

    def testJson(self) -> None:
        ref = DatasetRef(self.datasetType, self.dataId, run="somerun")
        s = ref.to_json()
        self.assertEqual(DatasetRef.from_json(s, universe=self.universe), ref)

        # Also test ref with datastore records, serialization does not
        # preserve those.
        ref = self._make_datastore_records(ref, "/path1", "/path2")
        s = ref.to_json()
        ref2 = DatasetRef.from_json(s, universe=self.universe)
        self.assertEqual(ref2, ref)
        self.assertIsNone(ref2._datastore_records)

    def testFileDataset(self) -> None:
        ref = DatasetRef(self.datasetType, self.dataId, run="somerun")
        file_dataset = FileDataset(path="something.yaml", refs=ref)
        self.assertEqual(file_dataset.refs, [ref])

        ref2 = DatasetRef(self.datasetType, self.dataId, run="somerun2")
        with self.assertRaises(ValueError):
            FileDataset(path="other.yaml", refs=[ref, ref2])

        serialized = file_dataset.to_simple()
        self.assertEqual(serialized.path, "something.yaml")
        self.assertEqual(len(serialized.refs), 1)
        serialized_ref = serialized.refs[ref.id]
        self.assertEqual(serialized_ref.run, ref.run)
        self.assertEqual(serialized_ref.dataset_type_name, self.datasetType.name)
        self.assertEqual(serialized_ref.data_id, dict(ref.dataId.mapping))

        def load_dataset_type(name: str) -> DatasetType:
            self.assertEqual(name, ref.datasetType.name)
            return self.datasetType

        deserialized = file_dataset.from_simple(
            serialized, universe=ref.dimensions.universe, dataset_type_loader=load_dataset_type
        )
        self.assertEqual(deserialized.formatter, file_dataset.formatter)
        self.assertEqual(deserialized.refs, file_dataset.refs)
        self.assertEqual(deserialized.path, file_dataset.path)

        file_dataset.formatter = "lsst.daf.butler.formatters.json.JsonFormatter"
        file_dataset_from_string_formatter = FileDataset.from_simple(
            file_dataset.to_simple(), dataset_type_loader=load_dataset_type, universe=ref.dimensions.universe
        )
        self.assertEqual(
            file_dataset_from_string_formatter.formatter, "lsst.daf.butler.formatters.json.JsonFormatter"
        )

        file_dataset.formatter = YamlFormatter
        file_dataset_from_class_formatter = FileDataset.from_simple(
            file_dataset.to_simple(), dataset_type_loader=load_dataset_type, universe=ref.dimensions.universe
        )
        self.assertEqual(
            file_dataset_from_class_formatter.formatter, "lsst.daf.butler.formatters.yaml.YamlFormatter"
        )

    def test_container(self) -> None:
        ref1 = DatasetRef(self.datasetType, self.dataId, run="somerun")
        ref2 = ref1.replace(run="somerun2")

        container = SerializedDatasetRefContainerV1.from_refs([ref1, ref2])
        self.assertEqual(len(container), 2)

        new_refs = container.to_refs(universe=self.universe)
        self.assertEqual(new_refs, [ref1, ref2])

    def test_dataset_provenance_names(self) -> None:
        """Test that the names of extra provenance values and of dimensions can
        have digits, and that extra values keep their names in a round trip.
        """
        dimensions = self.universe.conform(("htm7",))
        dataset_type = DatasetType("shard", dimensions, "StructuredDataDict")
        ref = DatasetRef(
            dataset_type, DataCoordinate.standardize(htm7=131072, dimensions=dimensions), run="run"
        )
        extra = {"n_coeff2": 7, "psf90": 0.8, "with space": True, "mixedCase": "x"}
        prov = DatasetProvenance()
        prov.add_input(ref)
        prov.add_extra_provenance(ref.id, extra)
        butler = unittest.mock.Mock()
        butler.get_dataset.return_value = ref
        butler.get_many_datasets.return_value = [ref]
        for prefix, sep in (("", "."), ("lsst butler", " "), ("LSST BUTLER", " "), ("LSST BUTLER", "→")):
            with self.subTest(prefix=prefix, sep=sep):
                prov_dict = prov.to_flat_dict(ref, prefix=prefix, sep=sep)
                new_prov, new_ref = DatasetProvenance.from_flat_dict(prov_dict, butler)
                self.assertEqual(new_ref, ref)
                if prefix.isupper():
                    self.assertEqual(new_prov.extras[ref.id], {k.upper(): v for k, v in extra.items()})
                else:
                    self.assertEqual(new_prov.extras[ref.id], extra)
                DatasetProvenance.strip_provenance_from_flat_dict(prov_dict)
                self.assertEqual(prov_dict, {})

    def test_dataset_provenance(self) -> None:
        """Test that dataset provenance can be stored."""
        dimensions = self.universe.conform(("instrument", "visit"))
        ref1 = DatasetRef(self.datasetType, self.dataId, run="somerun")
        ref2 = DatasetRef(
            self.datasetType,
            DataCoordinate.standardize(instrument="DummyCam", visit=10, dimensions=dimensions),
            run="run",
        )
        ref3 = DatasetRef(
            self.datasetType,
            DataCoordinate.standardize(instrument="DummyCam", visit=22, dimensions=dimensions),
            run="run",
        )

        quantum_id = uuid.uuid4()
        prov = DatasetProvenance(quantum_id=quantum_id)
        prov.add_input(ref2)
        prov.add_input(ref3)
        prov.add_input(ref2)  # no-op which should leave ref2 still ahead of ref3 in output.
        extra_id = uuid.uuid4()
        prov.add_extra_provenance(
            ref2.id, {"extra_string": "value", "extra_number": 42, "extra_id": extra_id}
        )

        with self.assertRaises(ValueError):
            prov.add_extra_provenance(ref2.id, {"extra_string": "value", "extra_number": 42, "id": extra_id})

        with self.assertRaises(ValueError):
            # Unknown dataset.
            prov.add_extra_provenance(ref1.id, {"extra": 42})

        expected = {
            "id": ref1.id,
            "datasettype": "test",
            "dataid.instrument": "DummyCam",
            "dataid.visit": 42,
            "run": "somerun",
            "quantum": quantum_id,
            "n_inputs": 2,
            "input.0.datasettype": "test",
            "input.0.run": "run",
            "input.0.id": ref2.id,
            "input.0.extra_number": 42,
            "input.0.extra_string": "value",
            "input.0.extra_id": extra_id,
            "input.1.datasettype": "test",
            "input.1.run": "run",
            "input.1.id": ref3.id,
        }

        prov_dict = prov.to_flat_dict(ref1, sep=".")
        self.assertEqual(prov_dict, expected)
        DatasetProvenance.strip_provenance_from_flat_dict(prov_dict)
        self.assertEqual(prov_dict, {})

        expected = {
            "id": ref1.id,
            "datasettype": "test",
            "dataid.instrument": "DummyCam",
            "dataid.visit": 42,
            "run": "somerun",
            "quantum": quantum_id,
            "n_inputs": 2,
        }

        prov_dict = prov.to_flat_dict(ref1, sep=".", max_inputs=1)
        self.assertEqual(prov_dict, expected)
        DatasetProvenance.strip_provenance_from_flat_dict(prov_dict)
        self.assertEqual(prov_dict, {})

        expected = {
            "id": ref1.id,
            "datasettype": "test",
            "dataid.instrument": "DummyCam",
            "dataid.visit": 42,
            "run": "somerun",
            "quantum": quantum_id,
            "n_inputs": 2,
            "input.0.id": ref2.id,
            "input.0.extra_number": 42,
            "input.0.extra_string": "value",
            "input.0.extra_id": extra_id,
            "input.1.id": ref3.id,
        }

        prov_dict = prov.to_flat_dict(ref1, sep=".", store_minimalist_inputs=True)
        self.assertEqual(prov_dict, expected)
        DatasetProvenance.strip_provenance_from_flat_dict(prov_dict)
        self.assertEqual(prov_dict, {})

        prov_dict = prov.to_flat_dict(ref1, prefix="", sep=".", simple_types=True)
        self.assertEqual(prov_dict["id"], str(ref1.id))
        self.assertEqual(prov_dict["quantum"], str(quantum_id))
        self.assertEqual(prov_dict["input.0.id"], str(ref2.id))
        self.assertEqual(prov_dict["input.0.extra_id"], str(extra_id))
        DatasetProvenance.strip_provenance_from_flat_dict(prov_dict)
        self.assertEqual(prov_dict, {})

        for prefix, sep in (
            ("LSST BUTLER 🔭", " "),  # Unicode in prefix.
            ("LSST*BUTLER 🔭", " "),  # regex character.
            ("LSST*BUTLER", "+"),  # two regex characters.
            ("LSST_BUTLER", "\\"),  # backslash for extra difficulty.
            ("LSST BUTLER 🔭", "→"),  # Unicode separator.
        ):
            prov_dict = prov.to_flat_dict(ref1, prefix=prefix, sep=sep)
            self.assertIn(f"{prefix}{sep}RUN", prov_dict)
            self.assertIn(f"{prefix}{sep}INPUT{sep}0{sep}EXTRA_NUMBER", prov_dict)
            self.assertEqual(prov_dict[f"{prefix}{sep}RUN"], "somerun")
            self.assertEqual(prov_dict[f"{prefix}{sep}INPUT{sep}0{sep}EXTRA_NUMBER"], 42)
            DatasetProvenance.strip_provenance_from_flat_dict(prov_dict)
            self.assertEqual(prov_dict, {})

        # Prefix has no case so lower case assumed.
        prov_dict = prov.to_flat_dict(ref1, prefix="🔭 LSST BUTLER", sep="→")
        self.assertIn("🔭 LSST BUTLER→run", prov_dict)
        self.assertIn("🔭 LSST BUTLER→input→0→extra_number", prov_dict)
        self.assertEqual(prov_dict["🔭 LSST BUTLER→run"], "somerun")
        self.assertEqual(prov_dict["🔭 LSST BUTLER→input→0→extra_number"], 42)
        DatasetProvenance.strip_provenance_from_flat_dict(prov_dict)
        self.assertEqual(prov_dict, {})

        # Prefix has no case but force upper.
        prov_dict = prov.to_flat_dict(ref1, prefix="🔭 LSST BUTLER", sep="→", use_upper=True)
        self.assertIn("🔭 LSST BUTLER→RUN", prov_dict)
        self.assertIn("🔭 LSST BUTLER→INPUT→0→EXTRA_NUMBER", prov_dict)
        self.assertEqual(prov_dict["🔭 LSST BUTLER→RUN"], "somerun")
        self.assertEqual(prov_dict["🔭 LSST BUTLER→INPUT→0→EXTRA_NUMBER"], 42)
        DatasetProvenance.strip_provenance_from_flat_dict(prov_dict)
        self.assertEqual(prov_dict, {})

        prov_dict = prov.to_flat_dict(None, prefix="butler", sep=" ")
        self.assertNotIn("butler run", prov_dict)
        self.assertIn("butler quantum", prov_dict)
        DatasetProvenance.strip_provenance_from_flat_dict(prov_dict)
        self.assertEqual(prov_dict, {})

        # Check that an empty provenance returns empty dict with no ref.
        prov2 = DatasetProvenance()
        prov_dict = prov2.to_flat_dict(None)
        self.assertEqual(prov_dict, {})
        DatasetProvenance.strip_provenance_from_flat_dict(prov_dict)
        self.assertEqual(prov_dict, {})

        # Check that an empty provenance with a ref returns info just for
        # that ref. Use separator that needs escaping in a regex.
        prov_dict = prov2.to_flat_dict(ref1, prefix="", sep="*")
        expected = {
            "id": ref1.id,
            "datasettype": "test",
            "dataid*instrument": "DummyCam",
            "dataid*visit": 42,
            "run": "somerun",
            "n_inputs": 0,
        }
        self.assertEqual(prov_dict, expected)
        DatasetProvenance.strip_provenance_from_flat_dict(prov_dict)
        self.assertEqual(prov_dict, {})

        # Test with empty provenance with ref that has no dataId.
        datasetType = DatasetType("empty", self.universe.empty, self.parentStorageClass)
        empty_ref = DatasetRef(datasetType, {}, "empty_run")
        prov3 = DatasetProvenance()
        prov_dict = prov3.to_flat_dict(empty_ref)
        expected = {
            "id": empty_ref.id,
            "datasettype": "empty",
            "run": "empty_run",
            "n_inputs": 0,
        }
        self.assertEqual(prov_dict, expected)
        DatasetProvenance.strip_provenance_from_flat_dict(prov_dict)
        self.assertEqual(prov_dict, {})

        prov_dict = prov3.to_flat_dict(empty_ref, prefix="x-yz", sep="-")
        expected = {
            "x-yz-id": empty_ref.id,
            "x-yz-datasettype": "empty",
            "x-yz-run": "empty_run",
            "x-yz-n_inputs": 0,
        }
        self.assertEqual(prov_dict, expected)
        DatasetProvenance.strip_provenance_from_flat_dict(prov_dict)
        self.assertEqual(prov_dict, {})

        with self.assertRaises(ValueError):
            prov3.to_flat_dict(empty_ref, sep="##")
        with self.assertRaises(ValueError):
            prov3.to_flat_dict(empty_ref, sep="a")
        with self.assertRaises(ValueError):
            prov3.to_flat_dict(empty_ref, sep="1")
        with self.assertRaises(ValueError):
            prov3.to_flat_dict(empty_ref, sep="_")
        with self.assertRaises(ValueError):
            prov3.to_flat_dict(empty_ref, sep="Σ")

        # Dictionary with inconsistent prefixes and separators.
        test_dicts = (
            {
                "xyz-dataid.instrument": "LATISS",
            },
            {
                "xyz-dataid-detector": 10,
                "abc-dataid-instrument": "LATISS",
            },
            {
                "abc.input.0.id": "id",
                "xyz.input.0.run": "run",
                "abc.dataid.instrument": "latiss",
            },
            {
                "abc.input.0.id": "id0",
                "abc input 0 id": "id1",
            },
        )
        for prov_dict in test_dicts:
            with self.assertRaises(ValueError):
                DatasetProvenance.strip_provenance_from_flat_dict(prov_dict)


class ConformToUniverseTestCase(unittest.TestCase):
    """Tests for DatasetType.conform_to and DatasetRef.conform_to."""

    def setUp(self) -> None:
        self.universe = DimensionUniverse()
        self.storageClass = StorageClass("test_conform_StructuredData")

    def _make_universe(
        self, version_offset: int, **element_overrides: dict[str, object] | None
    ) -> DimensionUniverse:
        """Make a universe derived from the default one with a different
        version and optional per-element configuration overrides.  An
        override of `None` removes the element entirely.
        """
        config = DimensionConfig()
        config["version"] = config["version"] + version_offset
        for element, overrides in element_overrides.items():
            if overrides is None:
                del config["elements", element]
            else:
                for key, value in overrides.items():
                    config["elements", element, key] = value
        return DimensionUniverse(config)

    def _load_old_universe(self, version: int) -> DimensionUniverse:
        """Load a historical daf_butler universe from its frozen
        configuration.
        """
        config = DimensionConfig(
            f"resource://lsst.daf.butler/configs/old_dimensions/daf_butler_universe{version}.yaml"
        )
        return DimensionUniverse(config)

    def test_dataset_type_same_universe(self) -> None:
        """Test that conforming to the dataset type's own universe returns
        the same object.
        """
        dataset_type = DatasetType(
            "test", self.universe.conform(["detector"]), self.storageClass, isCalibration=True
        )
        self.assertIs(dataset_type.conform_to(self.universe), dataset_type)

    def test_dataset_type_compatible_universe(self) -> None:
        """Test conforming a dataset type to a different but compatible
        universe.
        """
        other = self._make_universe(1000)
        dataset_type = DatasetType(
            "test", self.universe.conform(["detector"]), self.storageClass, isCalibration=True
        )
        conformed = dataset_type.conform_to(other)
        self.assertIs(conformed.dimensions.universe, other)
        self.assertEqual(conformed.dimensions.names, dataset_type.dimensions.names)
        self.assertEqual(conformed.storageClass_name, dataset_type.storageClass_name)
        self.assertTrue(conformed.isCalibration())
        self.assertEqual(conformed, dataset_type)

    def test_dataset_type_old_universe(self) -> None:
        """Test conforming a dataset type between two real historical
        universes in which the relevant dimension group is unchanged.
        """
        # Both universes are pinned so that this test is unaffected by what
        # the default universe happens to be.
        universe7 = self._load_old_universe(7)
        universe8 = self._load_old_universe(8)
        dataset_type = DatasetType("test", universe7.conform(["visit"]), self.storageClass)
        conformed = dataset_type.conform_to(universe8)
        self.assertIs(conformed.dimensions.universe, universe8)
        self.assertEqual(conformed.dimensions.names, dataset_type.dimensions.names)
        # And back again.
        round_tripped = conformed.conform_to(universe7)
        self.assertIs(round_tripped.dimensions.universe, universe7)
        self.assertEqual(round_tripped, dataset_type)

    def test_dataset_type_old_universe_incompatible(self) -> None:
        """Test conforming a dataset type between two real historical
        universes in which the relevant dimension group changed.
        """
        # In universe 2 a visit group did not include day_obs, so it conforms
        # to a larger group in universe 8.
        universe2 = self._load_old_universe(2)
        universe8 = self._load_old_universe(8)
        dataset_type = DatasetType("test", universe2.conform(["visit"]), self.storageClass)
        with self.assertRaisesRegex(InconsistentUniverseError, "different from the conforming set"):
            dataset_type.conform_to(universe8)

    def test_dataset_type_component(self) -> None:
        """Test conforming a component dataset type."""
        component_storage_class = StorageClass("test_conform_Component")
        parent_storage_class = StorageClass(
            "test_conform_Parent",
            components={"a": component_storage_class, "b": component_storage_class},
        )
        other = self._make_universe(1000)
        dataset_type = DatasetType(
            "test.a",
            self.universe.conform(["detector"]),
            component_storage_class,
            parentStorageClass=parent_storage_class,
        )
        conformed = dataset_type.conform_to(other)
        self.assertIs(conformed.dimensions.universe, other)
        self.assertEqual(conformed, dataset_type)

    def test_dataset_type_missing_dimension(self) -> None:
        """Test that conforming to a universe that lacks one of the dataset
        type's dimensions fails.
        """
        other = self._make_universe(1001, subfilter=None)
        dataset_type = DatasetType("test", self.universe.conform(["subfilter"]), self.storageClass)
        with self.assertRaisesRegex(InconsistentUniverseError, "do not all exist"):
            dataset_type.conform_to(other)

    def test_dataset_type_changed_required(self) -> None:
        """Test that conforming to a universe in which the same dimension
        names have a different required/implied split fails.
        """
        # In this universe a physical_filter group has the same dimension
        # names as in the default universe, but band is required rather than
        # implied.
        other = self._make_universe(1002, physical_filter={"requires": ["instrument", "band"], "implies": []})
        dataset_type = DatasetType("test", self.universe.conform(["physical_filter"]), self.storageClass)
        with self.assertRaisesRegex(InconsistentUniverseError, "different from the conforming set"):
            dataset_type.conform_to(other)

    def test_dataset_type_different_namespace(self) -> None:
        """Test that conforming to a universe with a different namespace
        fails.
        """
        config = DimensionConfig()
        config["namespace"] = "test_conform"
        other = DimensionUniverse(config)
        dataset_type = DatasetType("test", self.universe.conform(["detector"]), self.storageClass)
        with self.assertRaisesRegex(InconsistentUniverseError, "different namespace"):
            dataset_type.conform_to(other)

    def test_dataset_ref(self) -> None:
        """Test conforming a dataset ref to a different but compatible
        universe.
        """
        other = self._make_universe(1000)
        dataset_type = DatasetType("test", self.universe.conform(["physical_filter"]), self.storageClass)
        data_id = DataCoordinate.standardize(
            {"instrument": "DummyCam", "physical_filter": "d-r", "band": "r"}, universe=self.universe
        )
        self.assertTrue(data_id.hasFull())
        ref = DatasetRef(dataset_type, data_id, run="somerun")
        self.assertIs(ref.conform_to(self.universe), ref)
        conformed = ref.conform_to(other)
        self.assertIs(conformed.datasetType.dimensions.universe, other)
        self.assertEqual(conformed.id, ref.id)
        self.assertEqual(conformed.run, ref.run)
        self.assertEqual(dict(conformed.dataId.required), dict(ref.dataId.required))


class ZipIndexTestCase(unittest.TestCase):
    """Test that a ZipIndex can be read."""

    def test_v1(self):
        """Read a v1 serialization."""
        path = os.path.join(TESTDIR, "data", "zip_index.json")
        with open(path) as fd:
            index = ZipIndex.model_validate_json(fd.read())

        self.assertEqual(index.index_version, "V1")
        self.assertEqual(len(index), 17)
        self.assertEqual(len(index.refs), 4)

        # Reconstruct the refs using the required universe.
        universe_version = index.refs.universe_version
        namespace = index.refs.universe_namespace
        universe_path = ResourcePath(
            f"resource://lsst.daf.butler/configs/old_dimensions/{namespace}_universe{universe_version}.yaml"
        )
        dimension_config = DimensionConfig(universe_path)
        universe = DimensionUniverse(dimension_config)
        refs = index.refs.to_refs(universe=universe)
        self.assertEqual(len(refs), 4)
        self.assertFalse(refs[0].dataId.hasRecords())

        # Read an index with records attached.
        path = os.path.join(TESTDIR, "data", "zip_index_with_records.json")
        with open(path) as fd:
            index = ZipIndex.model_validate_json(fd.read())
        refs = index.refs.to_refs(universe=universe)
        self.assertEqual(len(refs), 2)
        self.assertTrue(refs[0].dataId.hasRecords())


if __name__ == "__main__":
    unittest.main()
