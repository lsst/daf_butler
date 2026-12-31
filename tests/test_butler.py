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

"""Tests for Butler."""

from __future__ import annotations

import itertools
import json
import logging
import os
import pathlib
import pickle
import re
import shutil
import tempfile
import unittest
import unittest.mock
import uuid
import warnings
import weakref
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, cast

import astropy.time

from lsst.daf.butler import (
    Butler,
    ButlerConfig,
    ButlerMetrics,
    ButlerRepoIndex,
    CollectionCycleError,
    CollectionType,
    Config,
    DataCoordinate,
    DatasetExistence,
    DatasetNotFoundError,
    DatasetProvenance,
    DatasetRef,
    DatasetType,
    DimensionRecord,
    FileDataset,
    NoDefaultCollectionError,
    StorageClassFactory,
    Timespan,
    ValidationError,
    script,
)
from lsst.daf.butler._rubin.file_datasets import transfer_datasets_to_datastore
from lsst.daf.butler._rubin.temporary_for_ingest import TemporaryForIngest
from lsst.daf.butler._rubin.transfer_datasets_in_place import transfer_datasets_in_place
from lsst.daf.butler.datastore import NullDatastore
from lsst.daf.butler.datastore.file_templates import FileTemplate, FileTemplateValidationError
from lsst.daf.butler.datastores.file_datastore.retrieve_artifacts import ZipIndex
from lsst.daf.butler.datastores.fileDatastore import FileDatastore
from lsst.daf.butler.direct_butler import DirectButler
from lsst.daf.butler.registry import (
    CollectionError,
    CollectionTypeError,
    ConflictingDefinitionError,
    DataIdValueError,
    DatasetTypeExpressionError,
    MissingCollectionError,
    OrphanedRecordError,
)
from lsst.daf.butler.registry.sql_registry import SqlRegistry
from lsst.daf.butler.repo_relocation import BUTLER_ROOT_TAG
from lsst.daf.butler.tests import MetricsExample, MetricsExampleModel, MultiDetectorFormatter
from lsst.daf.butler.tests._repo_template_cache import make_repo_for_test
from lsst.daf.butler.tests.dict_convertible_model import DictConvertibleModel
from lsst.daf.butler.tests.postgresql import TemporaryPostgresInstance, setup_postgres_test_db
from lsst.daf.butler.tests.server_available import butler_server_import_error, butler_server_is_available
from lsst.daf.butler.tests.utils import (
    MetricTestRepo,
    TestCaseMixin,
    create_populated_sqlite_registry,
    makeTestTempDir,
    removeTestTempDir,
    safeTestTempDir,
)
from lsst.resources import ResourcePath
from lsst.resources.http import HttpResourcePath
from lsst.resources.tests import make_remote_test_uri
from lsst.utils import doImportType
from lsst.utils.introspection import get_full_type_name

if butler_server_is_available:
    from lsst.daf.butler.tests.server import create_test_server


if TYPE_CHECKING:
    import types

    from lsst.daf.butler import DimensionGroup, Registry, StorageClass

TESTDIR = os.path.abspath(os.path.dirname(__file__))


def clean_environment() -> None:
    """Remove external environment variables that affect the tests."""
    for k in ("DAF_BUTLER_REPOSITORY_INDEX",):
        os.environ.pop(k, None)


def makeExampleMetrics() -> MetricsExample:
    """Return example dataset suitable for tests."""
    return MetricsExample(
        {"AM1": 5.2, "AM2": 30.6},
        {"a": [1, 2, 3], "b": {"blue": 5, "red": "green"}},
        [563, 234, 456.7, 752, 8, 9, 27],
    )


class TransactionTestError(Exception):
    """Specific error for testing transactions, to prevent misdiagnosing
    that might otherwise occur when a standard exception is used.
    """

    pass


class ButlerConfigTests(unittest.TestCase):
    """Simple tests for ButlerConfig that are not tested in any other test
    cases.
    """

    def testSearchPath(self) -> None:
        configFile = os.path.join(TESTDIR, "config", "basic", "butler.yaml")
        with self.assertLogs("lsst.daf.butler", level="DEBUG") as cm:
            config1 = ButlerConfig(configFile)
        self.assertNotIn("testConfigs", "\n".join(cm.output))

        overrideDirectory = os.path.join(TESTDIR, "config", "testConfigs")
        with self.assertLogs("lsst.daf.butler", level="DEBUG") as cm:
            config2 = ButlerConfig(configFile, searchPaths=[overrideDirectory])
        self.assertIn("testConfigs", "\n".join(cm.output))

        key = ("datastore", "records", "table")
        self.assertNotEqual(config1[key], config2[key])
        self.assertEqual(config2[key], "override_record")


class ButlerPutGetTests(TestCaseMixin):
    """Helper method for running a suite of put/get tests from different
    butler configurations.
    """

    root: str
    default_run = "ingésτ😺"
    storageClassFactory: StorageClassFactory
    configFile: str | None
    tmpConfigFile: str

    @staticmethod
    def addDatasetType(
        datasetTypeName: str, dimensions: DimensionGroup, storageClass: StorageClass | str, registry: Registry
    ) -> DatasetType:
        """Create a DatasetType and register it"""
        datasetType = DatasetType(datasetTypeName, dimensions, storageClass)
        registry.registerDatasetType(datasetType)
        return datasetType

    @classmethod
    def setUpClass(cls) -> None:
        cls.storageClassFactory = StorageClassFactory()
        if cls.configFile is not None:
            cls.storageClassFactory.addFromConfig(cls.configFile)

    def assertGetComponents(
        self,
        butler: Butler,
        datasetRef: DatasetRef,
        components: tuple[str, ...],
        reference: Any,
        collections: Any = None,
    ) -> None:
        datasetType = datasetRef.datasetType
        dataId = datasetRef.dataId
        deferred = butler.getDeferred(datasetRef)

        for component in components:
            compTypeName = datasetType.componentTypeName(component)
            result = butler.get(compTypeName, dataId, collections=collections)
            self.assertEqual(result, getattr(reference, component))
            result_deferred = deferred.get(component=component)
            self.assertEqual(result_deferred, result)

    def tearDown(self) -> None:
        if self.root is not None:
            removeTestTempDir(self.root)

    def create_empty_butler(
        self,
        run: str | None = None,
        writeable: bool | None = None,
        metrics: ButlerMetrics | None = None,
        cleanup: bool = True,
    ):
        """Create a Butler for the test repository, without inserting test
        data.
        """
        butler = Butler.from_config(self.tmpConfigFile, run=run, writeable=writeable, metrics=metrics)
        if cleanup:
            self.enterContext(butler)
        assert isinstance(butler, DirectButler), "Expect DirectButler in configuration"
        return butler

    def create_butler(
        self,
        run: str,
        storageClass: StorageClass | str,
        datasetTypeName: str,
        metrics: ButlerMetrics | None = None,
    ) -> tuple[Butler, DatasetType]:
        """Create a Butler for the test repository and insert some test data
        into it.
        """
        butler = self.create_empty_butler(run=run, metrics=metrics)

        collections = set(butler.collections.query("*"))
        self.assertEqual(collections, {run})
        # Create and register a DatasetType
        dimensions = butler.dimensions.conform(["instrument", "visit"])

        datasetType = self.addDatasetType(datasetTypeName, dimensions, storageClass, butler.registry)

        # Add needed Dimensions
        butler.registry.insertDimensionData("instrument", {"name": "DummyCamComp"})
        butler.registry.insertDimensionData(
            "physical_filter", {"instrument": "DummyCamComp", "name": "d-r", "band": "R"}
        )
        butler.registry.insertDimensionData(
            "visit_system", {"instrument": "DummyCamComp", "id": 1, "name": "default"}
        )
        butler.registry.insertDimensionData("day_obs", {"instrument": "DummyCamComp", "id": 20200101})
        visit_start = astropy.time.Time("2020-01-01 08:00:00.123456789", scale="tai")
        visit_end = astropy.time.Time("2020-01-01 08:00:36.66", scale="tai")
        butler.registry.insertDimensionData(
            "visit",
            {
                "instrument": "DummyCamComp",
                "id": 423,
                "name": "fourtwentythree",
                "physical_filter": "d-r",
                "datetime_begin": visit_start,
                "datetime_end": visit_end,
                "day_obs": 20200101,
            },
        )

        # Add more visits for some later tests
        for visit_id in (424, 425):
            butler.registry.insertDimensionData(
                "visit",
                {
                    "instrument": "DummyCamComp",
                    "id": visit_id,
                    "name": f"fourtwentyfour_{visit_id}",
                    "physical_filter": "d-r",
                    "day_obs": 20200101,
                },
            )
        return butler, datasetType

    def runPutGetTest(self, storageClass: StorageClass, datasetTypeName: str) -> Butler:
        # New datasets will be added to run and tag, but we will only look in
        # tag when looking up datasets.
        run = self.default_run
        butler, datasetType = self.create_butler(run, storageClass, datasetTypeName)
        assert butler.run is not None

        # Create and store a dataset
        metric = makeExampleMetrics()
        dataId = butler.registry.expandDataId({"instrument": "DummyCamComp", "visit": 423})

        # Dataset should not exist if we haven't added it
        with self.assertRaises(DatasetNotFoundError):
            butler.get(datasetTypeName, dataId)

        # Put and remove the dataset once as a DatasetRef, once as a dataId,
        # and once with a DatasetType

        # Keep track of any collections we add and do not clean up
        expected_collections = {run}

        counter = 0
        ref = DatasetRef(datasetType, dataId, id=uuid.UUID(int=1), run="put_run_1")
        args = tuple[DatasetRef] | tuple[str | DatasetType, DataCoordinate]
        for args in ((ref,), (datasetTypeName, dataId), (datasetType, dataId)):
            # Since we are using subTest we can get cascading failures
            # here with the first attempt failing and the others failing
            # immediately because the dataset already exists. Work around
            # this by using a distinct run collection each time
            counter += 1
            this_run = f"put_run_{counter}"
            butler.collections.register(this_run)
            expected_collections.update({this_run})

            with self.subTest(args=repr(args)):
                kwargs: dict[str, Any] = {}
                if not isinstance(args[0], DatasetRef):  # type: ignore
                    kwargs["run"] = this_run
                ref = butler.put(metric, *args, **kwargs)
                self.assertIsInstance(ref, DatasetRef)

                # Test get of a ref.
                metricOut = butler.get(ref)
                self.assertEqual(metric, metricOut)
                # Test get
                metricOut = butler.get(ref.datasetType.name, dataId, collections=this_run)
                self.assertEqual(metric, metricOut)
                # Test get with a datasetRef
                metricOut = butler.get(ref)
                self.assertEqual(metric, metricOut)
                # Test getDeferred with dataId
                metricOut = butler.getDeferred(ref.datasetType.name, dataId, collections=this_run).get()
                self.assertEqual(metric, metricOut)
                # Test getDeferred with a ref
                metricOut = butler.getDeferred(ref).get()
                self.assertEqual(metric, metricOut)

                # Check we can get components
                if storageClass.isComposite():
                    self.assertGetComponents(
                        butler, ref, ("summary", "data", "output"), metric, collections=this_run
                    )

                primary_uri, secondary_uris = butler.getURIs(ref)
                n_uris = len(secondary_uris)
                if primary_uri:
                    n_uris += 1

                # Can the artifacts themselves be retrieved?
                if not butler._datastore.isEphemeral:
                    # Create a temporary directory to hold the retrieved
                    # artifacts.
                    with tempfile.TemporaryDirectory(
                        prefix="butler-artifacts-", ignore_cleanup_errors=True
                    ) as artifact_root:
                        root_uri = ResourcePath(artifact_root, forceDirectory=True)

                        for preserve_path in (True, False):
                            destination = root_uri.join(f"{preserve_path}_{counter}/")
                            log = logging.getLogger("lsst.x")
                            log.debug("Using destination %s for args %s", destination, args)
                            # Use copy so that we can test that overwrite
                            # protection works (using "auto" for File URIs
                            # would use hard links and subsequent transfer
                            # would work because it knows they are the same
                            # file).
                            transferred = butler.retrieveArtifacts(
                                iter([ref]), destination, preserve_path=preserve_path, transfer="copy"
                            )
                            self.assertGreater(len(transferred), 0)
                            artifacts = list(ResourcePath.findFileResources([destination]))
                            # Filter out the index file.
                            artifacts = [a for a in artifacts if a.basename() != ZipIndex.index_name]
                            self.assertEqual(set(transferred), set(artifacts))

                            for artifact in transferred:
                                path_in_destination = artifact.relative_to(destination)
                                self.assertIsNotNone(path_in_destination)
                                assert path_in_destination is not None

                                # When path is not preserved there should not
                                # be any path separators.
                                num_seps = path_in_destination.count("/")
                                if preserve_path:
                                    self.assertGreater(num_seps, 0)
                                else:
                                    self.assertEqual(num_seps, 0)

                            self.assertEqual(
                                len(artifacts),
                                n_uris,
                                "Comparing expected artifacts vs actual:"
                                f" {artifacts} vs {primary_uri} and {secondary_uris}",
                            )

                            if preserve_path:
                                # No need to run these twice
                                with self.assertRaises(ValueError):
                                    butler.retrieveArtifacts([ref], destination, transfer="move")

                                with self.assertRaisesRegex(
                                    ValueError, "^Destination location must refer to a directory"
                                ):
                                    butler.retrieveArtifacts(
                                        [ref], ResourcePath("/some/file.txt", forceDirectory=False)
                                    )

                                with self.assertRaises(FileExistsError):
                                    butler.retrieveArtifacts([ref], destination)

                                transferred_again = butler.retrieveArtifacts(
                                    [ref], destination, preserve_path=preserve_path, overwrite=True
                                )
                                self.assertEqual(set(transferred_again), set(transferred))

                # Now remove the dataset completely.
                butler.pruneDatasets([ref], purge=True, unstore=True)
                # Lookup with original args should still fail.
                kwargs = {"collections": this_run}
                if isinstance(args[0], DatasetRef):
                    kwargs = {}  # Prevent warning from being issued.
                self.assertFalse(butler.exists(*args, **kwargs))
                # get() should still fail.
                with self.assertRaises((FileNotFoundError, DatasetNotFoundError)):
                    butler.get(ref)
                # Registry shouldn't be able to find it by dataset_id anymore.
                self.assertIsNone(butler.get_dataset(ref.id))

                # Do explicit registry removal since we know they are
                # empty
                butler.collections.x_remove(this_run)
                expected_collections.remove(this_run)

        # Create DatasetRef for put using default run.
        refIn = DatasetRef(datasetType, dataId, id=uuid.UUID(int=1), run=butler.run)

        # Check that getDeferred fails with standalone ref.
        with self.assertRaises(LookupError):
            butler.getDeferred(refIn)

        # Put the dataset again, since the last thing we did was remove it
        # and we want to use the default collection.
        ref = butler.put(metric, refIn)

        # Get with parameters
        stop = 4
        sliced = butler.get(ref, parameters={"slice": slice(stop)})
        self.assertNotEqual(metric, sliced)
        self.assertEqual(metric.summary, sliced.summary)
        self.assertEqual(metric.output, sliced.output)
        assert metric.data is not None  # for mypy
        self.assertEqual(metric.data[:stop], sliced.data)
        # getDeferred with parameters
        sliced = butler.getDeferred(ref, parameters={"slice": slice(stop)}).get()
        self.assertNotEqual(metric, sliced)
        self.assertEqual(metric.summary, sliced.summary)
        self.assertEqual(metric.output, sliced.output)
        self.assertEqual(metric.data[:stop], sliced.data)
        # getDeferred with deferred parameters
        sliced = butler.getDeferred(ref).get(parameters={"slice": slice(stop)})
        self.assertNotEqual(metric, sliced)
        self.assertEqual(metric.summary, sliced.summary)
        self.assertEqual(metric.output, sliced.output)
        self.assertEqual(metric.data[:stop], sliced.data)

        if storageClass.isComposite():
            # Check that components can be retrieved
            metricOut = butler.get(ref.datasetType.name, dataId)
            compNameS = ref.datasetType.componentTypeName("summary")
            compNameD = ref.datasetType.componentTypeName("data")
            summary = butler.get(compNameS, dataId)
            self.assertEqual(summary, metric.summary)
            data = butler.get(compNameD, dataId)
            self.assertEqual(data, metric.data)

            if "counter" in storageClass.derivedComponents:
                count = butler.get(ref.datasetType.componentTypeName("counter"), dataId)
                self.assertEqual(count, len(data))

                count = butler.get(
                    ref.datasetType.componentTypeName("counter"), dataId, parameters={"slice": slice(stop)}
                )
                self.assertEqual(count, stop)

            compRef = butler.find_dataset(compNameS, dataId, collections=butler.collections.defaults)
            assert compRef is not None
            summary = butler.get(compRef)
            self.assertEqual(summary, metric.summary)

        # Create a Dataset type that has the same name but is inconsistent.
        inconsistentDatasetType = DatasetType(
            datasetTypeName, datasetType.dimensions, self.storageClassFactory.getStorageClass("Config")
        )

        # Getting with a dataset type that does not match registry fails
        with self.assertRaisesRegex(
            ValueError,
            "(Supplied dataset type .* inconsistent with registry)"
            "|(The new storage class .* is not compatible with the existing storage class)",
        ):
            butler.get(inconsistentDatasetType, dataId)

        # Combining a DatasetRef with a dataId should fail
        with self.assertRaisesRegex(ValueError, "DatasetRef given, cannot use dataId as well"):
            butler.get(ref, dataId)
        # Getting with an explicit ref should fail if the id doesn't match.
        with self.assertRaises((FileNotFoundError, DatasetNotFoundError)):
            butler.get(DatasetRef(ref.datasetType, ref.dataId, id=uuid.UUID(int=101), run=butler.run))

        # Getting a dataset with unknown parameters should fail
        with self.assertRaisesRegex(KeyError, "Parameter 'unsupported' not understood"):
            butler.get(ref, parameters={"unsupported": True})

        # Check we have a collection
        collections = set(butler.collections.query("*"))
        self.assertEqual(collections, expected_collections)

        # Clean up to check that we can remove something that may have
        # already had a component removed
        butler.pruneDatasets([ref], unstore=True, purge=True)

        # Add the same ref again, so we can check that duplicate put fails.
        ref = butler.put(metric, datasetType, dataId)

        # Repeat put will fail.
        with self.assertRaisesRegex(
            ConflictingDefinitionError, "A database constraint failure was triggered"
        ):
            butler.put(metric, datasetType, dataId)

        # Remove the datastore entry.
        butler.pruneDatasets([ref], unstore=True, purge=False, disassociate=False)

        # Put will still fail
        with self.assertRaisesRegex(
            ConflictingDefinitionError, "A database constraint failure was triggered"
        ):
            butler.put(metric, datasetType, dataId)

        # Repeat the same sequence with resolved ref.
        butler.pruneDatasets([ref], unstore=True, purge=True)
        ref = butler.put(metric, refIn)

        # Repeat put will fail.
        with self.assertRaisesRegex(ConflictingDefinitionError, "Datastore already contains dataset"):
            butler.put(metric, refIn)

        # Remove the datastore entry.
        butler.pruneDatasets([ref], unstore=True, purge=False, disassociate=False)

        # In case of resolved ref this write will succeed.
        ref = butler.put(metric, refIn)

        # Leave the dataset in place since some downstream tests require
        # something to be present

        return butler

    def testDeferredCollectionPassing(self) -> None:
        # Construct a butler with no run or collection, but make it writeable.
        butler = self.create_empty_butler(writeable=True)
        # Create and register a DatasetType
        dimensions = butler.dimensions.conform(["instrument", "visit"])
        datasetType = self.addDatasetType(
            "example", dimensions, self.storageClassFactory.getStorageClass("StructuredData"), butler.registry
        )
        # Add needed Dimensions
        butler.registry.insertDimensionData("instrument", {"name": "DummyCamComp"})
        butler.registry.insertDimensionData(
            "physical_filter", {"instrument": "DummyCamComp", "name": "d-r", "band": "R"}
        )
        butler.registry.insertDimensionData("day_obs", {"instrument": "DummyCamComp", "id": 20250101})
        butler.registry.insertDimensionData(
            "visit",
            {
                "instrument": "DummyCamComp",
                "id": 423,
                "name": "fourtwentythree",
                "physical_filter": "d-r",
                "day_obs": 20250101,
            },
        )
        dataId = {"instrument": "DummyCamComp", "visit": 423}
        # Create dataset.
        metric = makeExampleMetrics()
        # Register a new run and put dataset.
        run = "deferred"
        self.assertTrue(butler.collections.register(run))
        # Second time it will be allowed but indicate no-op
        self.assertFalse(butler.collections.register(run))
        ref = butler.put(metric, datasetType, dataId, run=run)
        # Putting with no run should fail with TypeError.
        with self.assertRaises(CollectionError):
            butler.put(metric, datasetType, dataId)
        # Dataset should exist.
        self.assertTrue(butler.exists(datasetType, dataId, collections=[run]))
        # We should be able to get the dataset back, but with and without
        # a deferred dataset handle.
        self.assertEqual(metric, butler.get(datasetType, dataId, collections=[run]))
        self.assertEqual(metric, butler.getDeferred(datasetType, dataId, collections=[run]).get())
        # Trying to find the dataset without any collection is an error.
        with self.assertRaises(NoDefaultCollectionError):
            butler.exists(datasetType, dataId)
        with self.assertRaises(CollectionError):
            butler.get(datasetType, dataId)
        # Associate the dataset with a different collection.
        butler.collections.register("tagged", type=CollectionType.TAGGED)
        butler.registry.associate("tagged", [ref])
        # Deleting the dataset from the new collection should make it findable
        # in the original collection.
        butler.pruneDatasets([ref], tags=["tagged"])
        self.assertTrue(butler.exists(datasetType, dataId, collections=[run]))


class ButlerTests(ButlerPutGetTests):
    """Tests for Butler."""

    useTempRoot = True
    validationCanFail: bool
    fullConfigKey: str | None
    registryStr: str | None
    datastoreName: list[str] | None
    datastoreStr: list[str]
    predictionSupported = True
    """Does getURIs support 'prediction mode'?"""

    def setUp(self) -> None:
        """Create a new butler root for each test."""
        self.root = makeTestTempDir(TESTDIR)
        make_repo_for_test(self.root, config=Config(self.configFile))
        self.tmpConfigFile = os.path.join(self.root, "butler.yaml")

    def are_uris_equivalent(self, uri1: ResourcePath, uri2: ResourcePath) -> bool:
        """Return True if two URIs refer to the same resource.

        Subclasses may override to handle unique requirements.
        """
        return uri1 == uri2

    def testConstructor(self) -> None:
        """Independent test of constructor."""
        butler = Butler.from_config(self.tmpConfigFile, run=self.default_run)
        self.enterContext(butler)
        self.assertIsInstance(butler, Butler)

        # Check that butler.yaml is added automatically.
        if self.tmpConfigFile.endswith(end := "/butler.yaml"):
            config_dir = self.tmpConfigFile[: -len(end)]
            butler = Butler.from_config(config_dir, run=self.default_run)
            self.enterContext(butler)
            self.assertIsInstance(butler, Butler)

            # Even with a ResourcePath.
            butler = Butler.from_config(ResourcePath(config_dir, forceDirectory=True), run=self.default_run)
            self.enterContext(butler)
            self.assertIsInstance(butler, Butler)

        collections = set(butler.collections.query("*"))
        self.assertEqual(collections, {self.default_run})

        # Check that some special characters can be included in run name.
        special_run = "u@b.c-A"
        butler_special = Butler.from_config(butler=butler, run=special_run)
        self.enterContext(butler_special)
        collections = set(butler_special.registry.queryCollections("*@*"))
        self.assertEqual(collections, {special_run})

        butler2 = Butler.from_config(butler=butler, collections=["other"])
        self.enterContext(butler2)
        self.assertEqual(butler2.collections.defaults, ("other",))
        self.assertIsNone(butler2.run)
        self.assertEqual(type(butler._datastore), type(butler2._datastore))
        self.assertEqual(butler._datastore.config, butler2._datastore.config)

        # Test that we can use an environment variable to find this
        # repository.
        butler_index = Config()
        butler_index["label"] = self.tmpConfigFile
        for suffix in (".yaml", ".json"):
            # Ensure that the content differs so that we know that
            # we aren't reusing the cache.
            bad_label = f"file://bucket/not_real{suffix}"
            butler_index["bad_label"] = bad_label
            with ResourcePath.temporary_uri(suffix=suffix) as temp_file:
                butler_index.dumpToUri(temp_file)
                with unittest.mock.patch.dict(os.environ, {"DAF_BUTLER_REPOSITORY_INDEX": str(temp_file)}):
                    self.assertEqual(Butler.get_known_repos(), {"label", "bad_label"})
                    uri = Butler.get_repo_uri("bad_label")
                    self.assertEqual(uri, ResourcePath(bad_label))
                    uri = Butler.get_repo_uri("label")
                    butler = Butler.from_config(uri, writeable=False)
                    self.assertIsInstance(butler, Butler)
                    butler.close()
                    butler = Butler.from_config("label", writeable=False)
                    self.assertIsInstance(butler, Butler)
                    butler.close()
                    with self.assertRaisesRegex(FileNotFoundError, "aliases:.*bad_label"):
                        Butler.from_config("not_there", writeable=False)
                    with self.assertRaisesRegex(FileNotFoundError, "resolved from alias 'bad_label'"):
                        Butler.from_config("bad_label")
                    with self.assertRaises(FileNotFoundError):
                        # Should ignore aliases.
                        Butler.from_config(ResourcePath("label", forceAbsolute=False))
                    with self.assertRaises(KeyError) as cm:
                        Butler.get_repo_uri("missing")
                    self.assertEqual(
                        Butler.get_repo_uri("missing", True), ResourcePath("missing", forceAbsolute=False)
                    )
                    self.assertIn("not known to", str(cm.exception))
                    # Should report no failure.
                    self.assertEqual(ButlerRepoIndex.get_failure_reason(), "")
        with ResourcePath.temporary_uri(suffix=suffix) as temp_file:
            # Now with empty configuration.
            butler_index = Config()
            butler_index.dumpToUri(temp_file)
            with unittest.mock.patch.dict(os.environ, {"DAF_BUTLER_REPOSITORY_INDEX": str(temp_file)}):
                with self.assertRaisesRegex(FileNotFoundError, "(no known aliases)"):
                    Butler.from_config("label")
        with ResourcePath.temporary_uri(suffix=suffix) as temp_file:
            # Now with bad contents.
            with open(temp_file.ospath, "w") as fh:
                print("'", file=fh)
            with unittest.mock.patch.dict(os.environ, {"DAF_BUTLER_REPOSITORY_INDEX": str(temp_file)}):
                with self.assertRaisesRegex(FileNotFoundError, "(no known aliases:.*could not be read)"):
                    Butler.from_config("label")
        with unittest.mock.patch.dict(os.environ, {"DAF_BUTLER_REPOSITORY_INDEX": "file://not_found/x.yaml"}):
            with self.assertRaises(FileNotFoundError):
                Butler.get_repo_uri("label")
            self.assertEqual(Butler.get_known_repos(), set())

            with self.assertRaisesRegex(FileNotFoundError, "index file not found"):
                Butler.from_config("label")

            # Check that we can create Butler when the alias file is not found.
            butler = Butler.from_config(self.tmpConfigFile, writeable=False)
            self.enterContext(butler)
            self.assertIsInstance(butler, Butler)
        with self.assertRaises(RuntimeError) as cm:
            # No environment variable set.
            Butler.get_repo_uri("label")
        self.assertEqual(Butler.get_repo_uri("label", True), ResourcePath("label", forceAbsolute=False))
        self.assertIn("No repository index defined", str(cm.exception))
        with self.assertRaisesRegex(FileNotFoundError, "no known aliases.*No repository index"):
            # No aliases registered.
            Butler.from_config("not_there")
        self.assertEqual(Butler.get_known_repos(), set())

    def testClose(self):
        butler = self.create_empty_butler(cleanup=False)
        is_direct_butler = isinstance(butler, DirectButler)
        if is_direct_butler:
            self.assertFalse(butler._closed)

        with butler as butler_from_context_manager:
            self.assertIs(butler, butler_from_context_manager)
        if is_direct_butler:
            self.assertTrue(butler._closed)
            with self.assertRaisesRegex(RuntimeError, "has been closed"):
                butler.get_dataset_type("raw")

        # Close may be called multiple times.
        butler.close()
        if is_direct_butler:
            self.assertTrue(butler._closed)

    def testGarbageCollection(self):
        """Test that Butler does not have any circular references that prevent
        it from being garbage collected immediately when it goes out of scope.
        """
        butler = self.create_empty_butler(cleanup=False)
        is_direct_butler = isinstance(butler, DirectButler)
        butler_ref = weakref.ref(butler)
        if is_direct_butler:
            registry_ref = weakref.ref(butler._registry)
            managers_ref = weakref.ref(butler._registry._managers)
            datastore_ref = weakref.ref(butler._datastore)
            db_ref = weakref.ref(butler._registry._db)
            engine_ref = weakref.ref(butler._registry._db._engine)

        with warnings.catch_warnings():
            # Hide warnings from unclosed database handles.
            warnings.simplefilter("ignore", ResourceWarning)
            del butler
            self.assertIsNone(butler_ref(), "Butler should have been garbage collected")
            if is_direct_butler:
                self.assertIsNone(registry_ref(), "SqlRegistry should have been garbage collected")
                self.assertIsNone(managers_ref(), "Registry managers should have been garbage collected")
                self.assertIsNone(datastore_ref(), "Datastore should have been garbage collected")
                self.assertIsNone(db_ref(), "Database should have been garbage collected")
            # SQLAlchemy has internal reference cycles, so the Engine instance
            # is not cleaned up promptly even if we release our reference to
            # it.  Explicitly clean it up here to avoid file handles leaking.
            if is_direct_butler:
                engine = engine_ref()
                if engine is not None:
                    engine.dispose()

    def testDafButlerRepositories(self):
        with unittest.mock.patch.dict(
            os.environ,
            {"DAF_BUTLER_REPOSITORIES": "label: 'https://someuri.com'\notherLabel: 'https://otheruri.com'\n"},
        ):
            self.assertEqual(str(Butler.get_repo_uri("label")), "https://someuri.com")

        with unittest.mock.patch.dict(
            os.environ,
            {
                "DAF_BUTLER_REPOSITORIES": "label: https://someuri.com",
                "DAF_BUTLER_REPOSITORY_INDEX": "https://someuri.com",
            },
        ):
            with self.assertRaisesRegex(RuntimeError, "Only one of the environment variables"):
                Butler.get_repo_uri("label")

        with unittest.mock.patch.dict(
            os.environ,
            {"DAF_BUTLER_REPOSITORIES": "invalid"},
        ):
            with self.assertRaisesRegex(ValueError, "Repository index not in expected format"):
                Butler.get_repo_uri("label")

    def testBasicPutGet(self) -> None:
        storageClass = self.storageClassFactory.getStorageClass("StructuredDataNoComponents")
        self.runPutGetTest(storageClass, "test_metric")

    def testCompositePutGetConcrete(self) -> None:
        storageClass = self.storageClassFactory.getStorageClass("StructuredCompositeReadCompNoDisassembly")
        butler = self.runPutGetTest(storageClass, "test_metric")

        # Should *not* be disassembled
        datasets = list(butler.registry.queryDatasets(..., collections=self.default_run))
        self.assertEqual(len(datasets), 1)
        uri, components = butler.getURIs(datasets[0])
        self.assertIsInstance(uri, ResourcePath)
        self.assertFalse(components)
        self.assertEqual(uri.fragment, "", f"Checking absence of fragment in {uri}")
        self.assertIn("423", str(uri), f"Checking visit is in URI {uri}")

        # Predicted dataset
        if self.predictionSupported:
            dataId = {"instrument": "DummyCamComp", "visit": 424}
            uri, components = butler.getURIs(datasets[0].datasetType, dataId=dataId, predict=True)
            self.assertFalse(components)
            self.assertIsInstance(uri, ResourcePath)
            self.assertIn("424", str(uri), f"Checking visit is in URI {uri}")
            self.assertEqual(uri.fragment, "predicted", f"Checking for fragment in {uri}")
            # Repeat with a DatasetRef to test that code path.
            ref = DatasetRef(
                datasets[0].datasetType,
                dataId=DataCoordinate.standardize(dataId, universe=butler.dimensions),
                run=self.default_run,
            )
            uri2, components2 = butler.getURIs(ref, predict=True)
            self.assertFalse(components2)
            self.assertEqual(uri, uri2)

    def testCompositePutGetVirtual(self) -> None:
        storageClass = self.storageClassFactory.getStorageClass("StructuredCompositeReadComp")
        butler = self.runPutGetTest(storageClass, "test_metric_comp")

        # Should be disassembled
        datasets = list(butler.registry.queryDatasets(..., collections=self.default_run))
        self.assertEqual(len(datasets), 1)
        uri, components = butler.getURIs(datasets[0])

        if butler._datastore.isEphemeral:
            # Never disassemble in-memory datastore
            self.assertIsInstance(uri, ResourcePath)
            self.assertFalse(components)
            self.assertEqual(uri.fragment, "", f"Checking absence of fragment in {uri}")
            self.assertIn("423", str(uri), f"Checking visit is in URI {uri}")
        else:
            self.assertIsNone(uri)
            self.assertEqual(set(components), set(storageClass.components))
            for compuri in components.values():
                self.assertIsInstance(compuri, ResourcePath)
                self.assertIn("423", str(compuri), f"Checking visit is in URI {compuri}")
                self.assertEqual(compuri.fragment, "", f"Checking absence of fragment in {compuri}")

        if self.predictionSupported:
            # Predicted dataset
            dataId = {"instrument": "DummyCamComp", "visit": 424}
            uri, components = butler.getURIs(datasets[0].datasetType, dataId=dataId, predict=True)

            if butler._datastore.isEphemeral:
                # Never disassembled
                self.assertIsInstance(uri, ResourcePath)
                self.assertFalse(components)
                self.assertIn("424", str(uri), f"Checking visit is in URI {uri}")
                self.assertEqual(uri.fragment, "predicted", f"Checking for fragment in {uri}")
            else:
                self.assertIsNone(uri)
                self.assertEqual(set(components), set(storageClass.components))
                for compuri in components.values():
                    self.assertIsInstance(compuri, ResourcePath)
                    self.assertIn("424", str(compuri), f"Checking visit is in URI {compuri}")
                    self.assertEqual(compuri.fragment, "predicted", f"Checking for fragment in {compuri}")

    def testStorageClassOverrideGet(self) -> None:
        """Test storage class conversion on get with override."""
        storageClass = self.storageClassFactory.getStorageClass("StructuredData")
        datasetTypeName = "anything"
        run = self.default_run

        butler, datasetType = self.create_butler(run, storageClass, datasetTypeName)

        # Create and store a dataset.
        metric = makeExampleMetrics()
        dataId = {"instrument": "DummyCamComp", "visit": 423}

        ref = butler.put(metric, datasetType, dataId)

        # Return native type.
        retrieved = butler.get(ref)
        self.assertEqual(retrieved, metric)

        # Specify an override.
        new_sc = self.storageClassFactory.getStorageClass("MetricsConversion")
        model = butler.get(ref, storageClass=new_sc)
        self.assertNotEqual(type(model), type(retrieved))
        self.assertIs(type(model), new_sc.pytype)
        self.assertEqual(retrieved, model)

        # Defer but override later.
        deferred = butler.getDeferred(ref)
        model = deferred.get(storageClass=new_sc)
        self.assertIs(type(model), new_sc.pytype)
        self.assertEqual(retrieved, model)

        # Defer but override up front.
        deferred = butler.getDeferred(ref, storageClass=new_sc)
        model = deferred.get()
        self.assertIs(type(model), new_sc.pytype)
        self.assertEqual(retrieved, model)

        # Retrieve a component. Should be a tuple.
        data = butler.get("anything.data", dataId, storageClass="StructuredDataDataTestTuple")
        self.assertIs(type(data), tuple)
        self.assertEqual(data, tuple(retrieved.data))

        # Parameter on the write storage class should work regardless
        # of read storage class.
        data = butler.get(
            "anything.data",
            dataId,
            storageClass="StructuredDataDataTestTuple",
            parameters={"slice": slice(2, 4)},
        )
        self.assertEqual(len(data), 2)

        # Try a parameter that is known to the read storage class but not
        # the write storage class.
        with self.assertRaises(KeyError):
            butler.get(
                "anything.data",
                dataId,
                storageClass="StructuredDataDataTestTuple",
                parameters={"xslice": slice(2, 4)},
            )

    def testComponentFromOverriddenStorageClass(self) -> None:
        """Test component get where the component is only defined by the
        read storage class and not by the storage class used to write.
        """
        # StructuredDataNoComponents defines no components at all, whereas
        # MetricsConversion (which it can be converted to) defines several.
        write_sc = self.storageClassFactory.getStorageClass("StructuredDataNoComponents")
        read_sc = self.storageClassFactory.getStorageClass("MetricsConversion")
        self.assertFalse(write_sc.allComponents())
        self.assertIn("summary", read_sc.allComponents())

        butler, datasetType = self.create_butler(self.default_run, write_sc, "unstructured")

        metric = makeExampleMetrics()
        dataId = {"instrument": "DummyCamComp", "visit": 423}
        ref = butler.put(metric, datasetType, dataId)

        # The composite conversion on its own must work.
        self.assertIs(type(butler.get(ref, storageClass=read_sc)), read_sc.pytype)

        # A component of the converted composite, requested via a ref.
        component_ref = ref.overrideStorageClass(read_sc).makeComponentRef("summary")
        self.assertEqual(butler.get(component_ref), metric.summary)

        # The same component, requested via a deferred handle that was given
        # the storage class override up front.
        deferred = butler.getDeferred(ref, storageClass=read_sc)
        self.assertEqual(deferred.get(component="summary"), metric.summary)

        # A component whose storage class is also overridden, on top of the
        # storage class the read composite declares for it.
        converted = butler.get(component_ref, storageClass="DictConvertibleModel")
        self.assertIsInstance(converted, DictConvertibleModel)
        self.assertEqual(converted.content, metric.summary)

        # The handle storage class applies to the composite and so selects the
        # component, while the one given to get() applies to the component.
        converted = deferred.get(component="summary", storageClass="DictConvertibleModel")
        self.assertIsInstance(converted, DictConvertibleModel)
        self.assertEqual(converted.content, metric.summary)

    def testPytypePutCoercion(self) -> None:
        """Test python type coercion on Butler.get and put."""
        # Store some data with the normal example storage class.
        storageClass = self.storageClassFactory.getStorageClass("StructuredDataNoComponents")
        datasetTypeName = "test_metric"
        butler, _ = self.create_butler(self.default_run, storageClass, datasetTypeName)

        dataId = {"instrument": "DummyCamComp", "visit": 423}

        # Put a dict and this should coerce to a MetricsExample
        test_dict = {"summary": {"a": 1}, "output": {"b": 2}}
        metric_ref = butler.put(test_dict, datasetTypeName, dataId=dataId, visit=424)
        test_metric = butler.get(metric_ref)
        self.assertEqual(get_full_type_name(test_metric), "lsst.daf.butler.tests.MetricsExample")
        self.assertEqual(test_metric.summary, test_dict["summary"])
        self.assertEqual(test_metric.output, test_dict["output"])

        # Check that the put still works if a DatasetType is given with
        # a definition matching this python type.
        registry_type = butler.get_dataset_type(datasetTypeName)
        this_type = DatasetType(datasetTypeName, registry_type.dimensions, "StructuredDataDictJson")
        metric2_ref = butler.put(test_dict, this_type, dataId=dataId, visit=425)
        self.assertEqual(metric2_ref.datasetType, registry_type)

        # The get will return the type expected by registry.
        test_metric2 = butler.get(metric2_ref)
        self.assertEqual(get_full_type_name(test_metric2), "lsst.daf.butler.tests.MetricsExample")

        # Make a new DatasetRef with the compatible but different DatasetType.
        # This should now return a dict.
        new_ref = DatasetRef(this_type, metric2_ref.dataId, id=metric2_ref.id, run=metric2_ref.run)
        test_dict2 = butler.get(new_ref)
        self.assertEqual(get_full_type_name(test_dict2), "dict")

        # Get it again with the wrong dataset type definition using get()
        # rather than get(). This should be consistent with get()
        # behavior and return the type of the DatasetType.
        test_dict3 = butler.get(this_type, dataId=dataId, visit=425)
        self.assertEqual(get_full_type_name(test_dict3), "dict")

    def test_ingest_zip(self) -> None:
        """Create butler, export data, delete data, import from Zip."""
        butler, dataset_type = self.create_butler(
            run=self.default_run, storageClass="StructuredData", datasetTypeName="metrics"
        )

        metric = makeExampleMetrics()
        refs = []
        for visit in (423, 424, 425):
            ref = butler.put(metric, dataset_type, instrument="DummyCamComp", visit=visit)
            refs.append(ref)

        # Retrieve a Zip file.
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
            zip = butler.retrieve_artifacts_zip(iter(refs), destination=tmpdir)

            # Ingest will fail.
            with self.assertRaises(ConflictingDefinitionError):
                butler.ingest_zip(zip)

            # Clear out the collection.
            butler.removeRuns([self.default_run])
            self.assertFalse(butler.exists(refs[0]))

            butler.ingest_zip(zip, transfer="copy")
            self.assertGreater(butler._metrics.time_in_ingest, 0.0)
            self.assertEqual(butler._metrics.n_ingest, len(refs))

            # Check that it fails if we try it again.
            with self.assertRaises(ConflictingDefinitionError):
                butler.ingest_zip(zip, transfer="copy")

            # This will be a no-op.
            butler.ingest_zip(zip, transfer="copy", skip_existing=True)

            # Create an entirely new local file butler in this temp directory.
            new_butler_cfg = make_repo_for_test(tmpdir)
            new_butler = Butler.from_config(new_butler_cfg, writeable=True)
            self.enterContext(new_butler)

            # Dry run should work without any changes.
            new_butler.ingest_zip(zip, transfer="copy", dry_run=True)
            self.assertEqual(list(new_butler.collections.query("*")), [])
            self.assertEqual(list(new_butler.registry.queryDatasetTypes()), [])

            # This will fail since dimensions records are missing.
            with self.assertRaises(ConflictingDefinitionError):
                new_butler.ingest_zip(zip, transfer="copy")

            new_butler.ingest_zip(zip, transfer="copy", transfer_dimensions=True)
            self.assertTrue(butler.exists(refs[0]))

        # Check that the refs can be read again.
        _ = [butler.get(ref) for ref in refs]

        uri = butler.getURI(refs[2])
        self.assertTrue(uri.exists())

        # Delete one dataset. The Zip file should still exist and allow
        # remaining refs to be read.
        butler.pruneDatasets([refs[0]], purge=True, unstore=True)
        self.assertTrue(uri.exists())

        metric2 = butler.get(refs[1])
        self.assertEqual(metric2, metric, msg=f"{metric2} != {metric}")

        butler.removeRuns([self.default_run])
        self.assertFalse(uri.exists())
        self.assertFalse(butler.exists(refs[-1]))

        with self.assertRaises(ValueError):
            butler.retrieve_artifacts_zip([], destination=".")

    def test_transfer_from_direct_zip(self) -> None:
        """Transfer datasets of a Zip file that is outside the source."""
        butler, dataset_type = self.create_butler(
            run=self.default_run, storageClass="StructuredData", datasetTypeName="metrics"
        )
        metric = makeExampleMetrics()
        refs = [
            butler.put(metric, dataset_type, instrument="DummyCamComp", visit=visit)
            for visit in (423, 424, 425)
        ]
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
            zip = butler.retrieve_artifacts_zip(refs, destination=tmpdir)
            repos = []
            for name in ("source", "target"):
                config = make_repo_for_test(os.path.join(tmpdir, name))
                repos.append(self.enterContext(Butler.from_config(config, writeable=True)))
            source, target = repos
            source.ingest_zip(zip, transfer="direct", transfer_dimensions=True)

            transferred = target.transfer_from(
                source, refs, transfer="copy", register_dataset_types=True, transfer_dimensions=True
            )
            self.assertEqual(len(transferred), len(refs))
            for ref in refs:
                self.assertEqual(target.get(ref), metric)

            # There is one copy of the file, and it is inside the target.
            files = {target.getURI(ref).replace(fragment="") for ref in refs}
            self.assertEqual(len(files), 1)
            self.assertNotEqual(files, {source.getURI(refs[0]).replace(fragment="")})

    def testIngest(self) -> None:
        butler = self.create_empty_butler(run=self.default_run)

        # Create and register a DatasetType
        dimensions = butler.dimensions.conform(["instrument", "visit", "detector"])

        storageClass = self.storageClassFactory.getStorageClass("StructuredDataDictYaml")
        datasetTypeName = "metric"

        datasetType = self.addDatasetType(datasetTypeName, dimensions, storageClass, butler.registry)

        # Add needed Dimensions
        butler.registry.insertDimensionData("instrument", {"name": "DummyCamComp"})
        butler.registry.insertDimensionData(
            "physical_filter", {"instrument": "DummyCamComp", "name": "d-r", "band": "R"}
        )
        butler.registry.insertDimensionData("day_obs", {"instrument": "DummyCamComp", "id": 20250101})
        for detector in (1, 2):
            butler.registry.insertDimensionData(
                "detector", {"instrument": "DummyCamComp", "id": detector, "full_name": f"detector{detector}"}
            )

        butler.registry.insertDimensionData(
            "visit",
            {
                "instrument": "DummyCamComp",
                "id": 423,
                "name": "fourtwentythree",
                "physical_filter": "d-r",
                "day_obs": 20250101,
            },
            {
                "instrument": "DummyCamComp",
                "id": 424,
                "name": "fourtwentyfour",
                "physical_filter": "d-r",
                "day_obs": 20250101,
            },
        )

        formatter = doImportType("lsst.daf.butler.formatters.yaml.YamlFormatter")
        dataRoot = os.path.join(TESTDIR, "data", "basic")
        datasets = []
        # Test one DatasetRef with a run that exists, and the other with a run
        # that doesn't exist, to verify that run collections are created when
        # required.
        runs = {1: self.default_run, 2: "a/new/run"}
        for detector in (1, 2):
            detector_name = f"detector_{detector}"
            metricFile = os.path.join(dataRoot, f"{detector_name}.yaml")
            dataId = butler.registry.expandDataId(
                {"instrument": "DummyCamComp", "visit": 423, "detector": detector}
            )
            # Create a DatasetRef for ingest
            refIn = DatasetRef(datasetType, dataId, run=runs[detector])

            datasets.append(FileDataset(path=metricFile, refs=[refIn], formatter=formatter))

        butler.ingest(*datasets, transfer="copy")

        dataId1 = {"instrument": "DummyCamComp", "detector": 1, "visit": 423}
        dataId2 = {"instrument": "DummyCamComp", "detector": 2, "visit": 423}

        metrics1 = butler.get(datasetTypeName, dataId1)
        metrics2 = butler.get(datasetTypeName, dataId2, collections="a/new/run")
        self.assertNotEqual(metrics1, metrics2)

        # Compare URIs
        uri1 = butler.getURI(datasetTypeName, dataId1)
        uri2 = butler.getURI(datasetTypeName, dataId2, collections="a/new/run")
        self.assertFalse(self.are_uris_equivalent(uri1, uri2), f"Cf. {uri1} with {uri2}")

        # Re-ingesting the same datasets raises an error with
        # skip_existing=False.
        with self.assertRaises(ConflictingDefinitionError):
            butler.ingest(*datasets, transfer="copy")
        # skip_existing=True makes it a no-op to re-ingest the same datasets.
        butler.ingest(*datasets, transfer="copy", skip_existing=True)

        # Now do a multi-dataset but single file ingest
        metricFile = os.path.join(dataRoot, "detectors.yaml")
        refs = []
        for detector in (1, 2):
            detector_name = f"detector_{detector}"
            dataId = butler.registry.expandDataId(
                {"instrument": "DummyCamComp", "visit": 424, "detector": detector}
            )
            # Create a DatasetRef for ingest
            refs.append(DatasetRef(datasetType, dataId, run=self.default_run))

        # Test "move" transfer to ensure that the files themselves
        # have disappeared following ingest.
        with ResourcePath.temporary_uri(suffix=".yaml") as tempFile:
            tempFile.transfer_from(ResourcePath(metricFile), transfer="copy")

            datasets = []
            datasets.append(FileDataset(path=tempFile, refs=refs, formatter=MultiDetectorFormatter))

            # For first ingest use copy.
            butler.ingest(*datasets, transfer="copy", record_validation_info=False)

            # Now try to ingest again in "execution butler" mode where
            # the registry entries exist but the datastore does not have
            # the files. We also need to strip the dimension records to ensure
            # that they will be re-added by the ingest.
            ref = datasets[0].refs[0]
            datasets[0].refs = [
                cast(
                    DatasetRef,
                    butler.find_dataset(ref.datasetType, data_id=ref.dataId, collections=ref.run),
                )
                for ref in datasets[0].refs
            ]
            all_refs = []
            for dataset in datasets:
                refs = []
                for ref in dataset.refs:
                    # Create a dict from the dataId to drop the records.
                    new_data_id = dict(ref.dataId.required)
                    new_ref = butler.find_dataset(ref.datasetType, new_data_id, collections=ref.run)
                    assert new_ref is not None
                    self.assertFalse(new_ref.dataId.hasRecords())
                    refs.append(new_ref)
                dataset.refs = refs
                all_refs.extend(dataset.refs)
            butler.pruneDatasets(all_refs, disassociate=False, unstore=True, purge=False)

            # Use move mode to test that the file is deleted. Also
            # disable recording of file size.
            butler.ingest(*datasets, transfer="move", record_validation_info=False)

            # Check that every ref now has records.
            for dataset in datasets:
                for ref in dataset.refs:
                    self.assertTrue(ref.dataId.hasRecords())

            # Ensure that the file has disappeared.
            self.assertFalse(tempFile.exists())

        # Check that the datastore recorded no file size.
        # Not all datastores can support this.
        try:
            infos = butler._datastore.getStoredItemsInfo(datasets[0].refs[0])  # type: ignore[attr-defined]
            self.assertEqual(infos[0].file_size, -1)
        except AttributeError:
            pass

        dataId1 = {"instrument": "DummyCamComp", "detector": 1, "visit": 424}
        dataId2 = {"instrument": "DummyCamComp", "detector": 2, "visit": 424}

        multi1 = butler.get(datasetTypeName, dataId1)
        multi2 = butler.get(datasetTypeName, dataId2)

        self.assertEqual(multi1, metrics1)
        self.assertEqual(multi2, metrics2)

        # Compare URIs
        uri1 = butler.getURI(datasetTypeName, dataId1)
        uri2 = butler.getURI(datasetTypeName, dataId2)
        self.assertTrue(self.are_uris_equivalent(uri1, uri2), f"Cf. {uri1} with {uri2}")

        # Test that removing one does not break the second
        # This line will issue a warning log message for a ChainedDatastore
        # that uses an InMemoryDatastore since in-memory can not ingest
        # files.
        butler.pruneDatasets([datasets[0].refs[0]], unstore=True, disassociate=False)
        self.assertFalse(butler.exists(datasetTypeName, dataId1))
        self.assertTrue(butler.exists(datasetTypeName, dataId2))
        multi2b = butler.get(datasetTypeName, dataId2)
        self.assertEqual(multi2, multi2b)

        # Ingest the same file again, for which only one dataset is known.
        partial = FileDataset(path=metricFile, refs=refs, formatter=MultiDetectorFormatter)
        butler.ingest(partial, transfer="copy", skip_existing=True)
        self.assertEqual(butler.get(datasetTypeName, dataId1), multi1)
        self.assertEqual(butler.get(datasetTypeName, dataId2), multi2)

        # Ensure we can ingest 0 datasets
        datasets = []
        butler.ingest(*datasets)

    def testPickle(self) -> None:
        """Test pickle support."""
        butler = self.create_empty_butler(run=self.default_run)
        assert isinstance(butler, DirectButler), "Expect DirectButler in configuration"
        butlerOut = pickle.loads(pickle.dumps(butler))
        self.enterContext(butlerOut)
        self.assertIsInstance(butlerOut, Butler)
        self.assertEqual(butlerOut._config, butler._config)
        self.assertEqual(list(butlerOut.collections.defaults), list(butler.collections.defaults))
        self.assertEqual(butlerOut.run, butler.run)

    def testGetDatasetTypes(self) -> None:
        butler = self.create_empty_butler(run=self.default_run)
        dimensions = butler.dimensions.conform(["instrument", "visit", "physical_filter"])
        dimensionEntries: list[tuple[str, list[Mapping[str, Any]]]] = [
            (
                "instrument",
                [
                    {"instrument": "DummyCam"},
                    {"instrument": "DummyHSC"},
                    {"instrument": "DummyCamComp"},
                ],
            ),
            ("physical_filter", [{"instrument": "DummyCam", "name": "d-r", "band": "R"}]),
            ("day_obs", [{"instrument": "DummyCam", "id": 20250101}]),
            (
                "visit",
                [
                    {
                        "instrument": "DummyCam",
                        "id": 42,
                        "name": "fortytwo",
                        "physical_filter": "d-r",
                        "day_obs": 20250101,
                    }
                ],
            ),
        ]
        storageClass = self.storageClassFactory.getStorageClass("StructuredData")
        # Add needed Dimensions
        for element, data in dimensionEntries:
            butler.registry.insertDimensionData(element, *data)

        # When a DatasetType is added to the registry entries are not created
        # for components but querying them can return the components.
        datasetTypeNames = {"metric", "metric2", "metric4", "metric33", "pvi", "paramtest"}
        components = set()
        for datasetTypeName in datasetTypeNames:
            # Create and register a DatasetType
            self.addDatasetType(datasetTypeName, dimensions, storageClass, butler.registry)

            for componentName in storageClass.components:
                components.add(DatasetType.nameWithComponent(datasetTypeName, componentName))

        fromRegistry: set[DatasetType] = set()
        for parent_dataset_type in butler.registry.queryDatasetTypes():
            fromRegistry.add(parent_dataset_type)
            fromRegistry.update(parent_dataset_type.makeAllComponentDatasetTypes())
        self.assertEqual({d.name for d in fromRegistry}, datasetTypeNames | components)

        # Query with wildcard.
        dataset_types = butler.registry.queryDatasetTypes("metric*")
        self.assertEqual(len(dataset_types), 4, f"Got: {dataset_types}")
        # but not regex.
        with self.assertRaises(DatasetTypeExpressionError):
            butler.registry.queryDatasetTypes(["pvi", re.compile("metric.*")])

        # Now that we have some dataset types registered, validate them
        butler.validateConfiguration(
            ignore=[
                "test_metric_comp",
                "metric3",
                "metric5",
                "calexp",
                "DummySC",
                "datasetType.component",
                "random_data",
                "random_data_2",
            ]
        )

        # Add a new datasetType that will fail template validation
        self.addDatasetType("test_metric_comp", dimensions, storageClass, butler.registry)
        if self.validationCanFail:
            with self.assertRaises(ValidationError):
                butler.validateConfiguration()

        # Rerun validation but with a subset of dataset type names
        butler.validateConfiguration(datasetTypeNames=["metric4"])

        # Rerun validation but ignore the bad datasetType
        butler.validateConfiguration(
            ignore=[
                "test_metric_comp",
                "metric3",
                "metric5",
                "calexp",
                "DummySC",
                "datasetType.component",
                "random_data",
                "random_data_2",
            ]
        )

    def testTransaction(self) -> None:
        butler = self.create_empty_butler(run=self.default_run)
        datasetTypeName = "test_metric"
        dimensions = butler.dimensions.conform(["instrument", "visit"])
        dimensionEntries: tuple[tuple[str, Mapping[str, Any]], ...] = (
            ("instrument", {"instrument": "DummyCam"}),
            ("physical_filter", {"instrument": "DummyCam", "name": "d-r", "band": "R"}),
            ("day_obs", {"instrument": "DummyCam", "id": 20250101}),
            (
                "visit",
                {
                    "instrument": "DummyCam",
                    "id": 42,
                    "name": "fortytwo",
                    "physical_filter": "d-r",
                    "day_obs": 20250101,
                },
            ),
        )
        storageClass = self.storageClassFactory.getStorageClass("StructuredData")
        metric = makeExampleMetrics()
        dataId = {"instrument": "DummyCam", "visit": 42}
        # Create and register a DatasetType
        datasetType = self.addDatasetType(datasetTypeName, dimensions, storageClass, butler.registry)
        with self.assertRaises(TransactionTestError):
            with butler.transaction():
                # Add needed Dimensions
                for args in dimensionEntries:
                    butler.registry.insertDimensionData(*args)
                # Store a dataset
                ref = butler.put(metric, datasetTypeName, dataId)
                self.assertIsInstance(ref, DatasetRef)
                # Test get of a ref.
                metricOut = butler.get(ref)
                self.assertEqual(metric, metricOut)
                # Test get
                metricOut = butler.get(datasetTypeName, dataId)
                self.assertEqual(metric, metricOut)
                # Check we can get components
                self.assertGetComponents(butler, ref, ("summary", "data", "output"), metric)
                raise TransactionTestError("This should roll back the entire transaction")
        with self.assertRaises(DataIdValueError, msg=f"Check can't expand DataId {dataId}"):
            butler.registry.expandDataId(dataId)
        # Should raise LookupError for missing data ID value
        with self.assertRaises(LookupError, msg=f"Check can't get by {datasetTypeName} and {dataId}"):
            butler.get(datasetTypeName, dataId)
        # Also check explicitly if Dataset entry is missing
        self.assertIsNone(butler.find_dataset(datasetType, dataId, collections=butler.collections.defaults))
        # Direct retrieval should not find the file in the Datastore
        with self.assertRaises(FileNotFoundError, msg=f"Check {ref} can't be retrieved directly"):
            butler.get(ref)

    def testMakeRepo(self) -> None:
        """Test that we can write butler configuration to a new repository via
        the Butler.makeRepo interface and then instantiate a butler from the
        repo root.
        """
        # Do not run the test if we know this datastore configuration does
        # not support a file system root
        if self.fullConfigKey is None:
            return

        # create two separate directories
        root1 = tempfile.mkdtemp(dir=self.root)
        root2 = tempfile.mkdtemp(dir=self.root)

        # This test asserts on repository creation itself, so it must not go
        # through the caching helper.
        self.assertFalse(Butler.has_repo_config(root1))
        butlerConfig = Butler.makeRepo(root1, config=Config(self.configFile))
        self.assertTrue(Butler.has_repo_config(root1))
        limited = Config(self.configFile)
        butler1 = Butler.from_config(butlerConfig)
        self.enterContext(butler1)
        assert isinstance(butler1, DirectButler), "Expect DirectButler in configuration"
        butlerConfig = Butler.makeRepo(root2, standalone=True, config=Config(self.configFile))
        full = Config(self.tmpConfigFile)
        butler2 = Butler.from_config(butlerConfig)
        self.enterContext(butler2)
        assert isinstance(butler2, DirectButler), "Expect DirectButler in configuration"
        # Butlers should have the same configuration regardless of whether
        # defaults were expanded.
        self.assertEqual(butler1._config, butler2._config)
        # Config files loaded directly should not be the same.
        self.assertNotEqual(limited, full)
        # Make sure "limited" doesn't have a few keys we know it should be
        # inheriting from defaults.
        self.assertIn(self.fullConfigKey, full)
        self.assertNotIn(self.fullConfigKey, limited)

        # Collections don't appear until something is put in them
        collections1 = set(butler1.registry.queryCollections())
        self.assertEqual(collections1, set())
        self.assertEqual(set(butler2.registry.queryCollections()), collections1)

        # Check that a config with no associated file name will not
        # work properly with relocatable Butler repo
        butlerConfig.configFile = None
        with self.assertRaises(ValueError):
            Butler.from_config(butlerConfig)

        with self.assertRaises(FileExistsError):
            Butler.makeRepo(self.root, standalone=True, config=Config(self.configFile), overwrite=False)

    def testStringification(self) -> None:
        butler = Butler.from_config(self.tmpConfigFile, run=self.default_run)
        self.enterContext(butler)
        butlerStr = str(butler)

        if self.datastoreStr is not None:
            for testStr in self.datastoreStr:
                self.assertIn(testStr, butlerStr)
        if self.registryStr is not None:
            self.assertIn(self.registryStr, butlerStr)

        datastoreName = butler._datastore.name
        if self.datastoreName is not None:
            for testStr in self.datastoreName:
                self.assertIn(testStr, datastoreName)

    def testButlerRewriteDataId(self) -> None:
        """Test that dataIds can be rewritten based on dimension records."""
        butler = self.create_empty_butler(run=self.default_run)

        storageClass = self.storageClassFactory.getStorageClass("StructuredDataDict")
        datasetTypeName = "random_data"

        # Create dimension records.
        butler.registry.insertDimensionData("instrument", {"name": "DummyCamComp"})
        butler.registry.insertDimensionData(
            "physical_filter", {"instrument": "DummyCamComp", "name": "d-r", "band": "R"}
        )
        butler.registry.insertDimensionData(
            "detector", {"instrument": "DummyCamComp", "id": 1, "full_name": "det1"}
        )

        dimensions = butler.dimensions.conform(["instrument", "exposure"])
        datasetType = DatasetType(datasetTypeName, dimensions, storageClass)
        butler.registry.registerDatasetType(datasetType)

        n_exposures = 5
        dayobs = 20210530

        # Create records for multiple day_obs but same seq_num to test that
        # we are constraining gets properly when day_obs/seq_num is used
        # for an exposure. Second day is year in future but is not used.
        for day_obs in (dayobs, dayobs + 1_00_00):
            butler.registry.insertDimensionData("day_obs", {"instrument": "DummyCamComp", "id": day_obs})

            for i in range(n_exposures):
                group_name = f"group_{day_obs}_{i}"
                butler.registry.insertDimensionData(
                    "group", {"instrument": "DummyCamComp", "name": group_name}
                )
                butler.registry.insertDimensionData(
                    "exposure",
                    {
                        "instrument": "DummyCamComp",
                        "id": day_obs + i,
                        "obs_id": f"exp_{day_obs}_{i}",
                        "seq_num": i,
                        "day_obs": day_obs,
                        "physical_filter": "d-r",
                        "group": group_name,
                    },
                )

        # Write some data.
        for i in range(n_exposures):
            metric = {"something": i, "other": "metric", "list": [2 * x for x in range(i)]}

            # Use the seq_num for the put to test rewriting.
            dataId = {"seq_num": i, "day_obs": dayobs, "instrument": "DummyCamComp", "physical_filter": "d-r"}
            ref = butler.put(metric, datasetTypeName, dataId=dataId)

            # Check that the exposure is correct in the dataId
            self.assertEqual(ref.dataId["exposure"], dayobs + i)

            # and check that we can get the dataset back with the same dataId
            new_metric = butler.get(datasetTypeName, dataId=dataId)
            self.assertEqual(new_metric, metric)

        # Check that we can find the datasets using the day_obs or the
        # exposure.day_obs.
        datasets_1 = list(
            butler.registry.queryDatasets(
                datasetType,
                collections=self.default_run,
                where="day_obs = :dayObs AND instrument = :instr",
                bind={"dayObs": dayobs, "instr": "DummyCamComp"},
            )
        )
        datasets_2 = list(
            butler.registry.queryDatasets(
                datasetType,
                collections=self.default_run,
                where="exposure.day_obs = :dayObs AND instrument = :instr",
                bind={"dayObs": dayobs, "instr": "DummyCamComp"},
            )
        )
        self.assertEqual(datasets_1, datasets_2)

    def testGetDatasetCollectionCaching(self):
        # Prior to DM-41117, there was a bug where get_dataset would throw
        # MissingCollectionError if you tried to fetch a dataset that was added
        # after the collection cache was last updated.
        reader_butler, datasetType = self.create_butler(self.default_run, "int", "datasettypename")
        writer_butler = self.create_empty_butler(writeable=True, run="new_run")
        dataId = {"instrument": "DummyCamComp", "visit": 423}
        put_ref = writer_butler.put(123, datasetType, dataId)
        get_ref = reader_butler.get_dataset(put_ref.id)
        self.assertEqual(get_ref.id, put_ref.id)
        # Also works when looking up via a hexadecimal string instead of a UUID
        # instance.
        hex_ref = reader_butler.get_dataset(put_ref.id.hex)
        self.assertEqual(hex_ref.id, put_ref.id)

    def testSharedCalibsTableCaching(self) -> None:
        """Test that calibrations still work after a look at a dataset type
        with the same dimensions that another butler has registered.
        """
        butler = self.create_empty_butler(run=self.default_run)
        writer_butler = self.create_empty_butler(run=self.default_run)
        dimensions = butler.dimensions.conform(["instrument"])
        calibration = DatasetType("calibration", dimensions, "int", isCalibration=True)
        butler.registry.registerDatasetType(calibration)
        butler.registry.insertDimensionData("instrument", {"name": "DummyCamComp"})
        butler.collections.register("calib", CollectionType.CALIBRATION)
        ref = butler.put(1, calibration, instrument="DummyCamComp")
        # Fill the cache before the other dataset type exists.
        list(butler.registry.queryDatasetTypes())
        writer_butler.registry.registerDatasetType(DatasetType("later", dimensions, "int"))
        self.assertEqual(butler.get_dataset_type("later").dimensions, dimensions)
        butler.registry.certify("calib", [ref], Timespan(None, None))
        self.assertEqual(butler.query_datasets(calibration, "calib", find_first=False), [ref])

    def testCollectionChainRedefine(self):
        butler = self._setup_to_test_collection_chain()

        butler.collections.redefine_chain("chain", "a")
        self._check_chain(butler, ["a"])

        # Duplicates are removed from the list of children
        butler.collections.redefine_chain("chain", ["c", "b", "c"])
        self._check_chain(butler, ["c", "b"])

        # Empty list clears the chain
        butler.collections.redefine_chain("chain", [])
        self._check_chain(butler, [])

        self._test_common_chain_functionality(butler, butler.collections.redefine_chain)

    def testCollectionChainPrepend(self):
        butler = self._setup_to_test_collection_chain()

        # Duplicates are removed from the list of children
        butler.collections.prepend_chain("chain", ["c", "b", "c"])
        self._check_chain(butler, ["c", "b"])

        # Prepend goes on the front of existing chain
        butler.collections.prepend_chain("chain", ["a"])
        self._check_chain(butler, ["a", "c", "b"])

        # Empty prepend does nothing
        butler.collections.prepend_chain("chain", [])
        self._check_chain(butler, ["a", "c", "b"])

        # Prepending children that already exist in the chain removes them from
        # their current position.
        butler.collections.prepend_chain("chain", ["d", "b", "c"])
        self._check_chain(butler, ["d", "b", "c", "a"])

        self._test_common_chain_functionality(butler, butler.collections.prepend_chain)

    def testCollectionChainExtend(self):
        butler = self._setup_to_test_collection_chain()

        # Duplicates are removed from the list of children
        butler.collections.extend_chain("chain", ["c", "b", "c"])
        self._check_chain(butler, ["c", "b"])

        # Extend goes on the end of existing chain
        butler.collections.extend_chain("chain", ["a"])
        self._check_chain(butler, ["c", "b", "a"])

        # Empty extend does nothing
        butler.collections.extend_chain("chain", [])
        self._check_chain(butler, ["c", "b", "a"])

        # Extending children that already exist in the chain removes them from
        # their current position.
        butler.collections.extend_chain("chain", ["d", "b", "c"])
        self._check_chain(butler, ["a", "d", "b", "c"])

        self._test_common_chain_functionality(butler, butler.collections.extend_chain)

    def testCollectionChainRemove(self) -> None:
        butler = self._setup_to_test_collection_chain()

        butler.collections.redefine_chain("chain", ["a", "b", "c", "d"])

        butler.collections.remove_from_chain("chain", "c")
        self._check_chain(butler, ["a", "b", "d"])

        # Duplicates are allowed in the list of children
        butler.collections.remove_from_chain("chain", ["b", "b", "a"])
        self._check_chain(butler, ["d"])

        # Empty remove does nothing
        butler.collections.remove_from_chain("chain", [])
        self._check_chain(butler, ["d"])

        # Removing children that aren't in the chain does nothing
        butler.collections.remove_from_chain("chain", ["a", "chain"])
        self._check_chain(butler, ["d"])

        self._test_common_chain_functionality(
            butler, butler.collections.remove_from_chain, skip_cycle_check=True
        )

    def _setup_to_test_collection_chain(self) -> Butler:
        butler = self.create_empty_butler(writeable=True)

        butler.collections.register("chain", CollectionType.CHAINED)

        runs = ["a", "b", "c", "d"]
        for run in runs:
            butler.collections.register(run)

        butler.collections.register("staticchain", CollectionType.CHAINED)
        butler.collections.redefine_chain("staticchain", ["a", "b"])

        return butler

    def _check_chain(self, butler: Butler, expected: list[str]) -> None:
        children = butler.collections.get_info("chain").children
        self.assertEqual(expected, list(children))

    def _test_common_chain_functionality(
        self, butler, func: Callable[[str, str | list[str]], Any], *, skip_cycle_check=False
    ) -> None:
        # Missing parent collection
        with self.assertRaises(MissingCollectionError):
            func("doesnotexist", [])
        # Missing child collection
        with self.assertRaises(MissingCollectionError):
            func("chain", ["doesnotexist"])
        # Forbid operations on non-chained collections
        with self.assertRaises(CollectionTypeError):
            func("d", ["a"])

        # Prevent collection cycles
        if not skip_cycle_check:
            butler.collections.register("chain2", CollectionType.CHAINED)
            func("chain2", "chain")
            with self.assertRaises(CollectionCycleError):
                func("chain", "chain2")

        # Make sure none of the earlier operations interfered with unrelated
        # chains.
        self.assertEqual(["a", "b"], list(butler.collections.get_info("staticchain").children))

        with butler._caching_context():
            with self.assertRaisesRegex(RuntimeError, "Chained collection modification not permitted"):
                func("chain", "a")

    def test_transfer_dimension_records_from(self) -> None:
        source_butler = self.create_empty_butler(writeable=True)
        source_butler.import_(filename=_get_test_data_path("lsstcam-subset.yaml"))

        visit_id = 2025120200439
        exposure_id = visit_id
        target_butler = self.enterContext(create_populated_sqlite_registry())
        target_butler.transfer_dimension_records_from(
            source_butler,
            [
                # Should trigger the lookup of visit and all its associated
                # "populated_by" records (visit_detector_region,
                # visit_definition, etc.)
                DataCoordinate.standardize(
                    {"instrument": "LSSTCam", "visit": visit_id, "detector": 10},
                    universe=source_butler.dimensions,
                ),
                # Shouldn't add any records to the lookup.
                DataCoordinate.make_empty(source_butler.dimensions),
            ],
        )

        def _fetch_record(dimension: str) -> DimensionRecord:
            records = target_butler.query_dimension_records(dimension)
            self.assertEqual(len(records), 1)
            return records[0]

        visit = _fetch_record("visit")
        self.assertEqual(visit.id, visit_id)
        self.assertEqual(visit.day_obs, 20251202)
        self.assertEqual(visit.target_name, "lowdust")
        self.assertEqual(visit.seq_num, 439)
        original_visit = source_butler.query_dimension_records("visit", instrument="LSSTCam", visit=visit_id)[
            0
        ]
        self.assertEqual(visit.region, original_visit.region)
        self.assertEqual(visit.timespan, original_visit.timespan)

        visit_detector_region = _fetch_record("visit_detector_region")
        self.assertEqual(visit_detector_region.instrument, "LSSTCam")
        self.assertEqual(visit_detector_region.detector, 10)
        self.assertEqual(visit_detector_region.visit, visit_id)
        original_visit_detector_region = source_butler.query_dimension_records(
            "visit_detector_region", instrument="LSSTCam", visit=visit_id, detector=10
        )[0]
        self.assertEqual(visit_detector_region.region, original_visit_detector_region.region)

        visit_definition = _fetch_record("visit_definition")
        self.assertEqual(visit_definition.instrument, "LSSTCam")
        self.assertEqual(visit_definition.exposure, 2025120200439)
        self.assertEqual(visit_definition.visit, visit_id)

        # The matching exposure record should have been pulled in via
        # visit -> visit_definition.
        exposure = _fetch_record("exposure")
        self.assertEqual(exposure.instrument, "LSSTCam")
        self.assertEqual(exposure.id, 2025120200439)
        self.assertEqual(exposure.obs_id, "MC_O_20251202_000439")
        original_exposure = source_butler.query_dimension_records(
            "exposure", instrument="LSSTCam", exposure=exposure_id
        )[0]
        self.assertEqual(exposure.timespan, original_exposure.timespan)

        group = _fetch_record("group")
        self.assertEqual(group.instrument, "LSSTCam")
        self.assertEqual(group.name, "2025-12-03T07:58:10.858")

        visit_system_memberships = target_butler.query_dimension_records("visit_system_membership")
        visit_system_memberships.sort(key=lambda record: record.visit_system)
        self.assertEqual(len(visit_system_memberships), 2)
        self.assertEqual(visit_system_memberships[0].visit_system, 0)
        self.assertEqual(visit_system_memberships[1].visit_system, 2)
        self.assertEqual(visit_system_memberships[0].visit, visit_id)
        self.assertEqual(visit_system_memberships[1].visit, visit_id)

        visit_systems = target_butler.query_dimension_records("visit_system")
        visit_systems.sort(key=lambda record: record.id)
        visit_system_memberships.sort(key=lambda record: record.visit_system)
        self.assertEqual(visit_systems[0].id, 0)
        self.assertEqual(visit_systems[1].id, 2)
        self.assertEqual(visit_systems[0].name, "one-to-one")
        self.assertEqual(visit_systems[1].name, "by-seq-start-end")


class FileDatastoreButlerTests(ButlerTests):
    """Common tests and specialization of ButlerTests for butlers backed
    by datastores that inherit from FileDatastore.
    """

    trustModeSupported = True

    def testComponentFromOverriddenStorageClassWarns(self) -> None:
        """Test that getting a component that only the read storage class
        defines warns, since the whole dataset has to be retrieved and
        converted before the component can be extracted.
        """
        write_sc = self.storageClassFactory.getStorageClass("StructuredDataNoComponents")
        read_sc = self.storageClassFactory.getStorageClass("MetricsConversion")
        butler, datasetType = self.create_butler(self.default_run, write_sc, "unstructured")
        metric = makeExampleMetrics()
        dataId = {"instrument": "DummyCamComp", "visit": 423}
        ref = butler.put(metric, datasetType, dataId)
        component_ref = ref.overrideStorageClass(read_sc).makeComponentRef("summary")

        logger = "lsst.daf.butler.datastores.file_datastore.get"
        with self.assertLogs(logger, level="WARNING") as cm:
            self.assertEqual(butler.get(component_ref), metric.summary)
        message = "\n".join(cm.output)
        # The message must name the component, the storage class that lacks it
        # along with the components it does have, and the storage class the
        # dataset has to be converted to.
        self.assertIn("summary", message)
        self.assertIn(write_sc.name, message)
        self.assertIn("components it does define: none", message)
        self.assertIn(read_sc.name, message)
        self.assertIn("less efficient", message)

        # Reading a component that the write storage class does define must not
        # warn.
        composite_type = self.addDatasetType(
            "composite", datasetType.dimensions, "StructuredData", butler.registry
        )
        composite_ref = butler.put(metric, composite_type, dataId)
        with self.assertNoLogs(logger, level="WARNING"):
            self.assertEqual(butler.get(composite_ref.makeComponentRef("summary")), metric.summary)

    def checkFileExists(self, root: str | ResourcePath, relpath: str | ResourcePath) -> bool:
        """Check if file exists at a given path (relative to root).

        Test testPutTemplates verifies actual physical existance of the files
        in the requested location.
        """
        uri = ResourcePath(root, forceDirectory=True)
        return uri.join(relpath).exists()

    def testPutTemplates(self) -> None:
        storageClass = self.storageClassFactory.getStorageClass("StructuredDataNoComponents")
        butler = self.create_empty_butler(run=self.default_run)

        # Add needed Dimensions
        butler.registry.insertDimensionData("instrument", {"name": "DummyCamComp"})
        butler.registry.insertDimensionData(
            "physical_filter", {"instrument": "DummyCamComp", "name": "d-r", "band": "R"}
        )
        butler.registry.insertDimensionData("day_obs", {"instrument": "DummyCamComp", "id": 20250101})
        butler.registry.insertDimensionData(
            "visit",
            {
                "instrument": "DummyCamComp",
                "id": 423,
                "name": "v423",
                "physical_filter": "d-r",
                "day_obs": 20250101,
            },
        )
        butler.registry.insertDimensionData(
            "visit",
            {
                "instrument": "DummyCamComp",
                "id": 425,
                "name": "v425",
                "physical_filter": "d-r",
                "day_obs": 20250101,
            },
        )

        # Create and store a dataset
        metric = makeExampleMetrics()

        # Create two almost-identical DatasetTypes (both will use default
        # template)
        dimensions = butler.dimensions.conform(["instrument", "visit"])
        butler.registry.registerDatasetType(DatasetType("metric1", dimensions, storageClass))
        butler.registry.registerDatasetType(DatasetType("metric2", dimensions, storageClass))
        butler.registry.registerDatasetType(DatasetType("metric3", dimensions, storageClass))

        dataId1 = {"instrument": "DummyCamComp", "visit": 423}
        dataId2 = {"instrument": "DummyCamComp", "visit": 423, "physical_filter": "d-r"}

        # Put with exactly the data ID keys needed
        ref = butler.put(metric, "metric1", dataId1)
        uri = butler.getURI(ref)
        self.assertTrue(uri.exists())
        self.assertTrue(
            uri.unquoted_path.endswith(f"{self.default_run}/metric1/??#?/d-r/DummyCamComp_423.pickle")
        )

        # Check the template based on dimensions
        if hasattr(butler._datastore, "templates"):
            butler._datastore.templates.validateTemplates([ref])

        # Put with extra data ID keys (physical_filter is an optional
        # dependency); should not change template (at least the way we're
        # defining them  to behave now; the important thing is that they
        # must be consistent).
        ref = butler.put(metric, "metric2", dataId2)
        uri = butler.getURI(ref)
        self.assertTrue(uri.exists())
        self.assertTrue(
            uri.unquoted_path.endswith(f"{self.default_run}/metric2/d-r/DummyCamComp_v423.pickle")
        )

        # Check the template based on dimensions
        if hasattr(butler._datastore, "templates"):
            butler._datastore.templates.validateTemplates([ref])

        # Use a template that has a typo in dimension record metadata.
        # Easier to test with a butler that has a ref with records attached.
        template = FileTemplate("a/{visit.name}/{id}_{visit.namex:?}.fits")
        with self.assertLogs("lsst.daf.butler.datastore.file_templates", "INFO"):
            path = template.format(ref)
        self.assertEqual(path, f"a/v423/{ref.id}_fits")

        template = FileTemplate("a/{visit.name}/{id}_{visit.namex}.fits")
        with self.assertRaises(KeyError):
            with self.assertLogs("lsst.daf.butler.datastore.file_templates", "INFO"):
                template.format(ref)

        # Now use a file template that will not result in unique filenames
        with self.assertRaises(FileTemplateValidationError):
            butler.put(metric, "metric3", dataId1)

    def testRetrieveSameFileNames(self) -> None:
        """Test retrieval of artifacts that differ only in the directory."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
            root = ResourcePath(tmpdir, forceDirectory=True)
            self._check_retrieve_same_file_names(root, root)

    def _check_retrieve_same_file_names(self, source: ResourcePath, root: ResourcePath) -> None:
        """Test retrieval of artifacts that differ only in the directory.

        Parameters
        ----------
        source : `lsst.resources.ResourcePath`
            Directory for the files to ingest.
        root : `lsst.resources.ResourcePath`
            Local directory for the retrieved artifacts.
        """
        butler, dataset_type = self.create_butler(self.default_run, "StructuredDataDictYaml", "metrics")
        datasets = []
        for visit in (423, 424):
            path = source.join(f"in{visit}/same.yaml")
            path.write(f"visit: {visit}\n".encode())
            data_id = butler.registry.expandDataId(instrument="DummyCamComp", visit=visit)
            ref = DatasetRef(dataset_type, data_id, run=self.default_run)
            datasets.append(FileDataset(path, ref))
        butler.ingest(*datasets, transfer="direct")
        refs = [dataset.refs[0] for dataset in datasets]

        with self.assertRaisesRegex(FileExistsError, "More than one of the requested artifacts"):
            butler.retrieveArtifacts(refs, root.join("out/"), preserve_path=False, overwrite=True)

        zip_file = butler.retrieve_artifacts_zip(refs, root)
        butler.pruneDatasets(refs, purge=True, unstore=True)
        butler.ingest_zip(zip_file, transfer="copy")
        for ref in refs:
            self.assertEqual(butler.get(ref), {"visit": ref.dataId["visit"]})

    def testImportExport(self) -> None:
        # Run put/get tests just to create and populate a repo.
        storageClass = self.storageClassFactory.getStorageClass("StructuredDataNoComponents")
        self.runImportExportTest(storageClass)

    @unittest.expectedFailure
    def testImportExportVirtualComposite(self) -> None:
        # Run put/get tests just to create and populate a repo.
        storageClass = self.storageClassFactory.getStorageClass("StructuredComposite")
        self.runImportExportTest(storageClass)

    def runImportExportTest(self, storageClass: StorageClass) -> None:
        """Test exporting and importing.

        This test does an export to a temp directory and an import back
        into a new temp directory repo. It does not assume a posix datastore.
        """
        exportButler = self.runPutGetTest(storageClass, "test_metric")

        # Test that we must have a file extension.
        with self.assertRaises(ValueError):
            with exportButler.export(filename="dump", directory=".") as export:
                pass

        # Test that unknown format is not allowed.
        with self.assertRaises(ValueError):
            with exportButler.export(filename="dump.fits", directory=".") as export:
                pass

        # Test that the repo actually has at least one dataset.
        datasets = list(exportButler.registry.queryDatasets(..., collections=...))
        self.assertGreater(len(datasets), 0)
        # Add a DimensionRecord that's unused by those datasets.
        skymapRecord = {"name": "example_skymap", "hash": (50).to_bytes(8, byteorder="little")}
        exportButler.registry.insertDimensionData("skymap", skymapRecord)
        # Export and then import datasets.
        with safeTestTempDir(TESTDIR) as exportDir:
            exportFile = os.path.join(exportDir, "exports.yaml")
            with exportButler.export(filename=exportFile, directory=exportDir, transfer="auto") as export:
                export.saveDatasets(datasets)
                # Export the same datasets again. This should quietly do
                # nothing because of internal deduplication, and it shouldn't
                # complain about being asked to export the "htm7" elements even
                # though there aren't any in these datasets or in the database.
                export.saveDatasets(datasets, elements=["htm7"])
                # Save one of the data IDs again; this should be harmless
                # because of internal deduplication.
                export.saveDataIds([datasets[0].dataId])
                # Save some dimension records directly.
                export.saveDimensionData("skymap", [skymapRecord])
            self.assertTrue(os.path.exists(exportFile))
            with safeTestTempDir(TESTDIR) as importDir:
                # We always want this to be a local posix butler
                make_repo_for_test(
                    importDir, config=Config(os.path.join(TESTDIR, "config/basic/butler.yaml"))
                )
                # Calling script.butlerImport tests the implementation of the
                # butler command line interface "import" subcommand. Functions
                # in the script folder are generally considered protected and
                # should not be used as public api.
                with open(exportFile) as f:
                    script.butlerImport(
                        importDir,
                        export_file=f,
                        directory=exportDir,
                        transfer="auto",
                        skip_dimensions=None,
                    )
                importButler = Butler.from_config(importDir, run=self.default_run)
                self.enterContext(importButler)
                for ref in datasets:
                    with self.subTest(ref=repr(ref)):
                        # Test for existence by passing in the DatasetType and
                        # data ID separately, to avoid lookup by dataset_id.
                        self.assertTrue(importButler.exists(ref.datasetType, ref.dataId))
                self.assertEqual(
                    list(importButler.registry.queryDimensionRecords("skymap")),
                    [importButler.dimensions["skymap"].RecordClass(**skymapRecord)],
                )

    def testRemoveRuns(self) -> None:
        storageClass = self.storageClassFactory.getStorageClass("StructuredDataNoComponents")
        butler = self.create_empty_butler(writeable=True)
        # Load registry data with dimensions to hang datasets off of.
        butler.import_(filename=ResourcePath("resource://lsst.daf.butler/tests/registry_data/base.yaml"))
        # Add some RUN-type collection.
        run1 = "run1"
        butler.collections.register(run1)
        run2 = "run2"
        butler.collections.register(run2)
        # put a dataset in each
        metric = makeExampleMetrics()
        dimensions = butler.dimensions.conform(["instrument", "physical_filter"])
        datasetType = self.addDatasetType(
            "prune_collections_test_dataset", dimensions, storageClass, butler.registry
        )
        ref1 = butler.put(metric, datasetType, {"instrument": "Cam1", "physical_filter": "Cam1-G"}, run=run1)
        ref2 = butler.put(metric, datasetType, {"instrument": "Cam1", "physical_filter": "Cam1-G"}, run=run2)
        uri1 = butler.getURI(ref1)
        uri2 = butler.getURI(ref2)

        # Put one of the runs in a chain.
        butler.collections.register("Chain", CollectionType.CHAINED)
        butler.collections.extend_chain("Chain", run1)

        with self.assertRaises(OrphanedRecordError):
            butler.registry.removeDatasetType(datasetType.name)

        # Remove a non-run.
        with self.assertRaises(TypeError):
            butler.removeRuns(["Chain"])

        # Remove without unlinking from chain should fail, before any dataset
        # is removed.
        with self.assertRaisesRegex(OrphanedRecordError, "run1 in Chain"):
            butler.removeRuns([run2, run1])
        self.assertEqual(butler.get(ref1), metric)
        self.assertEqual(butler.get(ref2), metric)

        # Remove from both runs. No longer use unstore parameter since it
        # always purges.
        butler.removeRuns([run1, run2], unlink_from_chains=True)

        # Should be nothing in registry for either one, and datastore should
        # not think either exists.
        with self.assertRaises(MissingCollectionError):
            butler.collections.get_info(run1)
        with self.assertRaises(MissingCollectionError):
            butler.collections.get_info(run1)
        self.assertFalse(butler.stored(ref1))
        self.assertFalse(butler.stored(ref2))
        # We always unstore so both URIs should be gone.
        self.assertFalse(uri1.exists())
        self.assertFalse(uri2.exists())

        # Now that the collections have been pruned we can remove the
        # dataset type
        butler.registry.removeDatasetType(datasetType.name)

        with self.assertLogs("lsst.daf.butler.registry", "INFO") as cm:
            butler.registry.removeDatasetType(("test*", "test*"))
        self.assertIn("not defined", "\n".join(cm.output))

    def remove_dataset_out_of_band(self, butler: Butler, ref: DatasetRef) -> None:
        """Simulate an external actor removing a file outside of Butler's
        knowledge.

        Subclasses may override to handle more complicated datastore
        configurations.
        """
        uri = butler.getURI(ref)
        uri.remove()
        datastore = cast(FileDatastore, butler._datastore)
        datastore.cacheManager.remove_from_cache(ref)

    def testPruneDatasets(self) -> None:
        storageClass = self.storageClassFactory.getStorageClass("StructuredDataNoComponents")
        butler = self.create_empty_butler(writeable=True)
        # Load registry data with dimensions to hang datasets off of.
        butler.import_(filename=_get_test_data_path("base.yaml"))
        # Add some RUN-type collections.
        run1 = "run1"
        butler.collections.register(run1)
        run2 = "run2"
        butler.collections.register(run2)
        # put some datasets.  ref1 and ref2 have the same data ID, and are in
        # different runs.  ref3 has a different data ID.
        metric = makeExampleMetrics()
        dimensions = butler.dimensions.conform(["instrument", "physical_filter"])
        datasetType = self.addDatasetType(
            "prune_collections_test_dataset", dimensions, storageClass, butler.registry
        )
        ref1 = butler.put(metric, datasetType, {"instrument": "Cam1", "physical_filter": "Cam1-G"}, run=run1)
        ref2 = butler.put(metric, datasetType, {"instrument": "Cam1", "physical_filter": "Cam1-G"}, run=run2)
        ref3 = butler.put(metric, datasetType, {"instrument": "Cam1", "physical_filter": "Cam1-R1"}, run=run1)

        many_stored = butler.stored_many([ref1, ref2, ref3])
        for ref, stored in many_stored.items():
            self.assertTrue(stored, f"Ref {ref} should be stored")

        many_exists = butler._exists_many(ref for ref in (ref1, ref2, ref3))
        for ref, exists in many_exists.items():
            self.assertTrue(exists, f"Checking ref {ref} exists.")
            self.assertEqual(exists, DatasetExistence.VERIFIED, f"Ref {ref} should be stored")

        # Simple prune.
        butler.pruneDatasets([ref1, ref2, ref3], purge=True, unstore=True)
        self.assertFalse(butler.exists(ref1.datasetType, ref1.dataId, collections=run1))

        many_stored = butler.stored_many([ref1, ref2, ref3])
        for ref, stored in many_stored.items():
            self.assertFalse(stored, f"Ref {ref} should not be stored")

        many_exists = butler._exists_many([ref1, ref2, ref3])
        for ref, exists in many_exists.items():
            self.assertEqual(exists, DatasetExistence.UNRECOGNIZED, f"Ref {ref} should not be stored")

        # Put data back.
        ref1_new = butler.put(metric, ref1)
        self.assertEqual(ref1_new, ref1)  # Reuses original ID.
        ref2 = butler.put(metric, ref2)

        many_stored = butler.stored_many([ref1, ref2, ref3])
        self.assertTrue(many_stored[ref1])
        self.assertTrue(many_stored[ref2])
        self.assertFalse(many_stored[ref3])

        ref3 = butler.put(metric, ref3)

        many_exists = butler._exists_many([ref1, ref2, ref3])
        for ref, exists in many_exists.items():
            self.assertTrue(exists, f"Ref {ref} should not be stored")

        # Clear out the datasets from registry and start again.
        refs = [ref1, ref2, ref3]
        butler.pruneDatasets(refs, purge=True, unstore=True)
        for ref in refs:
            butler.put(metric, ref)

        # Confirm we can retrieve deferred.
        dref1 = butler.getDeferred(ref1)  # known and exists
        metric1 = dref1.get()
        self.assertEqual(metric1, metric)

        # Test different forms of file availability.
        # Need to be in a state where:
        # - one ref just has registry record.
        # - one ref has a missing file but a datastore record.
        # - one ref has a missing datastore record but file is there.
        # - one ref does not exist anywhere.
        # Do not need to test a ref that has everything since that is tested
        # above.
        ref0 = DatasetRef(
            datasetType,
            DataCoordinate.standardize(
                {"instrument": "Cam1", "physical_filter": "Cam1-G"}, universe=butler.dimensions
            ),
            run=run1,
        )

        # Delete from datastore and retain in Registry.
        butler.pruneDatasets([ref1], purge=False, unstore=True, disassociate=False)

        # File has been removed.
        self.remove_dataset_out_of_band(butler, ref2)

        # Datastore has lost track.
        butler._datastore.forget([ref3])

        # First test with a standard butler.
        exists_many = butler._exists_many([ref0, ref1, ref2, ref3], full_check=True)
        self.assertEqual(exists_many[ref0], DatasetExistence.UNRECOGNIZED)
        self.assertEqual(exists_many[ref1], DatasetExistence.RECORDED)
        self.assertEqual(exists_many[ref2], DatasetExistence.RECORDED | DatasetExistence.DATASTORE)
        self.assertEqual(exists_many[ref3], DatasetExistence.RECORDED)

        exists_many = butler._exists_many([ref0, ref1, ref2, ref3], full_check=False)
        self.assertEqual(exists_many[ref0], DatasetExistence.UNRECOGNIZED)
        self.assertEqual(exists_many[ref1], DatasetExistence.RECORDED | DatasetExistence._ASSUMED)
        self.assertEqual(exists_many[ref2], DatasetExistence.KNOWN)
        self.assertEqual(exists_many[ref3], DatasetExistence.RECORDED | DatasetExistence._ASSUMED)
        self.assertTrue(exists_many[ref2])

        # Check that per-ref query gives the same answer as many query.
        for ref, exists in exists_many.items():
            self.assertEqual(butler.exists(ref, full_check=False), exists)

        # Get deferred checks for existence before it allows it to be
        # retrieved.
        with self.assertRaises(LookupError):
            butler.getDeferred(ref3)  # not known, file exists
        dref2 = butler.getDeferred(ref2)  # known but file missing
        with self.assertRaises(FileNotFoundError):
            dref2.get()

        # Test again with a trusting butler.
        if self.trustModeSupported:
            butler._datastore.trustGetRequest = True
            exists_many = butler._exists_many([ref0, ref1, ref2, ref3], full_check=True)
            self.assertEqual(exists_many[ref0], DatasetExistence.UNRECOGNIZED)
            self.assertEqual(exists_many[ref1], DatasetExistence.RECORDED)
            self.assertEqual(exists_many[ref2], DatasetExistence.RECORDED | DatasetExistence.DATASTORE)
            self.assertEqual(exists_many[ref3], DatasetExistence.RECORDED | DatasetExistence._ARTIFACT)

            # When trusting we can get a deferred dataset handle that is not
            # known but does exist.
            dref3 = butler.getDeferred(ref3)
            metric3 = dref3.get()
            self.assertEqual(metric3, metric)

            # Check that per-ref query gives the same answer as many query.
            for ref, exists in exists_many.items():
                self.assertEqual(butler.exists(ref, full_check=True), exists)

            # Create a ref that surprisingly has the UUID of an existing ref
            # but is not the same.
            ref_bad = DatasetRef(datasetType, dataId=ref3.dataId, run=ref3.run, id=ref2.id)
            with self.assertRaises(ValueError):
                butler.exists(ref_bad)

            # Create a ref that has a compatible storage class.
            ref_compat = ref2.overrideStorageClass("StructuredDataDict")
            exists = butler.exists(ref_compat)
            self.assertEqual(exists, exists_many[ref2])

            # Remove everything and start from scratch.
            butler._datastore.trustGetRequest = False
            butler.pruneDatasets(refs, purge=True, unstore=True)
            for ref in refs:
                butler.put(metric, ref)

            # These tests mess directly with the trash table and can leave the
            # datastore in an odd state. Do them at the end.
            # Check that in normal mode, deleting the record will lead to
            # trash not touching the file.
            uri1 = butler.getURI(ref1)
            butler._datastore.bridge.moveToTrash(
                [ref1], transaction=None
            )  # Update the dataset_location table
            butler._datastore.forget([ref1])
            butler._datastore.trash(ref1)
            butler._datastore.emptyTrash()
            self.assertTrue(uri1.exists())
            uri1.remove()  # Clean it up.

            # Simulate execution butler setup by deleting the datastore
            # record but keeping the file around and trusting.
            butler._datastore.trustGetRequest = True
            uris = butler.get_many_uris(iter([ref2, ref3]))
            uri2 = uris[ref2].primaryURI
            uri3 = uris[ref3].primaryURI
            self.assertTrue(uri2.exists())
            self.assertTrue(uri3.exists())

            # Remove the datastore record.
            butler._datastore.bridge.moveToTrash(
                [ref2], transaction=None
            )  # Update the dataset_location table
            butler._datastore.forget([ref2])
            self.assertTrue(uri2.exists())
            butler._datastore.trash([ref2, ref3])
            # Immediate removal for ref2 file
            self.assertFalse(uri2.exists())
            # But ref3 has to wait for the empty.
            self.assertTrue(uri3.exists())
            butler._datastore.emptyTrash()
            self.assertFalse(uri3.exists())

            # Clear out the datasets from registry.
            butler.pruneDatasets([ref1, ref2, ref3], purge=True, unstore=True)

    def test_butler_metrics(self):
        """Test that metrics are collected."""
        run = "test_run"
        metrics = ButlerMetrics()
        butler, datasetType = self.create_butler(
            run, "MetricsExampleModelProvenance", "prov_metric", metrics=metrics
        )
        data = MetricsExampleModel(
            summary={"AM1": 5.2, "AM2": 30.6},
            output={"a": [1, 2, 3], "b": {"blue": 5, "red": "green"}},
            data=[563, 234, 456.7, 752, 8, 9, 27],
        )

        data_ref = butler.put(data, datasetType, visit=424, instrument="DummyCamComp")
        butler.get(data_ref)
        butler.get(data_ref)
        self.assertEqual(metrics.n_get, 2)
        self.assertGreater(metrics.time_in_get, 0.0)
        self.assertEqual(metrics.n_put, 1)
        self.assertGreater(metrics.time_in_put, 0.0)

        deferred = butler.getDeferred(data_ref)
        deferred.get()
        self.assertEqual(metrics.n_get, 3)

        with butler.record_metrics() as new:
            data_ref_2 = butler.put(data, datasetType, visit=425, instrument="DummyCamComp")
            butler.get(data_ref)

            butler.pruneDatasets([data_ref, data_ref_2], purge=True, unstore=True)
            with ResourcePath.temporary_uri(suffix=".json") as tmpFile:
                tmpFile.write(data.model_dump_json().encode())
                refs = [
                    DatasetRef(datasetType, data_ref_2.dataId, run),
                    DatasetRef(datasetType, data_ref.dataId, run),
                ]
                datasets = [FileDataset(path=tmpFile, refs=refs)]
                butler.ingest(*datasets, transfer="copy")

        self.assertEqual(new.n_get, 1)
        self.assertEqual(new.n_put, 1)
        self.assertEqual(new.n_ingest, 2)


class PosixDatastoreButlerTestCase(FileDatastoreButlerTests, unittest.TestCase):
    """PosixDatastore specialization of a butler"""

    configFile = os.path.join(TESTDIR, "config/basic/butler.yaml")
    fullConfigKey: str | None = ".datastore.formatters"
    validationCanFail = True
    datastoreStr = ["/tmp"]
    datastoreName = [f"FileDatastore@{BUTLER_ROOT_TAG}"]
    registryStr = "/gen3.sqlite3"

    def testPathConstructor(self) -> None:
        """Independent test of constructor using PathLike."""
        butler = Butler.from_config(self.tmpConfigFile, run=self.default_run)
        self.enterContext(butler)
        self.assertIsInstance(butler, Butler)

        # And again with a Path object with the butler yaml
        path = pathlib.Path(self.tmpConfigFile)
        butler = Butler.from_config(path, writeable=False)
        self.enterContext(butler)
        self.assertIsInstance(butler, Butler)

        # And again with a Path object without the butler yaml
        # (making sure we skip it if the tmp config doesn't end
        # in butler.yaml -- which is the case for a subclass)
        if self.tmpConfigFile.endswith("butler.yaml"):
            path = pathlib.Path(os.path.dirname(self.tmpConfigFile))
            butler = Butler.from_config(path, writeable=False)
            self.enterContext(butler)
            self.assertIsInstance(butler, Butler)

    def testExportTransferCopy(self) -> None:
        """Test local export using all transfer modes"""
        storageClass = self.storageClassFactory.getStorageClass("StructuredDataNoComponents")
        exportButler = self.runPutGetTest(storageClass, "test_metric")
        # Test that the repo actually has at least one dataset.
        datasets = list(exportButler.registry.queryDatasets(..., collections=...))
        self.assertGreater(len(datasets), 0)
        uris = [exportButler.getURI(d) for d in datasets]
        assert isinstance(exportButler._datastore, FileDatastore)
        datastoreRoot = exportButler.get_datastore_roots()[exportButler.get_datastore_names()[0]]

        pathsInStore = [uri.relative_to(datastoreRoot) for uri in uris]

        for path in pathsInStore:
            # Assume local file system
            assert path is not None
            self.assertTrue(self.checkFileExists(datastoreRoot, path), f"Checking path {path}")

        for transfer in ("copy", "link", "symlink", "relsymlink"):
            with safeTestTempDir(TESTDIR) as exportDir:
                with exportButler.export(directory=exportDir, format="yaml", transfer=transfer) as export:
                    export.saveDatasets(datasets)
                    for path in pathsInStore:
                        assert path is not None
                        self.assertTrue(
                            self.checkFileExists(exportDir, path),
                            f"Check that mode {transfer} exported files",
                        )

    def testPytypeCoercion(self) -> None:
        """Test python type coercion on Butler.get and put."""
        # Store some data with the normal example storage class.
        storageClass = self.storageClassFactory.getStorageClass("StructuredDataNoComponents")
        datasetTypeName = "test_metric"
        butler = self.runPutGetTest(storageClass, datasetTypeName)

        dataId = {"instrument": "DummyCamComp", "visit": 423}
        metric = butler.get(datasetTypeName, dataId=dataId)
        self.assertEqual(get_full_type_name(metric), "lsst.daf.butler.tests.MetricsExample")

        datasetType_ori = butler.get_dataset_type(datasetTypeName)
        self.assertEqual(datasetType_ori.storageClass.name, "StructuredDataNoComponents")

        # Now need to hack the registry dataset type definition.
        # There is no API for this.
        assert isinstance(butler._registry, SqlRegistry)
        manager = butler._registry._managers.datasets
        assert hasattr(manager, "_db") and hasattr(manager, "_static")
        manager._db.update(
            manager._static.dataset_type,
            {"name": datasetTypeName},
            {datasetTypeName: datasetTypeName, "storage_class": "StructuredDataNoComponentsModel"},
        )

        # Force reset of dataset type cache
        butler.registry.refresh()

        datasetType_new = butler.get_dataset_type(datasetTypeName)
        self.assertEqual(datasetType_new.name, datasetType_ori.name)
        self.assertEqual(datasetType_new.storageClass.name, "StructuredDataNoComponentsModel")

        metric_model = butler.get(datasetTypeName, dataId=dataId)
        self.assertNotEqual(type(metric_model), type(metric))
        self.assertEqual(get_full_type_name(metric_model), "lsst.daf.butler.tests.MetricsExampleModel")

        # Put the model and read it back to show that everything now
        # works as normal.
        metric_ref = butler.put(metric_model, datasetTypeName, dataId=dataId, visit=424)
        metric_model_new = butler.get(metric_ref)
        self.assertEqual(metric_model_new, metric_model)

        # Hack the storage class again to something that will fail on the
        # get with no conversion class.
        manager._db.update(
            manager._static.dataset_type,
            {"name": datasetTypeName},
            {datasetTypeName: datasetTypeName, "storage_class": "StructuredDataListYaml"},
        )
        butler.registry.refresh()

        with self.assertRaises(ValueError):
            butler.get(datasetTypeName, dataId=dataId)

    def test_provenance(self):
        """Test that provenance is attached on put."""
        run = "test_run"
        butler, datasetType = self.create_butler(run, "MetricsExampleModelProvenance", "prov_metric")
        metric = MetricsExampleModel(
            summary={"AM1": 5.2, "AM2": 30.6},
            output={"a": [1, 2, 3], "b": {"blue": 5, "red": "green"}},
            data=[563, 234, 456.7, 752, 8, 9, 27],
        )
        # Provenance can be attached to the object being put. Whether
        # it is or not is dependent on the formatter. For this test we
        # copy on adding provenance to ensure they differ.
        self.assertIsNone(metric.dataset_id)
        metric_ref = butler.put(metric, datasetType, visit=424, instrument="DummyCamComp")
        self.assertIsNone(metric.dataset_id)
        metric_2 = butler.get(metric_ref)
        self.assertEqual(metric_2.data, metric.data)
        self.assertEqual(metric_2.dataset_id, metric_ref.id)
        self.assertIsNone(metric_2.provenance)

        # Put with provenance.
        prov = DatasetProvenance(quantum_id=uuid.uuid4())
        prov.add_input(metric_ref)
        prov.add_extra_provenance(metric_ref.id, {"answer": 42})
        metric_ref2 = butler.put(metric, datasetType, visit=423, instrument="DummyCamComp", provenance=prov)
        metric_3 = butler.get(metric_ref2)
        self.assertEqual(metric_3.provenance, prov)

        # Check that we can extract provenance from dict form.
        prov_dict = prov.to_flat_dict(metric_ref2)
        prov_from_prov, ref_from_prov = DatasetProvenance.from_flat_dict(prov_dict, butler)
        self.assertEqual(ref_from_prov, metric_ref2)
        # Direct __eq__ of the provenance does not work because one side
        # includes dimension records.
        self.assertEqual({ref.id for ref in prov_from_prov.inputs}, {ref.id for ref in prov.inputs})
        self.assertEqual(prov_from_prov.quantum_id, prov.quantum_id)
        self.assertEqual(prov_from_prov.extras, prov.extras)

        # Force a bad ID into the dict.
        prov_dict["id"] = uuid.uuid4()
        with self.assertRaises(ValueError):
            DatasetProvenance.from_flat_dict(prov_dict, butler)
        del prov_dict["id"]
        prov_dict["input 0 id"] = uuid.uuid4()
        with self.assertRaises(ValueError):
            DatasetProvenance.from_flat_dict(prov_dict, butler)

        # Check that simple types can be reconstructed with non-standard
        # separators.
        prov_dict = prov.to_flat_dict(metric_ref2, prefix="XYZ", sep="😎", simple_types=True)
        prov_from_prov, ref_from_prov = DatasetProvenance.from_flat_dict(prov_dict, butler)
        self.assertEqual(ref_from_prov, metric_ref2)
        self.assertEqual({ref.id for ref in prov_from_prov.inputs}, {ref.id for ref in prov.inputs})

        with self.assertRaises(ValueError):
            DatasetProvenance.from_flat_dict({"unknown": 42}, butler)

    def test_specialized_file_datasets_functions(self):
        """Test a workflow used in Prompt Processing where we export datasets
        from one repository and write them in-place to the datastore of
        another, without immediately inserting registry entries for the
        datasets.
        """
        repo = MetricTestRepo.create_from_butler(
            self.create_empty_butler(writeable=True),
            self.tmpConfigFile,
            "StructuredCompositeReadCompNoDisassembly",
        )
        source_butler = repo.butler

        # Test writing outputs to a FileDatastore.
        with tempfile.TemporaryDirectory() as tempdir:
            target_repo_config = make_repo_for_test(tempdir)
            refs = [repo.ref1, repo.ref2]
            datasets = transfer_datasets_to_datastore(source_butler, ButlerConfig(target_repo_config), refs)
            self.assertEqual(len(datasets), 2)
            self.assertEqual({ref.id for ref in refs}, {dataset.refs[0].id for dataset in datasets})
            for dataset in datasets:
                path = ResourcePath(dataset.path, forceAbsolute=False)
                # Paths should be relative paths to the target datastore.
                self.assertFalse(path.isabs())
                # Files should have been copied into the target datastore
                self.assertTrue(ResourcePath(tempdir).join(path).exists())

            # Make sure the target Butler can ingest the datasets.
            target_butler = Butler(target_repo_config, writeable=True)
            self.enterContext(target_butler)
            target_butler.transfer_dimension_records_from(source_butler, refs)
            target_butler.ingest(*datasets, transfer=None)
            self.assertIsNotNone(target_butler.get(repo.ref1))
            self.assertIsNotNone(target_butler.get(repo.ref2))

            # Giving an empty list of files is a no-op.
            no_datasets = transfer_datasets_to_datastore(source_butler, ButlerConfig(target_repo_config), [])
            self.assertEqual(len(no_datasets), 0)

        # Test writing outputs to a ChainedDatastore.
        with tempfile.TemporaryDirectory() as tempdir:
            # Set up a second dataset type, so we can split the files across
            # multiple datastore roots.
            dt1 = repo.datasetType
            dt2 = DatasetType("other", dt1.dimensions, dt1.storageClass)
            source_butler.registry.registerDatasetType(dt2)
            other_ref = repo.addDataset(repo.ref1.dataId, datasetType=dt2)
            config = Config.fromString(
                f"""
            datastore:
                cls: lsst.daf.butler.datastores.chainedDatastore.ChainedDatastore
                datastore_constraints:
                  - constraints:
                      accept:
                        - {dt1.name}
                  - constraints:
                      accept:
                        - {dt2.name}
                datastores:
                  - datastore:
                      cls: lsst.daf.butler.datastores.fileDatastore.FileDatastore
                      root: <butlerRoot>/FileDatastore_0
                  - datastore:
                      cls: lsst.daf.butler.datastores.fileDatastore.FileDatastore
                      root: <butlerRoot>/FileDatastore_1
            """
            )
            target_repo_config = make_repo_for_test(tempdir, config)
            refs = [repo.ref1, repo.ref2, other_ref]
            datasets = transfer_datasets_to_datastore(source_butler, ButlerConfig(target_repo_config), refs)
            self.assertEqual(len(datasets), 3)
            self.assertEqual({ref.id for ref in refs}, {dataset.refs[0].id for dataset in datasets})
            for dataset in datasets:
                path = ResourcePath(dataset.path, forceAbsolute=False)
                # Paths should be relative paths to the target datastore.
                self.assertFalse(path.isabs())
                # Files should have been split up between the two datastores
                # in the chain.
                datastore_root = ResourcePath(tempdir)
                if dataset.refs[0].datasetType.name == dt1.name:
                    datastore_root = datastore_root.join("FileDatastore_0")
                else:
                    datastore_root = datastore_root.join("FileDatastore_1")
                self.assertTrue(datastore_root.join(path).exists())

            # Make sure the target Butler can ingest the datasets.
            target_butler = Butler(target_repo_config, writeable=True)
            self.enterContext(target_butler)
            target_butler.transfer_dimension_records_from(source_butler, refs)
            target_butler.ingest(*datasets, transfer=None)
            self.assertIsNotNone(target_butler.get(repo.ref1))
            self.assertIsNotNone(target_butler.get(repo.ref2))
            self.assertIsNotNone(target_butler.get(other_ref))

    def test_temporary_for_ingest(self) -> None:
        """Test the `lsst.daf.butler._rubin.ingest_from_temporary` module."""
        with self.create_empty_butler("example_run") as butler:
            dataset_type = DatasetType("example", butler.dimensions.empty, "StructuredDataDict")
            butler.registry.registerDatasetType(dataset_type)
            ref = DatasetRef(dataset_type, DataCoordinate.make_empty(butler.dimensions), "example_run")
            with TemporaryForIngest(butler, ref) as temporary:
                temporary.path.write(b"three: 3")
                found = TemporaryForIngest.find_orphaned_temporaries_by_ref(ref, butler)
                self.assertEqual(found, [temporary.path])
                self.assertIn(".tmp", temporary.ospath)
                temporary.ingest()
            loaded = butler.get(ref)
            self.assertEqual(loaded, {"three": 3})


class PostgresPosixDatastoreButlerTestCase(FileDatastoreButlerTests, unittest.TestCase):
    """PosixDatastore specialization of a butler using Postgres"""

    configFile = os.path.join(TESTDIR, "config/basic/butler.yaml")
    fullConfigKey = ".datastore.formatters"
    validationCanFail = True
    datastoreStr = ["/tmp"]
    datastoreName = [f"FileDatastore@{BUTLER_ROOT_TAG}"]
    registryStr = "PostgreSQL@test"

    @classmethod
    def setUpClass(cls) -> None:
        cls.postgresql = cls.enterClassContext(setup_postgres_test_db())
        super().setUpClass()

    def setUp(self) -> None:
        # Need to add a registry section to the config.
        self._temp_config = False
        config = Config(self.configFile)
        self.postgresql.patch_butler_config(config)
        with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as fh:
            config.dump(fh)
            self.configFile = fh.name
            self._temp_config = True
        super().setUp()

    def tearDown(self) -> None:
        if self._temp_config and os.path.exists(self.configFile):
            os.remove(self.configFile)
        super().tearDown()

    def testMakeRepo(self) -> None:
        # The base class test assumes that it's using sqlite and assumes
        # the config file is acceptable to sqlite.
        raise unittest.SkipTest("Postgres config is not compatible with this test.")


class ClonedPostgresPosixDatastoreButlerTestCase(PostgresPosixDatastoreButlerTestCase, unittest.TestCase):
    """Test that Butler with a Postgres registry still works after cloning."""

    def create_butler(
        self,
        run: str,
        storageClass: StorageClass | str,
        datasetTypeName: str,
        metrics: ButlerMetrics | None = None,
    ) -> tuple[DirectButler, DatasetType]:
        butler, datasetType = super().create_butler(run, storageClass, datasetTypeName, metrics=metrics)
        return butler.clone(run=run, metrics=metrics), datasetType


class InMemoryDatastoreButlerTestCase(ButlerTests, unittest.TestCase):
    """InMemoryDatastore specialization of a butler"""

    configFile = os.path.join(TESTDIR, "config/basic/butler-inmemory.yaml")
    fullConfigKey = None
    useTempRoot = False
    validationCanFail = False
    datastoreStr = ["datastore='InMemory"]
    datastoreName = ["InMemoryDatastore@"]
    registryStr = "/gen3.sqlite3"

    def testIngest(self) -> None:
        pass

    def test_transfer_from_direct_zip(self) -> None:
        pass

    def test_ingest_zip(self) -> None:
        pass


class ClonedSqliteButlerTestCase(InMemoryDatastoreButlerTestCase, unittest.TestCase):
    """Test that a Butler with a Sqlite registry still works after cloning."""

    def create_butler(
        self,
        run: str,
        storageClass: StorageClass | str,
        datasetTypeName: str,
        metrics: ButlerMetrics | None = None,
    ) -> tuple[DirectButler, DatasetType]:
        butler, datasetType = super().create_butler(run, storageClass, datasetTypeName, metrics=metrics)
        return butler.clone(run=run), datasetType


class ChainedDatastoreButlerTestCase(FileDatastoreButlerTests, unittest.TestCase):
    """PosixDatastore specialization"""

    configFile = os.path.join(TESTDIR, "config/basic/butler-chained.yaml")
    fullConfigKey = ".datastore.datastores.1.formatters"
    validationCanFail = True
    datastoreStr = ["datastore='InMemory", "/FileDatastore_1/,", "/FileDatastore_2/'"]
    datastoreName = [
        "InMemoryDatastore@",
        f"FileDatastore@{BUTLER_ROOT_TAG}/FileDatastore_1",
        "SecondDatastore",
    ]
    registryStr = "/gen3.sqlite3"

    def testPruneDatasets(self) -> None:
        # This test relies on manipulating files out-of-band, which is
        # impossible for this configuration because of the InMemoryDatastore in
        # the ChainedDatastore.
        pass

    def testComponentFromOverriddenStorageClassWarns(self) -> None:
        # The InMemoryDatastore in the ChainedDatastore satisfies the get, so
        # the FileDatastore warning about having to read the whole dataset to
        # extract the component is never issued.
        pass


class ButlerExplicitRootTestCase(PosixDatastoreButlerTestCase):
    """Test that a yaml file in one location can refer to a root in another."""

    datastoreStr = ["dir1"]
    # Disable the makeRepo test since we are deliberately not using
    # butler.yaml as the config name.
    fullConfigKey = None

    def setUp(self) -> None:
        self.root = makeTestTempDir(TESTDIR)

        # Make a new repository in one place
        self.dir1 = os.path.join(self.root, "dir1")
        make_repo_for_test(self.dir1, config=Config(self.configFile))

        # Move the yaml file to a different place and add a "root"
        self.dir2 = os.path.join(self.root, "dir2")
        os.makedirs(self.dir2, exist_ok=True)
        configFile1 = os.path.join(self.dir1, "butler.yaml")
        config = Config(configFile1)
        config["root"] = self.dir1
        configFile2 = os.path.join(self.dir2, "butler2.yaml")
        config.dumpToUri(configFile2)
        os.remove(configFile1)
        self.tmpConfigFile = configFile2

    def testFileLocations(self) -> None:
        self.assertNotEqual(self.dir1, self.dir2)
        self.assertTrue(os.path.exists(os.path.join(self.dir2, "butler2.yaml")))
        self.assertFalse(os.path.exists(os.path.join(self.dir1, "butler.yaml")))
        self.assertTrue(os.path.exists(os.path.join(self.dir1, "gen3.sqlite3")))


class ButlerMakeRepoOutfileTestCase(ButlerPutGetTests, unittest.TestCase):
    """Test that a config file created by makeRepo outside of repo works."""

    configFile = os.path.join(TESTDIR, "config/basic/butler.yaml")

    def setUp(self) -> None:
        self.root = makeTestTempDir(TESTDIR)
        self.root2 = makeTestTempDir(TESTDIR)

        self.tmpConfigFile = os.path.join(self.root2, "different.yaml")
        make_repo_for_test(self.root, config=Config(self.configFile), outfile=self.tmpConfigFile)

    def tearDown(self) -> None:
        if os.path.exists(self.root2):
            shutil.rmtree(self.root2, ignore_errors=True)
        super().tearDown()

    def testConfigExistence(self) -> None:
        c = Config(self.tmpConfigFile)
        uri_config = ResourcePath(c["root"])
        uri_expected = ResourcePath(self.root, forceDirectory=True)
        self.assertEqual(uri_config.geturl(), uri_expected.geturl())
        self.assertNotIn(":", uri_config.path, "Check for URI concatenated with normal path")

    def testPutGet(self) -> None:
        storageClass = self.storageClassFactory.getStorageClass("StructuredDataNoComponents")
        self.runPutGetTest(storageClass, "test_metric")


class ButlerMakeRepoOutfileDirTestCase(ButlerMakeRepoOutfileTestCase):
    """Test that a config file created by makeRepo outside of repo works."""

    configFile = os.path.join(TESTDIR, "config/basic/butler.yaml")

    def setUp(self) -> None:
        self.root = makeTestTempDir(TESTDIR)
        self.root2 = makeTestTempDir(TESTDIR)

        self.tmpConfigFile = self.root2
        make_repo_for_test(self.root, config=Config(self.configFile), outfile=self.tmpConfigFile)

    def testConfigExistence(self) -> None:
        # Append the yaml file else Config constructor does not know the file
        # type.
        self.tmpConfigFile = os.path.join(self.tmpConfigFile, "butler.yaml")
        super().testConfigExistence()


class ButlerMakeRepoOutfileUriTestCase(ButlerMakeRepoOutfileTestCase):
    """Test that a config file created by makeRepo outside of repo works."""

    configFile = os.path.join(TESTDIR, "config/basic/butler.yaml")

    def setUp(self) -> None:
        self.root = makeTestTempDir(TESTDIR)
        self.root2 = makeTestTempDir(TESTDIR)

        self.tmpConfigFile = ResourcePath(os.path.join(self.root2, "something.yaml")).geturl()
        make_repo_for_test(self.root, config=Config(self.configFile), outfile=self.tmpConfigFile)


class RemoteTestDatastoreButlerTestCase(FileDatastoreButlerTests, unittest.TestCase):
    """Specialization of a butler using a datastore root that reports itself
    as not local; a remote file datastore + a local SqlRegistry.
    """

    configFile = os.path.join(TESTDIR, "config/basic/butler-remotetest-store.yaml")
    fullConfigKey = None
    validationCanFail = True

    registryStr = "/gen3.sqlite3"
    """Expected format of the Registry string."""

    def setUp(self) -> None:
        config = Config(self.configFile)

        self.root = makeTestTempDir(TESTDIR)
        # The space in the directory name is deliberate. It ensures the URI
        # has to be percent-encoded correctly on the way in and decoded on
        # the way out.
        root_path = os.path.join(self.root, "butler root")
        os.makedirs(root_path)
        rooturi = make_remote_test_uri(root_path)
        config.update({"datastore": {"datastore": {"root": str(rooturi)}}})

        # The registry database has to live on a real local file system.
        self.reg_dir = makeTestTempDir(TESTDIR)
        config["registry", "db"] = f"sqlite:///{self.reg_dir}/gen3.sqlite3"

        self.datastoreStr = [f"datastore='{rooturi}'"]
        self.datastoreName = [f"FileDatastore@{rooturi}"]
        make_repo_for_test(rooturi, config=config, forceConfigRoot=False)
        self.tmpConfigFile = str(rooturi.join("butler.yaml", forceDirectory=False))

    def tearDown(self) -> None:
        removeTestTempDir(self.reg_dir)
        # The base class removes self.root, which contains the datastore.
        super().tearDown()


class DatastoreTransfers(TestCaseMixin):
    """Base test setup for data transfers between butlers.  The concrete tests
    for specific configurations are in other classes, below.
    """

    storageClassFactory: StorageClassFactory

    @classmethod
    def setUpClass(cls) -> None:
        cls.storageClassFactory = StorageClassFactory()

    def setUp(self) -> None:
        self.root = makeTestTempDir(TESTDIR)
        self.config = Config(self.configFile)

        # Some tests cause convertors to be replaced so ensure
        # the storage class factory is reset each time.
        self.storageClassFactory.reset()
        self.storageClassFactory.addFromConfig(self.configFile)

    def tearDown(self) -> None:
        removeTestTempDir(self.root)

    def create_butler(self, manager: str | None, label: str, config_file: str | None = None) -> Butler:
        if manager is None:
            manager = (
                "lsst.daf.butler.registry.datasets.byDimensions.ByDimensionsDatasetRecordStorageManagerUUID"
            )
        config = Config(config_file if config_file is not None else self.configFile)
        config["registry", "managers", "datasets"] = manager
        butler = Butler.from_config(
            make_repo_for_test(f"{self.root}/butler{label}", config=config), writeable=True
        )
        self.enterContext(butler)
        return butler

    def assertButlerTransfers(
        self,
        purge: bool = False,
        storageClassName: str = "StructuredData",
        storageClassNameTarget: str | None = None,
    ) -> None:
        """Test that a run can be transferred to another butler."""
        storageClass = self.storageClassFactory.getStorageClass(storageClassName)
        if storageClassNameTarget is not None:
            storageClassTarget = self.storageClassFactory.getStorageClass(storageClassNameTarget)
        else:
            storageClassTarget = storageClass

        datasetTypeName = "random_data"

        # Test will create 3 collections and we will want to transfer
        # two of those three.
        runs = ["run1", "run2", "other"]

        # Also want to use two different dataset types to ensure that
        # grouping works.
        datasetTypeNames = ["random_data", "random_data_2"]

        # Create the run collections in the source butler.
        for run in runs:
            self.source_butler.collections.register(run)

        # Create dimensions in source butler.
        n_exposures = 30
        self.source_butler.registry.insertDimensionData("instrument", {"name": "DummyCamComp"})
        self.source_butler.registry.insertDimensionData(
            "physical_filter", {"instrument": "DummyCamComp", "name": "d-r", "band": "R"}
        )
        self.source_butler.registry.insertDimensionData(
            "detector", {"instrument": "DummyCamComp", "id": 1, "full_name": "det1"}
        )
        self.source_butler.registry.insertDimensionData(
            "day_obs",
            {
                "instrument": "DummyCamComp",
                "id": 20250101,
            },
        )

        for i in range(n_exposures):
            self.source_butler.registry.insertDimensionData(
                "group", {"instrument": "DummyCamComp", "name": f"group{i}"}
            )
            self.source_butler.registry.insertDimensionData(
                "exposure",
                {
                    "instrument": "DummyCamComp",
                    "id": i,
                    "obs_id": f"exp{i}",
                    "physical_filter": "d-r",
                    "group": f"group{i}",
                    "day_obs": 20250101,
                },
            )

        # Create dataset types in the source butler.
        dimensions = self.source_butler.dimensions.conform(["instrument", "exposure"])
        for datasetTypeName in datasetTypeNames:
            datasetType = DatasetType(datasetTypeName, dimensions, storageClass)
            self.source_butler.registry.registerDatasetType(datasetType)

        # Write a dataset to an unrelated run -- this will ensure that
        # we are rewriting integer dataset ids in the target if necessary.
        # Will not be relevant for UUID.
        run = "distraction"
        butler = Butler.from_config(butler=self.source_butler, run=run)
        self.enterContext(butler)
        butler.put(
            makeExampleMetrics(),
            datasetTypeName,
            exposure=1,
            instrument="DummyCamComp",
            physical_filter="d-r",
        )

        # Write some example metrics to the source
        butler = Butler.from_config(butler=self.source_butler)
        self.enterContext(butler)

        # Set of DatasetRefs that should be in the list of refs to transfer
        # but which will not be transferred.
        deleted: set[DatasetRef] = set()

        n_expected = 20  # Number of datasets expected to be transferred
        source_refs = []
        for i in range(n_exposures):
            # Put a third of datasets into each collection, only retain
            # two thirds.
            index = i % 3
            run = runs[index]
            datasetTypeName = datasetTypeNames[i % 2]

            metric = MetricsExample(
                summary={"counter": i}, output={"text": "metric"}, data=[2 * x for x in range(i)]
            )
            dataId = {"exposure": i, "instrument": "DummyCamComp", "physical_filter": "d-r"}
            ref = butler.put(metric, datasetTypeName, dataId=dataId, run=run)

            # Remove the datastore record using low-level API, but only
            # for a specific index.
            if purge and index == 1:
                # For one of these delete the file as well.
                # This allows the "missing" code to filter the
                # file out.
                # Access the individual datastores.
                datastores = []
                if hasattr(butler._datastore, "datastores"):
                    datastores.extend(butler._datastore.datastores)
                else:
                    datastores.append(butler._datastore)

                if not deleted:
                    # For a chained datastore we need to remove
                    # files in each chain.
                    for datastore in datastores:
                        # The file might not be known to the datastore
                        # if constraints are used.
                        try:
                            primary, uris = datastore.getURIs(ref)
                        except FileNotFoundError:
                            continue
                        if primary and primary.scheme != "mem":
                            primary.remove()
                        for uri in uris.values():
                            if uri.scheme != "mem":
                                uri.remove()
                    n_expected -= 1
                    deleted.add(ref)

                # Remove the datastore record.
                for datastore in datastores:
                    if hasattr(datastore, "removeStoredItemInfo"):
                        datastore.removeStoredItemInfo(ref)

            if index < 2:
                source_refs.append(ref)
            if ref not in deleted:
                new_metric = butler.get(ref)
                self.assertEqual(new_metric, metric)

        # Create some bad dataset types to ensure we check for inconsistent
        # definitions.
        badStorageClass = self.storageClassFactory.getStorageClass("StructuredDataList")
        for datasetTypeName in datasetTypeNames:
            datasetType = DatasetType(datasetTypeName, dimensions, badStorageClass)
            self.target_butler.registry.registerDatasetType(datasetType)
        with self.assertRaises(ConflictingDefinitionError) as cm:
            self.target_butler.transfer_from(self.source_butler, source_refs)
        self.assertIn("dataset type differs", str(cm.exception))

        # And remove the bad definitions.
        for datasetTypeName in datasetTypeNames:
            self.target_butler.registry.removeDatasetType(datasetTypeName)

        # Transfer without creating dataset types should fail.
        with self.assertRaises(KeyError):
            self.target_butler.transfer_from(self.source_butler, source_refs)

        # Transfer without creating dimensions should fail.
        with self.assertRaises(ConflictingDefinitionError) as cm:
            self.target_butler.transfer_from(self.source_butler, source_refs, register_dataset_types=True)
        self.assertIn("dimension", str(cm.exception))

        # The dry run test requires dataset types to exist. If we have
        # been given distinct storage classes for the target we have
        # to redefine at least one of the dataset types in the target butler.
        if storageClass != storageClassTarget:
            self.target_butler.registry.removeDatasetType(datasetTypeNames[0])
            datasetType = DatasetType(datasetTypeNames[0], dimensions, storageClassTarget)
            self.target_butler.registry.registerDatasetType(datasetType)

        # The failed transfer above leaves registry in an inconsistent
        # state because the run is created but then rolled back without
        # the collection cache being cleared. For now force a refresh.
        # Can remove with DM-35498.
        self.target_butler.registry.refresh()

        # Do a dry run -- this should not have any effect on the target butler.
        self.target_butler.transfer_from(self.source_butler, source_refs, dry_run=True)

        # Transfer the records for one ref to test the alternative API.
        with self.assertLogs(logger="lsst", level=logging.DEBUG) as log_cm:
            self.target_butler.transfer_dimension_records_from(self.source_butler, [source_refs[0]])
        self.assertIn("number of records transferred: 1", ";".join(log_cm.output))

        # Now transfer them to the second butler, including dimensions.
        with self.assertLogs(logger="lsst", level=logging.DEBUG) as log_cm:
            transferred = self.target_butler.transfer_from(
                self.source_butler,
                source_refs,
                register_dataset_types=True,
                transfer_dimensions=True,
            )
        self.assertEqual(len(transferred), n_expected)
        log_output = ";".join(log_cm.output)

        # A ChainedDatastore will use the in-memory datastore for mexists
        # so we can not rely on the mexists log message.
        self.assertIn("Number of datastore records found in source", log_output)
        self.assertIn("Creating output run", log_output)

        # Do the transfer twice to ensure that it will do nothing extra.
        # Only do this if purge=True because it does not work for int
        # dataset_id.
        if purge:
            # This should not need to register dataset types.
            transferred = self.target_butler.transfer_from(self.source_butler, source_refs)
            self.assertEqual(len(transferred), n_expected)

            with self.assertRaises((TypeError, AttributeError)):
                self.target_butler._datastore.transfer_from(self.source_butler, source_refs)  # type: ignore

            with self.assertRaises(ValueError):
                self.target_butler._datastore.transfer_from(
                    self.source_butler._datastore, source_refs, transfer="split"
                )

        # Now try to get the same refs from the new butler.
        for ref in source_refs:
            if ref not in deleted:
                new_metric = self.target_butler.get(ref)
                old_metric = self.source_butler.get(ref)
                self.assertEqual(new_metric, old_metric)

                # Try again without implicit storage class conversion
                # triggered by using the source ref. This will do conversion
                # since the formatter will be returning the source python type.
                target_ref = self.target_butler.get_dataset(ref.id)
                if target_ref.datasetType.storageClass != ref.datasetType.storageClass:
                    new_metric = self.target_butler.get(target_ref)
                    self.assertNotEqual(type(new_metric), type(old_metric))

                    # Remove the dataset from the target and put it again
                    # as if it was the right type all along for this butler.
                    self.target_butler.pruneDatasets(
                        [target_ref], unstore=True, purge=True, disassociate=True
                    )
                    self.target_butler.put(new_metric, target_ref)
                    new_new_metric = self.target_butler.get(target_ref)
                    new_old_metric = self.target_butler.get(
                        target_ref, storageClass=ref.datasetType.storageClass
                    )
                    self.assertEqual(new_new_metric, new_metric)
                    self.assertEqual(new_old_metric, old_metric)

        # Now prune run2 collection and create instead a CHAINED collection.
        # This should block the transfer.
        self.target_butler.removeRuns(["run2"])
        self.target_butler.collections.register("run2", CollectionType.CHAINED)
        with self.assertRaises(CollectionTypeError):
            # Re-importing the run1 datasets can be problematic if they
            # use integer IDs so filter those out.
            to_transfer = [ref for ref in source_refs if ref.run == "run2"]
            self.target_butler.transfer_from(self.source_butler, to_transfer)


class PosixDatastoreTransfers(DatastoreTransfers, unittest.TestCase):
    """Test data transfers between butlers.

    Test for different managers. UUID to UUID and integer to integer are
    tested. UUID to integer is not supported since we do not currently
    want to allow that.  Integer to UUID is supported with the caveat
    that UUID4 will be generated and this will be incorrect for raw
    dataset types. The test ignores that.
    """

    configFile = os.path.join(TESTDIR, "config/basic/butler.yaml")

    def create_butlers(
        self, manager1: str | None = None, manager2: str | None = None, source_config: str | None = None
    ) -> None:
        self.source_butler = self.create_butler(manager1, "1", config_file=source_config)
        self.target_butler = self.create_butler(manager2, "2")

    def testTransferUuidToUuid(self) -> None:
        self.create_butlers()
        self.assertButlerTransfers()

    def testTransferFromChainedUuidToUuid(self) -> None:
        """Force the source butler to be a ChainedDatastore."""
        self.create_butlers(source_config=os.path.join(TESTDIR, "config/basic/butler-chained.yaml"))
        self.assertButlerTransfers()

    def testTransferFromIncompatibleUuidToUuid(self) -> None:
        """Force the source butler to be a incompatible datastore."""
        self.create_butlers(source_config=os.path.join(TESTDIR, "config/basic/butler-inmemory.yaml"))
        with self.assertRaises(NotImplementedError):
            self.assertButlerTransfers()

    def testTransferFromIncompatibleChainUuidToUuid(self) -> None:
        """Force the source butler to be a incompatible datastore."""
        self.create_butlers(source_config=os.path.join(TESTDIR, "config/basic/butler-inmemory-chain.yaml"))
        with self.assertRaises(TypeError):
            self.assertButlerTransfers()

    def testTransferFromFileUuidToUuid(self) -> None:
        """Force the source butler to be a FileDatastore."""
        self.create_butlers(source_config=os.path.join(TESTDIR, "config/basic/butler.yaml"))
        self.assertButlerTransfers()

    def testTransferMissing(self) -> None:
        """Test transfers where datastore records are missing.

        This is how execution butler works.
        """
        self.create_butlers()

        # Configure the source butler to allow trust.
        self.source_butler._datastore._set_trust_mode(True)

        self.assertButlerTransfers(purge=True)

    def testTransferMissingDisassembly(self) -> None:
        """Test transfers where datastore records are missing.

        This is how execution butler works.
        """
        self.create_butlers()

        # Configure the source butler to allow trust.
        self.source_butler._datastore._set_trust_mode(True)

        # Test disassembly.
        self.assertButlerTransfers(purge=True, storageClassName="StructuredComposite")

    def testTransferDifferingStorageClasses(self) -> None:
        """Test transfers when the source butler dataset type has a different
        but compatible storage class.
        """
        self.create_butlers()

        self.assertButlerTransfers(storageClassNameTarget="MetricsConversion")

    def testTransferDifferingStorageClassesDisassembly(self) -> None:
        """Test transfers when the source butler dataset type has a different
        but compatible storage class and where the source butler has
        disassembled.
        """
        self.create_butlers()

        self.assertButlerTransfers(
            storageClassName="StructuredComposite", storageClassNameTarget="MetricsConversion"
        )

    def testUnsafeDirectTransfer(self) -> None:
        """Test that transfer='unsafe_direct' records the absolute URI of
        source files in the target datastore.
        """
        self.create_butlers()
        dataset_type = DatasetType("dt", [], "int", universe=self.source_butler.dimensions)
        self.source_butler.registry.registerDatasetType(dataset_type)
        self.source_butler.collections.register("run")
        ref = self.source_butler.put(123, "dt", [], run="run")
        self.target_butler.transfer_from(
            self.source_butler, [ref], transfer="unsafe_direct", register_dataset_types=True
        )
        self.assertEqual(self.target_butler.get(ref), 123)
        self.assertEqual(self.source_butler.getURI(ref), self.target_butler.getURI(ref))

    def testSharedArtifacts(self) -> None:
        """Test transfer and export of datasets that share an artifact."""
        self.create_butlers()
        source, target = self.source_butler, self.target_butler
        visits = (1, 2, 3)
        shared = {"instrument": "Cam", "physical_filter": "r1", "day_obs": 20260101}
        source.registry.insertDimensionData("instrument", {"name": "Cam"})
        source.registry.insertDimensionData(
            "physical_filter", {"instrument": "Cam", "name": "r1", "band": "r"}
        )
        source.registry.insertDimensionData("day_obs", {"instrument": "Cam", "id": 20260101})
        source.registry.insertDimensionData("visit", *[dict(shared, id=i, name=str(i)) for i in visits])
        dataset_type = DatasetType(
            "shared", ["instrument", "visit"], "StructuredDataDictYaml", universe=source.dimensions
        )
        source.registry.registerDatasetType(dataset_type)
        data_ids = [source.registry.expandDataId(instrument="Cam", visit=i) for i in visits]
        for ingest, transfer in itertools.product(("copy", "direct", "zip", "direct zip"), ("copy", "auto")):
            run = f"{ingest}/{transfer}".replace(" ", "_")
            source.collections.register(run)
            with self.subTest(run=run), safeTestTempDir(TESTDIR) as root:
                if "zip" in ingest:
                    refs = [source.put({"id": i}, dataset_type, data_ids[i - 1], run=run) for i in visits]
                    zip_file = source.retrieve_artifacts_zip(refs, root)
                    source.pruneDatasets(refs, purge=True, unstore=True)
                    source.ingest_zip(zip_file, transfer="direct" if ingest == "direct zip" else "copy")
                    expected = [{"id": i} for i in visits]
                else:
                    path = ResourcePath(root, forceDirectory=True).join("shared.yaml")
                    path.write(b"id: 0")
                    refs = [DatasetRef(dataset_type, data_id, run=run) for data_id in data_ids]
                    source.ingest(FileDataset(path, refs), transfer=ingest)
                    expected = [{"id": 0}] * len(refs)

                target.transfer_from(
                    source, refs, transfer=transfer, register_dataset_types=True, transfer_dimensions=True
                )
                self.assertEqual([target.get(ref) for ref in refs], expected)
                self.assertEqual(len({target.getURI(ref).replace(fragment="") for ref in refs}), 1)

                if "zip" in ingest:
                    # An import could not find the members.
                    with (
                        self.assertRaisesRegex(NotImplementedError, "zip file"),
                        source.export(directory=root, format="yaml", transfer="copy") as export,
                    ):
                        export.saveDatasets(refs)
                    with source.export(directory=root, format="yaml", transfer="direct") as export:
                        export.saveDatasets(refs)
                else:
                    with source.export(directory=root, format="yaml", transfer="copy") as export:
                        export.saveDatasets(refs)

    def testAbsoluteURITransferDirect(self) -> None:
        """Test transfer using an absolute URI."""
        self._absolute_transfer("auto")

    def testAbsoluteURITransferUnsafeDirect(self) -> None:
        """Test transfer using an absolute URI."""
        self._absolute_transfer("unsafe_direct")

    def testAbsoluteURITransferCopy(self) -> None:
        """Test transfer using an absolute URI."""
        self._absolute_transfer("copy")

    def _absolute_transfer(self, transfer: str) -> None:
        self.create_butlers()

        storageClassName = "StructuredData"
        storageClass = self.storageClassFactory.getStorageClass(storageClassName)
        datasetTypeName = "random_data"
        run = "run1"
        self.source_butler.collections.register(run)

        dimensions = self.source_butler.dimensions.conform(())
        datasetType = DatasetType(datasetTypeName, dimensions, storageClass)
        self.source_butler.registry.registerDatasetType(datasetType)

        metrics = makeExampleMetrics()
        # Ingest from a URI that reports itself as not local, so that the test
        # distinguishes "the absolute URI was preserved" from "a local path
        # happened to work".
        source_dir = os.path.join(self.root, "source data")
        os.makedirs(source_dir)
        with ResourcePath.temporary_uri(prefix=make_remote_test_uri(source_dir), suffix=".json") as temp:
            self.assertFalse(temp.isLocal)
            dataId = DataCoordinate.make_empty(self.source_butler.dimensions)
            source_refs = [DatasetRef(datasetType, dataId, run=run)]
            temp.write(json.dumps(metrics.exportAsDict()).encode())
            dataset = FileDataset(path=temp, refs=source_refs)
            self.source_butler.ingest(dataset, transfer="direct")

            self.target_butler.transfer_from(
                self.source_butler, dataset.refs, register_dataset_types=True, transfer=transfer
            )

            uri = self.target_butler.getURI(dataset.refs[0])
            if transfer == "auto" or transfer == "unsafe_direct":
                self.assertEqual(uri, temp)
            else:
                self.assertNotEqual(uri, temp)

    def test_shared_dimension_group(self):
        """Test internal logic that divides dataset types by dimension group
        when doing registry updates.
        """
        self.create_butlers()
        self.source_butler.import_(filename=_get_test_data_path("base.yaml"), without_datastore=True)
        self.source_butler.import_(filename=_get_test_data_path("datasets.yaml"), without_datastore=True)

        source_butler = self.source_butler
        target_butler = self.target_butler

        # Create a dataset type with the same dimensions as the 'bias' dataset
        # type from base.yaml
        dataset_type = DatasetType(
            "test_type", ["instrument", "detector"], "int", universe=source_butler.dimensions
        )
        source_butler.registry.registerDatasetType(dataset_type)
        # This has the same data ID as one of the bias datasets in
        # datasets.yaml.
        test_ref = source_butler.registry.insertDatasets(
            "test_type", [{"instrument": "Cam1", "detector": 2}], run="imported_g"
        )[0]

        biases = source_butler.query_datasets("bias", ["imported_g", "imported_r"])
        flats = source_butler.query_datasets("flat", ["imported_g", "imported_r"])
        refs = [test_ref, *biases, *flats]

        # Test setup will be even more convoluted if we want the datastore to
        # actually transfer files.  For testing the dimension group behavior,
        # we really only care about the registry.
        with unittest.mock.patch.object(target_butler._datastore, "transfer_from") as mock:
            mock.return_value = (set(refs), set())
            target_butler.transfer_from(
                source_butler,
                refs,
                transfer=None,
                register_dataset_types=True,
                skip_missing=False,
                transfer_dimensions=True,
            )

        transferred_test_ref = target_butler.find_dataset(
            "test_type", {"instrument": "Cam1", "detector": 2}, collections="imported_g"
        )
        self.assertEqual(transferred_test_ref.id, test_ref.id)

        transferred_bias = target_butler.find_dataset(
            "bias", {"instrument": "Cam1", "detector": 2}, collections="imported_g"
        )
        self.assertEqual(transferred_bias.id, uuid.UUID("51352db4-a47a-447c-b12d-a50b206b17cd"))

        transferred_flat = target_butler.find_dataset(
            "flat",
            {"instrument": "Cam1", "detector": 2, "physical_filter": "Cam1-R1", "band": "r"},
            collections="imported_r",
        )
        self.assertEqual(transferred_flat.id, uuid.UUID("c1296796-56c5-4acf-9b49-40d920c6f840"))


class ChainedDatastoreTransfers(PosixDatastoreTransfers):
    """Test transfers using a chained datastore."""

    configFile = os.path.join(TESTDIR, "config/basic/butler-chained.yaml")


@unittest.skipIf(not butler_server_is_available, butler_server_import_error)
class ButlerServerDatastoreTransfers(DatastoreTransfers, unittest.TestCase):
    """Test ``transfer_from`` involving Butler server."""

    configFile = os.path.join(TESTDIR, "config/basic/butler.yaml")

    def test_transfers_from_remote_to_direct(self) -> None:
        from lsst.daf.butler.remote_butler._remote_file_transfer_source import (
            mock_file_transfer_uris_for_unit_test,
        )

        self.target_butler = self.create_butler(None, "2")
        with create_test_server(TESTDIR) as server:
            self.source_butler = server.hybrid_butler

            def _remap_transfer_url(path: HttpResourcePath) -> HttpResourcePath:
                # The Butler server returns HTTP URIs with a domain name that
                # is not resolvable because there is no actual HTTP server
                # involved in these tests.  Strip this first layer of
                # indirection, and return the target of the redirect instead.
                response = server.client.get(str(path), follow_redirects=False, headers=path._extra_headers)
                return ResourcePath(str(response.next_request.url))

            with mock_file_transfer_uris_for_unit_test(_remap_transfer_url):
                self.assertButlerTransfers()


class TransferDatasetsInPlace(unittest.TestCase):
    """Test behavior of transfer_datasets_in_place() specialty function used by
    Prompt Publication service.
    """

    def test_file_datastore(self) -> None:
        configFile = os.path.join(TESTDIR, "config/basic/butler.yaml")
        with (
            tempfile.TemporaryDirectory() as datastore_root,
            tempfile.TemporaryDirectory() as other_repo_root,
        ):
            config = Config(configFile)
            config["datastore", "datastore", "name"] = "file_datastore"
            make_repo_for_test(datastore_root, config=config)
            config["datastore", "datastore", "root"] = datastore_root
            make_repo_for_test(other_repo_root, config, forceConfigRoot=False)
            with (
                Butler(datastore_root, writeable=True) as source_butler,
                Butler(other_repo_root, writeable=True) as target_butler,
            ):
                self._test_transfer_datasets_in_place(source_butler, target_butler)

    def test_chained_datastore(self) -> None:
        configFile = os.path.join(TESTDIR, "config/basic/butler-chained-posix.yaml")
        with (
            tempfile.TemporaryDirectory() as datastore_root,
            tempfile.TemporaryDirectory() as other_repo_root,
        ):
            config = Config(configFile)
            config["datastore", "datastore", "datastores", 0, "datastore", "root"] = (
                f"{datastore_root}/butler_test_repository"
            )
            config["datastore", "datastore", "datastores", 1, "datastore", "root"] = (
                f"{datastore_root}/butler_test_repository2"
            )
            make_repo_for_test(datastore_root, config=config, forceConfigRoot=False)
            make_repo_for_test(other_repo_root, config=config, forceConfigRoot=False)
            with (
                Butler(datastore_root, writeable=True) as source_butler,
                Butler(other_repo_root, writeable=True) as target_butler,
            ):
                self._test_transfer_datasets_in_place(source_butler, target_butler)

    def _test_transfer_datasets_in_place(
        self, source_butler: DirectButler, target_butler: DirectButler
    ) -> None:
        metric_repo = MetricTestRepo.create_from_butler(
            source_butler,
            source_butler._config,
        )
        target_butler.transfer_dimension_records_from(source_butler, [metric_repo.ref1, metric_repo.ref2])
        # Verify that the setup was correct and the two repos have
        # independent registries.
        self.assertIsNone(target_butler.get_dataset(metric_repo.ref1.id))
        # Copy one dataset, and make sure we can load it from the
        # target repo.
        self.assertEqual(
            transfer_datasets_in_place(source_butler, target_butler, [metric_repo.ref1]),
            [metric_repo.ref1],
        )
        self.assertEqual(target_butler.get(metric_repo.ref1), source_butler.get(metric_repo.ref1))
        self.assertIsNone(target_butler.get_dataset(metric_repo.ref2.id))
        self.assertEqual(source_butler.getURIs(metric_repo.ref1), target_butler.getURIs(metric_repo.ref1))
        # Trying to copy the same dataset again is a no-op.
        self.assertEqual(
            transfer_datasets_in_place(source_butler, target_butler, [metric_repo.ref1]),
            [],
        )
        self.assertEqual(target_butler.get(metric_repo.ref1), source_butler.get(metric_repo.ref1))
        # A mix of existing and non-existing datasets.
        self.assertEqual(
            transfer_datasets_in_place(source_butler, target_butler, [metric_repo.ref1, metric_repo.ref2]),
            [metric_repo.ref2],
        )
        self.assertEqual(target_butler.get(metric_repo.ref1), source_butler.get(metric_repo.ref1))
        self.assertEqual(target_butler.get(metric_repo.ref2), source_butler.get(metric_repo.ref2))

        # For testing datastore chaining, set up a dataset that is only
        # accepted by one of the datastores.
        source_butler.registry.registerDatasetType(
            DatasetType("rejected_by_first", source_butler.dimensions.conform([]), "int")
        )
        source_butler.registry.registerRun("run")
        ref = source_butler.put(1, "rejected_by_first", dataId={}, run="run")
        self.assertEqual(
            transfer_datasets_in_place(source_butler, target_butler, [ref]),
            [ref],
        )
        self.assertEqual(1, target_butler.get(ref))


class NullDatastoreTestCase(unittest.TestCase):
    """Test that we can fall back to a null datastore."""

    # Need a good config to create the repo.
    configFile = os.path.join(TESTDIR, "config/basic/butler.yaml")
    storageClassFactory: StorageClassFactory

    @classmethod
    def setUpClass(cls) -> None:
        cls.storageClassFactory = StorageClassFactory()
        cls.storageClassFactory.addFromConfig(cls.configFile)

    def setUp(self) -> None:
        """Create a new butler root for each test."""
        self.root = makeTestTempDir(TESTDIR)
        make_repo_for_test(self.root, config=Config(self.configFile))

    def tearDown(self) -> None:
        removeTestTempDir(self.root)

    def test_fallback(self) -> None:
        # Read the butler config and mess with the datastore section.
        config_path = os.path.join(self.root, "butler.yaml")
        bad_config = Config(config_path)
        bad_config["datastore", "cls"] = "lsst.not.a.datastore.Datastore"
        bad_config.dumpToUri(config_path)

        with self.assertRaises(RuntimeError):
            Butler(self.root, without_datastore=False)

        with self.assertRaises(RuntimeError):
            Butler.from_config(self.root, without_datastore=False)

        butler = Butler.from_config(self.root, writeable=True, without_datastore=True)
        self.enterContext(butler)
        self.assertIsInstance(butler._datastore, NullDatastore)

        # Check that registry is working.
        butler.collections.register("MYRUN")
        collections = butler.collections.query("*")
        self.assertIn("MYRUN", set(collections))

        # Create a ref.
        dimensions = butler.dimensions.conform([])
        storageClass = self.storageClassFactory.getStorageClass("StructuredDataDict")
        datasetTypeName = "metric"
        datasetType = DatasetType(datasetTypeName, dimensions, storageClass)
        butler.registry.registerDatasetType(datasetType)
        ref = DatasetRef(datasetType, {}, run="MYRUN")

        # Check that datastore will complain.
        with self.assertRaises(FileNotFoundError):
            butler.get(ref)
        with self.assertRaises(FileNotFoundError):
            butler.getURI(ref)


@unittest.skipIf(not butler_server_is_available, butler_server_import_error)
class ButlerServerTests(FileDatastoreButlerTests):
    """Test RemoteButler and Butler server."""

    configFile = None
    predictionSupported = False
    trustModeSupported = False

    postgres: TemporaryPostgresInstance | None

    def setUp(self):
        self.server_instance = self.enterContext(create_test_server(TESTDIR))

    def tearDown(self):
        pass

    def are_uris_equivalent(self, uri1: ResourcePath, uri2: ResourcePath) -> bool:
        # S3 pre-signed URLs may end up with differing expiration times in the
        # query parameters, so ignore query parameters when comparing.
        return uri1.scheme == uri2.scheme and uri1.netloc == uri2.netloc and uri1.path == uri2.path

    def create_empty_butler(
        self,
        run: str | None = None,
        writeable: bool | None = None,
        metrics: ButlerMetrics | None = None,
        cleanup: bool = True,
    ) -> Butler:
        return self.server_instance.hybrid_butler.clone(run=run, metrics=metrics)

    def remove_dataset_out_of_band(self, butler: Butler, ref: DatasetRef) -> None:
        # Can't delete a file via S3 signed URLs, so we need to reach in
        # through DirectButler to delete the dataset.
        uri = self.server_instance.direct_butler.getURI(ref)
        uri.remove()

    def testConstructor(self):
        # RemoteButler constructor is tested in test_server.py and
        # test_remote_butler.py.
        pass

    def testDafButlerRepositories(self):
        # Loading of RemoteButler via repository index is tested in
        # test_server.py.
        pass

    def testGetDatasetTypes(self) -> None:
        # This is mostly a test of validateConfiguration, which is for
        # validating Datastore configuration and thus isn't relevant to
        # RemoteButler.
        pass

    def testMakeRepo(self) -> None:
        # Only applies to DirectButler.
        pass

    # Pickling not yet implemented for RemoteButler/HybridButler.
    @unittest.expectedFailure
    def testPickle(self) -> None:
        return super().testPickle()

    def testStringification(self) -> None:
        self.assertEqual(
            str(self.server_instance.remote_butler),
            "RemoteButler(https://test.example/api/butler/repo/testrepo/)",
        )

    def testTransaction(self) -> None:
        # Transactions will never be supported for RemoteButler.
        pass

    def testPutTemplates(self) -> None:
        # The Butler server instance is configured with different file naming
        # templates than this test is expecting.
        pass

    def testRetrieveSameFileNames(self) -> None:
        # The server can only give access to files in an object store.
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
            self._check_retrieve_same_file_names(
                ResourcePath("s3://immutable-bucket/", forceDirectory=True),
                ResourcePath(tmpdir, forceDirectory=True),
            )


@unittest.skipIf(not butler_server_is_available, butler_server_import_error)
class ButlerServerSqliteTests(ButlerServerTests, unittest.TestCase):
    """Tests for RemoteButler's registry shim, with a SQLite DB backing the
    server.
    """

    postgres = None


@unittest.skipIf(not butler_server_is_available, butler_server_import_error)
class ButlerServerPostgresTests(ButlerServerTests, unittest.TestCase):
    """Tests for RemoteButler's registry shim, with a Postgres DB backing the
    server.
    """

    @classmethod
    def setUpClass(cls):
        cls.postgres = cls.enterClassContext(setup_postgres_test_db())
        super().setUpClass()


def setup_module(module: types.ModuleType) -> None:
    """Set up the module for pytest."""
    clean_environment()


def _get_test_data_path(filename: str) -> ResourcePath:
    return ResourcePath(f"resource://lsst.daf.butler/tests/registry_data/{filename}")


if __name__ == "__main__":
    clean_environment()
    unittest.main()
