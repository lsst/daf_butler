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

"""Cache management for a datastore."""

from __future__ import annotations

__all__ = (
    "AbstractDatastoreCacheManager",
    "DatastoreCacheManager",
    "DatastoreCacheManagerConfig",
    "DatastoreDisabledCacheManager",
)

import atexit
import contextlib
import datetime
import itertools
import logging
import os
import shutil
import tempfile
import uuid
from abc import ABC, abstractmethod
from collections import defaultdict
from collections.abc import ItemsView, Iterable, Iterator, KeysView, ValuesView
from random import Random
from typing import TYPE_CHECKING, Self

from pydantic import BaseModel, PrivateAttr

from lsst.resources import ResourcePath

from .._config import Config, ConfigSubset
from .._config_support import processLookupConfigs
from .._dataset_ref import DatasetId, DatasetRef

if TYPE_CHECKING:
    from .._config_support import LookupKey
    from .._dataset_type import DatasetType
    from .._storage_class import StorageClass
    from ..dimensions import DimensionUniverse

log = logging.getLogger(__name__)


def remove_cache_directory(directory: str) -> None:
    """Remove the specified directory and all its contents.

    Parameters
    ----------
    directory : `str`
        Directory to remove.
    """
    log.debug("Removing temporary cache directory %s", directory)
    shutil.rmtree(directory, ignore_errors=True)


def _construct_cache_path(root: ResourcePath, ref: DatasetRef, extension: str) -> ResourcePath:
    """Construct the full path to use for this dataset in the cache.

    Parameters
    ----------
    root : `lsst.resources.ResourcePath`
        The root of the cache.
    ref : `DatasetRef`
        The dataset to look up in or write to the cache.
    extension : `str`
        File extension to use for this file. Should include the
        leading "``.``".

    Returns
    -------
    uri : `lsst.resources.ResourcePath`
        URI to use for this dataset in the cache.
    """
    # Dataset type component is needed in the name if composite
    # disassembly is happening since the ID is shared for all components.
    component = ref.datasetType.component()
    component = f"_{component}" if component else ""
    return root.join(f"{ref.id}{component}{extension}")


def _parse_cache_name(cached_location: str) -> tuple[uuid.UUID, str | None, str | None]:
    """For a given cache name, return its component parts.

    Changes to ``_construct_cache_path()`` should be reflected here.

    Parameters
    ----------
    cached_location : `str`
        The name of the file within the cache.

    Returns
    -------
    id : `uuid.UUID`
        The dataset ID.
    component : `str` or `None`
        The name of the component, if present.
    extension: `str` or `None`
        The file extension, if present.
    """
    # Assume first dot is the extension and so allow .fits.gz
    root_ext = cached_location.split(".", maxsplit=1)
    root = root_ext.pop(0)
    ext = "." + root_ext.pop(0) if root_ext else None

    parts = root.split("_")
    try:
        id_ = uuid.UUID(parts.pop(0))
    except ValueError as e:
        raise InvalidCacheFilenameError(f"Invalid or missing ID in cache file name: {cached_location}") from e
    component = parts.pop(0) if parts else None
    return id_, component, ext


class CacheEntry(BaseModel):
    """Represent an entry in the cache."""

    name: str
    """Name of the file."""

    size: int
    """Size of the file in bytes."""

    ctime: datetime.datetime
    """Creation time of the file."""

    ref: DatasetId
    """ID of this dataset."""

    component: str | None = None
    """Component for this disassembled composite (optional)."""

    @classmethod
    def from_file(cls, file: ResourcePath, root: ResourcePath) -> CacheEntry:
        """Construct an object from a file name.

        Parameters
        ----------
        file : `lsst.resources.ResourcePath`
            Path to the file.
        root : `lsst.resources.ResourcePath`
            Cache root directory.
        """
        file_in_cache = file.relative_to(root)
        if file_in_cache is None:
            raise ValueError(f"Supplied file {file} is not inside root {root}")
        id_, component, _ = _parse_cache_name(file_in_cache)

        stat = os.stat(file.ospath)
        return cls.model_construct(
            name=file_in_cache,
            size=stat.st_size,
            ref=id_,
            component=component,
            ctime=datetime.datetime.fromtimestamp(stat.st_ctime, datetime.UTC),
        )


class _MarkerEntry(CacheEntry):
    pass


class CacheRegistry(BaseModel):
    """Collection of cache entries."""

    _size: int = PrivateAttr(0)
    """Size of the cache."""

    _entries: dict[str, CacheEntry] = PrivateAttr({})
    """Internal collection of cache entries."""

    _ref_map: dict[DatasetId, list[str]] = PrivateAttr({})
    """Mapping of DatasetID to corresponding keys in cache registry."""

    @property
    def cache_size(self) -> int:
        return self._size

    def __getitem__(self, key: str) -> CacheEntry:
        return self._entries[key]

    def __setitem__(self, key: str, entry: CacheEntry) -> None:
        self._size += entry.size
        self._entries[key] = entry

        # Update the mapping from ref to path.
        if entry.ref not in self._ref_map:
            self._ref_map[entry.ref] = []
        self._ref_map[entry.ref].append(key)

    def __delitem__(self, key: str) -> None:
        entry = self._entries.pop(key)
        self._decrement(entry)
        self._ref_map[entry.ref].remove(key)

    def _decrement(self, entry: CacheEntry | None) -> None:
        if entry:
            self._size -= entry.size
            if self._size < 0:
                log.warning("Cache size has gone negative. Inconsistent cache records...")
                self._size = 0

    def __contains__(self, key: str) -> bool:
        return key in self._entries

    def __len__(self) -> int:
        return len(self._entries)

    def __iter__(self) -> Iterator[str]:  # type: ignore
        return iter(self._entries)

    def keys(self) -> KeysView[str]:
        return self._entries.keys()

    def values(self) -> ValuesView[CacheEntry]:
        return self._entries.values()

    def items(self) -> ItemsView[str, CacheEntry]:
        return self._entries.items()

    # An private marker to indicate that pop() should raise if no default
    # is given.
    __marker = _MarkerEntry(
        name="marker",
        size=0,
        ref=uuid.UUID("{00000000-0000-0000-0000-000000000000}"),
        ctime=datetime.datetime.fromtimestamp(0, datetime.UTC),
    )

    def pop(self, key: str, default: CacheEntry | None = __marker) -> CacheEntry | None:
        # The marker for dict.pop is not the same as our marker.
        if default is self.__marker:
            entry = self._entries.pop(key)
        else:
            entry = self._entries.pop(key, self.__marker)
            # Should not attempt to correct for this entry being removed
            # if we got the default value.
            if entry is self.__marker:
                return default

        self._decrement(entry)
        # The default entry given to this method may not even be in the cache.
        if entry and entry.ref in self._ref_map:
            keys = self._ref_map[entry.ref]
            if key in keys:
                keys.remove(key)
        return entry

    def get_dataset_keys(self, dataset_id: DatasetId | None) -> list[str] | None:
        """Retrieve all keys associated with the given dataset ID.

        Parameters
        ----------
        dataset_id : `DatasetId` or `None`
            The dataset ID to look up. Returns `None` if the ID is `None`.

        Returns
        -------
        keys : `list` [`str`]
            Keys associated with this dataset. These keys can be used to lookup
            the cache entry information in the `CacheRegistry`. Returns
            `None` if the dataset is not known to the cache.
        """
        if dataset_id not in self._ref_map:
            return None
        keys = self._ref_map[dataset_id]
        if not keys:
            return None
        return keys


class DatastoreCacheManagerConfig(ConfigSubset):
    """Configuration information for `DatastoreCacheManager`."""

    component = "cached"
    requiredKeys = ("cacheable",)


class AbstractDatastoreCacheManager(ABC):
    """An abstract base class for managing caching in a Datastore.

    Parameters
    ----------
    config : `str` or `DatastoreCacheManagerConfig`
        Configuration to control caching.
    universe : `DimensionUniverse`
        Set of all known dimensions, used to expand and validate any used
        in lookup keys.
    """

    @property
    def cache_size(self) -> int:
        """Size of the cache in bytes."""
        return 0

    @property
    def file_count(self) -> int:
        """Return number of cached files tracked by registry."""
        return 0

    @property
    def download_directory(self) -> ResourcePath | None:
        """Local directory into which a remote file destined for the cache
        may be downloaded (`lsst.resources.ResourcePath` or `None`).

        Notes
        -----
        Downloading a soon-to-be-cached remote file into this directory
        guarantees that the file ends up on the same file system as the cache,
        so that moving it into the cache is an atomic rename rather than a
        cross-file-system copy. The base class implementation returns `None`
        to indicate that no such directory is available and downloads should
        use the default temporary location.
        """
        return None

    def __init__(self, config: str | DatastoreCacheManagerConfig, universe: DimensionUniverse):
        if not isinstance(config, DatastoreCacheManagerConfig):
            config = DatastoreCacheManagerConfig(config)
        assert isinstance(config, DatastoreCacheManagerConfig)
        self.config = config

    @abstractmethod
    def should_be_cached(self, entity: DatasetRef | DatasetType | StorageClass) -> bool:
        """Indicate whether the entity should be added to the cache.

        This is relevant when reading or writing.

        Parameters
        ----------
        entity : `StorageClass` or `DatasetType` or `DatasetRef`
            Thing to test against the configuration. The ``name`` property
            is used to determine a match.  A `DatasetType` will first check
            its name, before checking its `StorageClass`.  If there are no
            matches the default will be returned.

        Returns
        -------
        should_cache : `bool`
            Returns `True` if the dataset should be cached; `False` otherwise.
        """
        raise NotImplementedError()

    @abstractmethod
    def known_to_cache(self, ref: DatasetRef, extension: str | None = None) -> bool:
        """Report if the dataset is known to the cache.

        Parameters
        ----------
        ref : `DatasetRef`
            Dataset to check for in the cache.
        extension : `str`, optional
            File extension expected. Should include the leading "``.``".
            If `None` the extension is ignored and the dataset ID alone is
            used to check in the cache. The extension must be defined if
            a specific component is being checked.

        Returns
        -------
        known : `bool`
            Returns `True` if the dataset is currently known to the cache
            and `False` otherwise.

        Notes
        -----
        This method can only report if the dataset is known to the cache
        in this specific instant and does not indicate whether the file
        can be read from the cache later. `find_in_cache()` should be called
        if the cached file is to be used.
        """
        raise NotImplementedError()

    @abstractmethod
    def move_to_cache(self, uri: ResourcePath, ref: DatasetRef) -> ResourcePath | None:
        """Move a file to the cache.

        Move the given file into the cache, using the supplied DatasetRef
        for naming. A call is made to `should_be_cached()` and if the
        DatasetRef should not be accepted `None` will be returned.

        Cache expiry can occur during this.

        Parameters
        ----------
        uri : `lsst.resources.ResourcePath`
            Location of the file to be relocated to the cache. Will be moved.
        ref : `DatasetRef`
            Ref associated with this file. Will be used to determine the name
            of the file within the cache.

        Returns
        -------
        new : `lsst.resources.ResourcePath` or `None`
            URI to the file within the cache, or `None` if the dataset
            was not accepted by the cache.
        """
        raise NotImplementedError()

    @abstractmethod
    @contextlib.contextmanager
    def find_in_cache(self, ref: DatasetRef, extension: str) -> Iterator[ResourcePath | None]:
        """Look for a dataset in the cache and return its location.

        Parameters
        ----------
        ref : `DatasetRef`
            Dataset to locate in the cache.
        extension : `str`
            File extension expected. Should include the leading "``.``".

        Yields
        ------
        uri : `lsst.resources.ResourcePath` or `None`
            The URI to the cached file, or `None` if the file has not been
            cached.

        Notes
        -----
        Should be used as a context manager in order to prevent this
        file from being removed from the cache for that context.
        """
        raise NotImplementedError()

    @abstractmethod
    def remove_from_cache(self, ref: DatasetRef | Iterable[DatasetRef]) -> None:
        """Remove the specified datasets from the cache.

        It is not an error for these datasets to be missing from the cache.

        Parameters
        ----------
        ref : `DatasetRef` or iterable of `DatasetRef`
            The datasets to remove from the cache.
        """
        raise NotImplementedError()

    @abstractmethod
    def __str__(self) -> str:
        raise NotImplementedError()


class DatastoreCacheManager(AbstractDatastoreCacheManager):
    """A class for managing caching in a Datastore using local files.

    Parameters
    ----------
    config : `str` or `DatastoreCacheManagerConfig`
        Configuration to control caching.
    universe : `DimensionUniverse`
        Set of all known dimensions, used to expand and validate any used
        in lookup keys.

    Notes
    -----
    Two environment variables can be used to override the cache directory
    and expiration configuration:

    * ``$DAF_BUTLER_CACHE_DIRECTORY``
    * ``$DAF_BUTLER_CACHE_EXPIRATION_MODE``

    The expiration mode should take the form ``mode=threshold`` so for
    example to configure expiration to limit the cache directory to 5 datasets
    the value would be ``datasets=5``.

    Additionally the ``$DAF_BUTLER_CACHE_DIRECTORY_IF_UNSET`` environment
    variable can be used to indicate that this directory should be used
    if no explicit directory has been specified from configuration or from
    the ``$DAF_BUTLER_CACHE_DIRECTORY`` environment variable.
    """

    _temp_exemption_prefix = "exempt/"
    _tmpdir_prefix = "butler-cache-dir-"

    def __init__(self, config: str | DatastoreCacheManagerConfig, universe: DimensionUniverse):
        super().__init__(config, universe)

        # Expiration mode. Read from config but allow override from
        # the environment.
        expiration_mode = self.config.get(("expiry", "mode"))
        threshold = self.config.get(("expiry", "threshold"))

        external_mode = os.environ.get("DAF_BUTLER_CACHE_EXPIRATION_MODE")
        if external_mode:
            if external_mode == "disabled":
                expiration_mode = external_mode
                threshold = 0
            elif "=" in external_mode:
                expiration_mode, expiration_threshold = external_mode.split("=", 1)
                threshold = int(expiration_threshold)
            else:
                log.warning(
                    "Unrecognized form (%s) for DAF_BUTLER_CACHE_EXPIRATION_MODE environment variable. "
                    "Ignoring.",
                    external_mode,
                )
        if expiration_mode is None:
            # Force to None to avoid confusion.
            threshold = None

        allowed = ("disabled", "datasets", "age", "size", "files")
        if expiration_mode and expiration_mode not in allowed:
            raise ValueError(
                f"Unrecognized value for cache expiration mode. Got {expiration_mode} but expected "
                + ",".join(allowed)
            )

        self._expiration_mode: str | None = expiration_mode
        self._expiration_threshold: int | None = threshold
        if self._expiration_threshold is None and self._expiration_mode is not None:
            raise ValueError(
                f"Cache expiration threshold must be set for expiration mode {self._expiration_mode}"
            )

        # Files in cache, indexed by path within the cache directory.
        self._cache_entries = CacheRegistry()

        # No need for additional configuration if the cache has been disabled.
        if self._expiration_mode == "disabled":
            log.debug("Cache configured in disabled state.")
            self._cache_directory: ResourcePath | None = ResourcePath(
                "datastore_cache_disabled", forceAbsolute=False, forceDirectory=True
            )
            return

        # Set cache directory if it pre-exists, else defer creation until
        # requested. Allow external override from environment.
        root = os.environ.get("DAF_BUTLER_CACHE_DIRECTORY") or self.config.get("root")

        # Allow the execution environment to override the default values
        # so long as no default value has been set from the line above.
        if root is None:
            root = os.environ.get("DAF_BUTLER_CACHE_DIRECTORY_IF_UNSET")

        self._cache_directory = (
            ResourcePath(root, forceAbsolute=True, forceDirectory=True) if root is not None else None
        )

        if self._cache_directory:
            if not self._cache_directory.isLocal:
                raise ValueError(
                    f"Cache directory must be on a local file system. Got: {self._cache_directory}"
                )
            # Ensure that the cache directory is created. We assume that
            # someone specifying a permanent cache directory will be expecting
            # it to always be there. This will also trigger an error
            # early rather than waiting until the cache is needed.
            self._cache_directory.mkdir()

        # Calculate the caching lookup table.
        self._lut = processLookupConfigs(self.config["cacheable"], universe=universe)

        # Default decision to for whether a dataset should be cached.
        self._caching_default = self.config.get("default", False)

        log.debug(
            "Cache configuration:\n- root: %s\n- expiration mode: %s",
            self._cache_directory if self._cache_directory else "tmpdir",
            f"{self._expiration_mode}={self._expiration_threshold}" if self._expiration_mode else "disabled",
        )

    @property
    def cache_directory(self) -> ResourcePath:
        if self._cache_directory is None:
            # Create on demand. Allow the override environment variable
            # to be used in case it got set after this object was created
            # but before a cache was used.
            if cache_dir := os.environ.get("DAF_BUTLER_CACHE_DIRECTORY_IF_UNSET"):
                # Someone else will clean this up.
                isTemporary = False
                msg = "deferred fallback"
            else:
                cache_dir = tempfile.mkdtemp(prefix=self._tmpdir_prefix)
                isTemporary = True
                msg = "temporary"

            self._cache_directory = ResourcePath(cache_dir, forceDirectory=True, isTemporary=isTemporary)
            log.debug("Using %s cache directory at %s", msg, self._cache_directory)

            # Remove when we no longer need it.
            if isTemporary:
                atexit.register(remove_cache_directory, self._cache_directory.ospath)
        return self._cache_directory

    @property
    def _temp_exempt_directory(self) -> ResourcePath:
        """Return the directory in which to store temporary cache files that
        should not be expired.
        """
        return self.cache_directory.join(self._temp_exemption_prefix)

    @property
    def download_directory(self) -> ResourcePath | None:
        # Docstring inherited.
        # Stage downloads in the exemption area: it lives on the same file
        # system as the cache (so the move into the cache is a rename) and is
        # ignored by the cache scanner, so a partially-downloaded file is never
        # mistaken for a cache entry.
        download_dir = self._temp_exempt_directory
        download_dir.mkdir()
        return download_dir

    @property
    def cache_size(self) -> int:
        return self._cache_entries.cache_size

    @property
    def file_count(self) -> int:
        return len(self._cache_entries)

    @classmethod
    def create_disabled(cls, universe: DimensionUniverse) -> Self:
        """Create an instance that is disabled by default but can be
        overridden by the environment.

        Parameters
        ----------
        universe : `DimensionUniverse`
            The universe to use if the datastore becomes enabled via the
            environment.

        Returns
        -------
        cache_manager : `DatastoreCacheManager`
            A new cache manager, that is disabled by default but might be
            enabled if environment variables are set.
        """
        # It is not sufficient to set the mode to disabled, there has to be
        # enough configuration for the caching to work when enabled. This
        # means setting the default to true (cache everything), inheriting
        # inherit the FileDatastore default config (which works for Rubin but
        # doesn't allow non-Rubin deployments to cache anything, but can in
        # theory be overridden), or allowing a parameter to be passed in here
        # defining the cacheable section of the config. For now cache
        # everything. Supporting a JSON environment variable defining the
        # cacheable storage classes is also a possibility.
        config_str = """
cached:
  default: true
  cacheable:
    irrelevant: false
  expiry:
    mode: disabled
    threshold: 0
        """
        config = Config.fromYaml(config_str)
        return cls(DatastoreCacheManagerConfig(config), universe)

    @classmethod
    def set_fallback_cache_directory_if_unset(cls) -> tuple[bool, str]:
        """Define a fallback cache directory if a fallback not set already.

        Returns
        -------
        defined : `bool`
            `True` if the fallback directory was newly-defined in this method.
            `False` if it had already been set.
        cache_dir : `str`
            Returns the path to the cache directory that will be used if it's
            needed. This can allow the caller to run a directory cleanup
            when it's no longer needed (something that the cache manager
            can not do because forks should not clean up directories defined
            by the parent process).

        Notes
        -----
        The fallback directory will not be defined if one has already been
        defined. This method sets the ``DAF_BUTLER_CACHE_DIRECTORY_IF_UNSET``
        environment variable only if a value has not previously been stored
        in that environment variable. Setting the environment variable allows
        this value to survive into spawned subprocesses. Calling this method
        will lead to all subsequently created cache managers sharing the same
        cache.
        """
        if cache_dir := os.environ.get("DAF_BUTLER_CACHE_DIRECTORY_IF_UNSET"):
            # A value has already been set.
            return (False, cache_dir)

        # As a class method, we do not know at this point whether a cache
        # directory will be needed so it would be impolite to create a
        # directory that will never be used.

        # Construct our own temp name -- 16 characters should have a fairly
        # low chance of clashing when combined with the process ID.
        characters = "abcdefghijklmnopqrstuvwxyz0123456789_"
        rng = Random()
        tempchars = "".join(rng.choice(characters) for _ in range(16))

        tempname = f"{cls._tmpdir_prefix}{os.getpid()}-{tempchars}"

        cache_dir = os.path.join(tempfile.gettempdir(), tempname)
        os.environ["DAF_BUTLER_CACHE_DIRECTORY_IF_UNSET"] = cache_dir
        return (True, cache_dir)

    def should_be_cached(self, entity: DatasetRef | DatasetType | StorageClass) -> bool:
        # Docstring inherited
        if self._expiration_mode == "disabled":
            return False

        matchName: LookupKey | str = f"{entity} (via default)"
        should_cache = self._caching_default

        for key in entity._lookupNames():
            if key in self._lut:
                should_cache = bool(self._lut[key])
                matchName = key
                break

        if not isinstance(should_cache, bool):
            raise TypeError(
                f"Got cache value {should_cache!r} for config entry {matchName!r}; expected bool."
            )

        log.debug("%s (match: %s) should%s be cached", entity, matchName, "" if should_cache else " not")
        return should_cache

    def _construct_cache_name(self, ref: DatasetRef, extension: str) -> ResourcePath:
        """Construct the name to use for this dataset in the cache.

        Parameters
        ----------
        ref : `DatasetRef`
            The dataset to look up in or write to the cache.
        extension : `str`
            File extension to use for this file. Should include the
            leading "``.``".

        Returns
        -------
        uri : `lsst.resources.ResourcePath`
            URI to use for this dataset in the cache.
        """
        return _construct_cache_path(self.cache_directory, ref, extension)

    def move_to_cache(self, uri: ResourcePath, ref: DatasetRef) -> ResourcePath | None:
        # Docstring inherited
        if self._expiration_mode == "disabled":
            return None
        if not self.should_be_cached(ref):
            return None

        # Write the file using the id of the dataset ref and the file
        # extension.
        cached_location = self._construct_cache_name(ref, uri.getExtension())

        # Run cache expiry to ensure that we have room for this
        # item.
        self._expire_cache()

        # The above reset the in-memory cache status. It's entirely possible
        # that another process has just cached this file (if multiple
        # processes are caching on read), so check our in-memory cache
        # before attempting to cache the dataset.
        path_in_cache = cached_location.relative_to(self.cache_directory)
        if path_in_cache and path_in_cache in self._cache_entries:
            return cached_location

        # Move into the cache. Given that multiple processes might be
        # sharing a single cache directory, and the file we need might have
        # been copied in whilst we were checking, allow overwrite without
        # complaint. Even for a private cache directory it is possible that
        # a second butler in a subprocess could be writing to it.
        cached_location.transfer_from(uri, transfer="move", overwrite=True)
        log.debug("Cached dataset %s to %s", ref, cached_location)

        self._register_cache_entry(cached_location)

        return cached_location

    @contextlib.contextmanager
    def find_in_cache(self, ref: DatasetRef, extension: str) -> Iterator[ResourcePath | None]:
        # Docstring inherited
        if self._expiration_mode == "disabled":
            yield None
            return

        # Short circuit this if the cache directory has not been created yet.
        if self._cache_directory is None:
            yield None
            return

        cached_location = self._construct_cache_name(ref, extension)
        if cached_location.exists():
            log.debug("Found cached file %s for dataset %s.", cached_location, ref)

            # The cached file could be removed by another process doing
            # cache expiration so we need to protect against that by making
            # a copy in a different tree. Use hardlinks to ensure that
            # we either have the cached file or we don't. This is robust
            # against race conditions that can be caused by using soft links
            # and the other end of the link being deleted just after it
            # is created.
            path_in_cache = cached_location.relative_to(self.cache_directory)
            assert path_in_cache is not None, f"Somehow {cached_location} not in cache directory"

            # Need to use a unique file name for the temporary location to
            # ensure that two different processes can read the file
            # simultaneously without one of them deleting it when it's in
            # use elsewhere. Retain the original filename for easier debugging.
            random = str(uuid.uuid4())[:8]
            basename = cached_location.basename()
            filename = f"{random}-{basename}"

            temp_location: ResourcePath | None = self._temp_exempt_directory.join(filename)
            try:
                if temp_location is not None:
                    temp_location.transfer_from(cached_location, transfer="hardlink")
            except Exception as e:
                log.debug("Detected error creating hardlink for dataset %s: %s", ref, e)
                # Any failure will be treated as if the file was not
                # in the cache. Yielding the original cache location
                # is too dangerous.
                temp_location = None

            try:
                log.debug("Yielding temporary cache location %s for dataset %s", temp_location, ref)
                yield temp_location
            finally:
                try:
                    if temp_location:
                        temp_location.remove()
                except FileNotFoundError:
                    pass
            return

        log.debug("Dataset %s not found in cache.", ref)
        yield None
        return

    def remove_from_cache(self, refs: DatasetRef | Iterable[DatasetRef]) -> None:
        # Docstring inherited.

        if self._expiration_mode == "disabled" or self._cache_directory is None:
            return

        # Files in a cache directory that is shared with other processes can
        # be unknown to this object.
        self.scan_cache()
        if len(self._cache_entries) == 0:
            return

        if isinstance(refs, DatasetRef):
            refs = [refs]

        # Create a set of all the IDs
        all_ids = {ref.id for ref in refs}

        keys_to_remove = []
        for key, entry in self._cache_entries.items():
            if entry.ref in all_ids:
                keys_to_remove.append(key)
        self._remove_from_cache(keys_to_remove)

    def _register_cache_entry(self, cached_location: ResourcePath, can_exist: bool = False) -> str | None:
        """Record the file in the cache registry.

        Parameters
        ----------
        cached_location : `lsst.resources.ResourcePath`
            Location of the file to be registered.
        can_exist : `bool`, optional
            If `True` the item being registered can already be listed.
            This can allow a cache refresh to run without checking the
            file again. If `False` it is an error for the registry to
            already know about this file.

        Returns
        -------
        cache_key : `str` or `None`
            The key used in the registry for this file. `None` if the file
            no longer exists (it could have been expired by another process).
        """
        path_in_cache = cached_location.relative_to(self.cache_directory)
        if path_in_cache is None:
            raise ValueError(
                f"Can not register cached file {cached_location} that is not within"
                f" the cache directory at {self.cache_directory}."
            )
        if path_in_cache in self._cache_entries:
            if can_exist:
                return path_in_cache
            else:
                raise ValueError(
                    f"Cached file {cached_location} is already known to the registry"
                    " but this was expected to be a new file."
                )
        try:
            details = CacheEntry.from_file(cached_location, root=self.cache_directory)
        except FileNotFoundError:
            return None
        self._cache_entries[path_in_cache] = details
        return path_in_cache

    def scan_cache(self) -> None:
        """Scan the cache directory and record information about files."""
        if self._expiration_mode == "disabled":
            return

        found = set()
        # Cached files are always directly in the cache directory, so the
        # exempt directory below it does not have to be read.
        try:
            with os.scandir(self.cache_directory.ospath) as entries:
                names = [entry.name for entry in entries if entry.is_file()]
        except FileNotFoundError:
            # The directory is made when the first file is added.
            names = []
        for name in names:
            if name in self._cache_entries:
                found.add(name)
                continue
            try:
                path_in_cache = self._register_cache_entry(
                    self.cache_directory.join(name, forceDirectory=False), can_exist=True
                )
                if path_in_cache:
                    found.add(path_in_cache)
            except InvalidCacheFilenameError:
                # Skip files that are in the cache directory, but were not
                # created by us.
                pass

        # Find any files that were recorded in the cache but are no longer
        # on disk. (something else cleared them out?)
        known_to_cache = set(self._cache_entries)
        missing = known_to_cache - found

        if missing:
            log.debug(
                "Entries no longer on disk but thought to be in cache and so removed: %s", ",".join(missing)
            )
            for path_in_cache in missing:
                self._cache_entries.pop(path_in_cache, None)

    def known_to_cache(self, ref: DatasetRef, extension: str | None = None) -> bool:
        """Report if the dataset is known to the cache.

        Parameters
        ----------
        ref : `DatasetRef`
            Dataset to check for in the cache.
        extension : `str`, optional
            File extension expected. Should include the leading "``.``".
            If `None` the extension is ignored and the dataset ID alone is
            used to check in the cache. The extension must be defined if
            a specific component is being checked.

        Returns
        -------
        known : `bool`
            Returns `True` if the dataset is currently known to the cache
            and `False` otherwise. If the dataset refers to a component and
            an extension is given then only that component is checked.

        Notes
        -----
        This method can only report if the dataset is known to the cache
        in this specific instant and does not indicate whether the file
        can be read from the cache later. `find_in_cache()` should be called
        if the cached file is to be used.

        This method does not force the cache to be re-scanned and so can miss
        cached datasets that have recently been written by other processes.
        """
        if self._expiration_mode == "disabled":
            return False
        if self._cache_directory is None:
            return False
        if self.file_count == 0:
            return False

        if extension is None:
            # Look solely for matching dataset ref ID and not specific
            # components.
            cached_paths = self._cache_entries.get_dataset_keys(ref.id)
            return bool(cached_paths)

        else:
            # Extension is known so we can do an explicit look up for the
            # cache entry.
            cached_location = self._construct_cache_name(ref, extension)
            path_in_cache = cached_location.relative_to(self.cache_directory)
            assert path_in_cache is not None  # For mypy
            return path_in_cache in self._cache_entries

    def _remove_from_cache(self, cache_entries: Iterable[str]) -> None:
        """Remove the specified cache entries from cache.

        Parameters
        ----------
        cache_entries : `~collections.abc.Iterable` of `str`
            The entries to remove from the cache. The values are the path
            within the cache.
        """
        for entry in cache_entries:
            path = self.cache_directory.join(entry)

            self._cache_entries.pop(entry, None)
            log.debug("Removing file from cache: %s", path)
            with contextlib.suppress(FileNotFoundError):
                path.remove()

    def _expire_cache(self) -> None:
        """Expire the files in the cache.

        Notes
        -----
        The expiration modes are defined by the config or can be overridden.
        Available options:

        * ``files``: Number of files.
        * ``datasets``: Number of datasets
        * ``size``: Total size of files.
        * ``age``: Age of files.

        The first three would remove in reverse time order.
        Number of files is complicated by the possibility of disassembled
        composites where 10 small files can be created for each dataset.

        Additionally there is a use case for an external user to explicitly
        state the dataset refs that should be cached and then when to
        remove them. Overriding any global configuration.
        """
        if self._expiration_mode is None:
            # Expiration has been disabled.
            return

        # mypy can't be sure we have set a threshold properly
        if self._expiration_threshold is None:
            log.warning(
                "Requesting cache expiry of mode %s but no threshold set in config.", self._expiration_mode
            )
            return

        # Sync up cache. There is no file locking involved so for a shared
        # cache multiple processes may be racing to delete files. Deleting
        # a file that no longer exists is not an error.
        self.scan_cache()

        if self._expiration_mode == "files":
            n_files = len(self._cache_entries)
            n_over = n_files - self._expiration_threshold
            if n_over > 0:
                sorted_keys = self._sort_cache()
                keys_to_remove = sorted_keys[:n_over]
                self._remove_from_cache(keys_to_remove)
            return

        if self._expiration_mode == "datasets":
            # Count the datasets, in ascending timestamp order,
            # so that oldest turn up first.
            datasets = defaultdict(list)
            for key in self._sort_cache():
                entry = self._cache_entries[key]
                datasets[entry.ref].append(key)

            n_datasets = len(datasets)
            n_over = n_datasets - self._expiration_threshold
            if n_over > 0:
                # Keys will be read out in insert order which
                # will be date order so oldest ones are removed.
                ref_ids = list(datasets.keys())[:n_over]
                keys_to_remove = list(itertools.chain.from_iterable(datasets[ref_id] for ref_id in ref_ids))
                self._remove_from_cache(keys_to_remove)
            return

        if self._expiration_mode == "size":
            if self.cache_size > self._expiration_threshold:
                for key in self._sort_cache():
                    self._remove_from_cache([key])
                    if self.cache_size <= self._expiration_threshold:
                        break
            return

        if self._expiration_mode == "age":
            now = datetime.datetime.now(datetime.UTC)
            for key in self._sort_cache():
                delta = now - self._cache_entries[key].ctime
                if delta.seconds > self._expiration_threshold:
                    self._remove_from_cache([key])
                else:
                    # We're already in date order.
                    break
            return

        raise ValueError(f"Unrecognized cache expiration mode of {self._expiration_mode}")

    def _sort_cache(self) -> list[str]:
        """Sort the cache entries by time and return the sorted keys.

        Returns
        -------
        sorted : `list` of `str`
            Keys into the cache, sorted by time with oldest first.
        """

        def _sort_by_time(key: str) -> datetime.datetime:
            """Sorter key function using cache entry details."""
            return self._cache_entries[key].ctime

        return sorted(self._cache_entries, key=_sort_by_time)

    def __str__(self) -> str:
        if self._expiration_mode == "disabled":
            return f"""{type(self).__name__}(disabled)"""
        cachedir = self._cache_directory if self._cache_directory else "<tempdir>"
        return (
            f"{type(self).__name__}@{cachedir} ({self._expiration_mode}={self._expiration_threshold},"
            f"default={self._caching_default}) "
            f"n_files={self.file_count}, n_bytes={self.cache_size}"
        )


class DatastoreDisabledCacheManager(AbstractDatastoreCacheManager):
    """A variant of the datastore cache where no cache is enabled.

    Parameters
    ----------
    config : `str` or `DatastoreCacheManagerConfig`
        Configuration to control caching.
    universe : `DimensionUniverse`
        Set of all known dimensions, used to expand and validate any used
        in lookup keys.
    """

    def __init__(
        self,
        config: str | DatastoreCacheManagerConfig | None = None,
        universe: DimensionUniverse | None = None,
    ):
        return

    def should_be_cached(self, entity: DatasetRef | DatasetType | StorageClass) -> bool:
        """Indicate whether the entity should be added to the cache.

        Parameters
        ----------
        entity : `StorageClass` or `DatasetType` or `DatasetRef`
            Thing to test against the configuration. The ``name`` property
            is used to determine a match.  A `DatasetType` will first check
            its name, before checking its `StorageClass`.  If there are no
            matches the default will be returned.

        Returns
        -------
        should_cache : `bool`
            Always returns `False`.
        """
        return False

    def move_to_cache(self, uri: ResourcePath, ref: DatasetRef) -> ResourcePath | None:
        """Move dataset to cache.

        Parameters
        ----------
        uri : `lsst.resources.ResourcePath`
            Location of the file to be relocated to the cache. Will be moved.
        ref : `DatasetRef`
            Ref associated with this file. Will be used to determine the name
            of the file within the cache.

        Returns
        -------
        new : `lsst.resources.ResourcePath` or `None`
            Always refuses and returns `None`.
        """
        return None

    @contextlib.contextmanager
    def find_in_cache(self, ref: DatasetRef, extension: str) -> Iterator[ResourcePath | None]:
        """Look for a dataset in the cache and return its location.

        Parameters
        ----------
        ref : `DatasetRef`
            Dataset to locate in the cache.
        extension : `str`
            File extension expected. Should include the leading "``.``".

        Yields
        ------
        uri : `lsst.resources.ResourcePath` or `None`
            Never finds a file. Always returns `None`.
        """
        yield None

    def remove_from_cache(self, ref: DatasetRef | Iterable[DatasetRef]) -> None:
        """Remove datasets from cache.

        Parameters
        ----------
        ref : `DatasetRef` or iterable of `DatasetRef`
            The datasets to remove from the cache. Always does nothing.
        """
        return

    def known_to_cache(self, ref: DatasetRef, extension: str | None = None) -> bool:
        """Report if a dataset is known to the cache.

        Parameters
        ----------
        ref : `DatasetRef`
            Dataset to check for in the cache.
        extension : `str`, optional
            File extension expected. Should include the leading "``.``".
            If `None` the extension is ignored and the dataset ID alone is
            used to check in the cache. The extension must be defined if
            a specific component is being checked.

        Returns
        -------
        known : `bool`
            Always returns `False`.
        """
        return False

    def __str__(self) -> str:
        return f"{type(self).__name__}()"


class InvalidCacheFilenameError(Exception):
    """Raised when attempting to register a file in the cache with a name in
    the incorrect format.
    """
