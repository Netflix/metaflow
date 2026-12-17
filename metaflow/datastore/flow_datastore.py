import itertools
import json
from abc import ABC, abstractmethod

from .. import metaflow_config

from .content_addressed_store import ContentAddressedStore
from .task_datastore import TaskDataStore
from .spin_datastore import SpinTaskDatastore
from ..metaflow_profile import from_start


class FlowDataStore(object):
    default_storage_impl = None

    def __init__(
        self,
        flow_name,
        environment=None,
        metadata=None,
        event_logger=None,
        monitor=None,
        storage_impl=None,
        ds_root=None,
    ):
        """
        Initialize a Flow level datastore.

        This datastore can then be used to get TaskDataStore to store artifacts
        and metadata about a task as well as a ContentAddressedStore to store
        things like packages, etc.

        Parameters
        ----------
        flow_name : str
            The name of the flow
        environment : MetaflowEnvironment, optional
            Environment this datastore is operating in
        metadata : MetadataProvider, optional
            The metadata provider to use and update if needed, by default None
        event_logger : EventLogger, optional
            EventLogger to use to report events, by default None
        monitor : Monitor, optional
            Monitor to use to measure/monitor events, by default None
        storage_impl : type
            Class for the backing DataStoreStorage to use; if not provided use
            default_storage_impl, optional
        ds_root : str
            The optional root for this datastore; if not provided, use the
            default for the DataStoreStorage, optional
        """
        storage_impl = storage_impl if storage_impl else self.default_storage_impl
        if storage_impl is None:
            raise RuntimeError("No datastore storage implementation specified")
        self._storage_impl = storage_impl(ds_root)
        self.TYPE = self._storage_impl.TYPE

        # Public attributes
        self.flow_name = flow_name
        self.environment = environment
        self.metadata = metadata
        self.logger = event_logger
        self.monitor = monitor

        self.ca_store = ContentAddressedStore(
            self._storage_impl.path_join(self.flow_name, "data"), self._storage_impl
        )

        # Private
        self._metadata_cache = None

    @property
    def datastore_root(self):
        return self._storage_impl.datastore_root

    def set_metadata_cache(self, cache):
        self._metadata_cache = cache

    def get_task_datastores(
        self,
        run_id=None,
        steps=None,
        pathspecs=None,
        allow_not_done=False,
        attempt=None,
        include_prior=False,
        mode="r",
        join_type=None,
        orig_flow_datastore=None,
        spin_artifacts=None,
    ):
        """
        Return a list of TaskDataStore for a subset of the tasks.

        We filter the list based on `steps` if non-None.
        Alternatively, `pathspecs` can contain the exact list of pathspec(s)
        (run_id/step_name/task_id) that should be filtered.
        Note: When `pathspecs` is specified, we expect strict consistency and
        not eventual consistency in contrast to other modes.

        Parameters
        ----------
        run_id : str, optional
            Run ID to get the tasks from. If not specified, use pathspecs,
            by default None
        steps : List[str] , optional
            Steps to get the tasks from. If run_id is specified, this
            must also be specified, by default None
        pathspecs : List[str], optional
            Full task specs (run_id/step_name/task_id[/attempt]). Can be used instead of
            specifying run_id and steps, by default None
        allow_not_done : bool, optional
            If True, returns the latest attempt of a task even if that attempt
            wasn't marked as done, by default False
        attempt : int, optional
            Attempt number of the tasks to return.  If not provided, returns latest attempt.
        include_prior : boolean, default False
            If True, returns all attempts up to and including attempt.
        mode : str, default "r"
            Mode to initialize the returned TaskDataStores in.
        join_type : str, optional, default None
            If specified, the join type for the task. This is used to determine
            the user specified artifacts for the task in case of a spin task.
        orig_flow_datastore : MetadataProvider, optional, default None
            The metadata provider in case of a spin task. If provided, the
            returned TaskDataStore will be a SpinTaskDatastore instead of a
            TaskDataStore.
        spin_artifacts : Dict[str, Any], optional, default None
            Artifacts provided by user that can override the artifacts fetched via the
            spin pathspec.

        Returns
        -------
        List[TaskDataStore]
            Task datastores for all the tasks specified.
        """
        if orig_flow_datastore is not None:
            orig_datastores = orig_flow_datastore.get_task_datastores(
                run_id,
                steps=steps,
                pathspecs=pathspecs,
                attempt=attempt,
                include_prior=include_prior,
                mode=mode,
                allow_not_done=allow_not_done,
            )
            return [
                self._spin_task_datastore(ds, join_type, spin_artifacts)
                for ds in orig_datastores
            ]

        task_urls = []
        # Note: When `pathspecs` is specified, we avoid the potentially
        # eventually consistent `list_content` operation, and directly construct
        # the task_urls list.
        if pathspecs:
            task_urls = [
                self._storage_impl.path_join(self.flow_name, pathspec)
                for pathspec in pathspecs
            ]
        else:
            run_prefix = self._storage_impl.path_join(self.flow_name, run_id)
            if steps:
                step_urls = [
                    self._storage_impl.path_join(run_prefix, step) for step in steps
                ]
            else:
                step_urls = [
                    step.path
                    for step in self._storage_impl.list_content([run_prefix])
                    if step.is_file is False
                ]
            task_urls = [
                task.path
                for task in self._storage_impl.list_content(step_urls)
                if task.is_file is False
            ]
        urls = []
        # parse content urls for specific attempt only, or for all attempts in max range
        attempt_range = range(metaflow_config.MAX_ATTEMPTS)
        # we have no reason to check for attempts greater than MAX_ATTEMPTS, as they do not exist.
        if attempt is not None and attempt <= metaflow_config.MAX_ATTEMPTS - 1:
            attempt_range = range(attempt + 1) if include_prior else [attempt]
        for task_url in task_urls:
            # task_url can have a trailing slash, so strip this to avoid empty strings in the split
            task_splits = task_url.rstrip("/").split("/")
            # Usually it is flow, run, step, task (so 4 components) -- if we have a
            # fifth one, there is a specific attempt number listed as well.
            task_attempt_range = attempt_range
            if len(task_splits) == 5:
                task_attempt_range = [int(task_splits[4])]
                task_url = self._storage_impl.path_join(*task_splits[:4])
            for attempt in task_attempt_range:
                for suffix in [
                    TaskDataStore.METADATA_DATA_SUFFIX,
                    TaskDataStore.METADATA_ATTEMPT_SUFFIX,
                    TaskDataStore.METADATA_DONE_SUFFIX,
                ]:
                    urls.append(
                        self._storage_impl.path_join(
                            task_url,
                            TaskDataStore.metadata_name_for_attempt(suffix, attempt),
                        )
                    )

        latest_started_attempts = {}
        done_attempts = set()
        data_objs = {}
        with self._storage_impl.load_bytes(urls) as get_results:
            for key, path, meta in get_results:
                if path is not None:
                    _, run, step, task, fname = self._storage_impl.path_split(key)
                    attempt, fname = TaskDataStore.parse_attempt_metadata(fname)
                    attempt = int(attempt)
                    if fname == TaskDataStore.METADATA_DONE_SUFFIX:
                        done_attempts.add((run, step, task, attempt))
                    elif fname == TaskDataStore.METADATA_ATTEMPT_SUFFIX:
                        latest_started_attempts[(run, step, task)] = max(
                            latest_started_attempts.get((run, step, task), 0), attempt
                        )
                    elif fname == TaskDataStore.METADATA_DATA_SUFFIX:
                        # This somewhat breaks the abstraction since we are using
                        # load_bytes directly instead of load_metadata
                        with open(path, encoding="utf-8") as f:
                            data_objs[(run, step, task, attempt)] = json.load(f)
        # We now figure out the latest attempt that started *and* finished.
        # Note that if an attempt started but didn't finish, we do *NOT* return
        # the previous attempt
        latest_started_attempts = set(
            (run, step, task, attempt)
            for (run, step, task), attempt in latest_started_attempts.items()
        )
        if allow_not_done:
            latest_to_fetch = (
                done_attempts.union(latest_started_attempts)
                if include_prior
                else latest_started_attempts
            )
        else:
            latest_to_fetch = (
                done_attempts
                if include_prior
                else (latest_started_attempts & done_attempts)
            )
        latest_to_fetch = [
            (
                v[0],
                v[1],
                v[2],
                v[3],
                data_objs.get(v),
                mode,
                allow_not_done,
                join_type,
                orig_flow_datastore,
                spin_artifacts,
            )
            for v in latest_to_fetch
        ]
        if pathspecs:
            # The set operations above (latest_started_attempts & done_attempts)
            # discard the original pathspecs ordering. When the caller provides
            # pathspecs, they expect results back in that same order -- e.g. foreach
            # join inputs must arrive in split order. Sort to restore it.
            # pathspec format: run_id/step_name/task_id[/attempt]
            position = {
                (ps.split("/")[1], ps.split("/")[2]): i
                for i, ps in enumerate(pathspecs)
            }
            latest_to_fetch.sort(key=lambda v: position[v[1], v[2]])
        return list(itertools.starmap(self.get_task_datastore, latest_to_fetch))

    def _spin_task_datastore(self, orig_datastore, join_type, spin_artifacts):
        ds_spin_artifacts = spin_artifacts or {}
        if join_type is not None:
            ds_spin_artifacts = ds_spin_artifacts.get(orig_datastore.pathspec, {})
        return SpinTaskDatastore(
            self.flow_name,
            orig_datastore.run_id,
            orig_datastore.step_name,
            orig_datastore.task_id,
            orig_datastore,
            ds_spin_artifacts,
        )

    def get_task_datastore(
        self,
        run_id,
        step_name,
        task_id,
        attempt=None,
        data_metadata=None,
        mode="r",
        allow_not_done=False,
        join_type=None,
        orig_flow_datastore=None,
        spin_artifacts=None,
        persist=True,
    ):
        if orig_flow_datastore is not None:
            from_start(
                "FlowDataStore: get_task_datastore for spin task for type %s %s metadata"
                % (self.TYPE, "without" if data_metadata is None else "with")
            )
            # Get the task datastore for the spun task.
            orig_datastore = orig_flow_datastore.get_task_datastore(
                run_id,
                step_name,
                task_id,
                attempt=attempt,
                data_metadata=data_metadata,
                mode=mode,
                allow_not_done=allow_not_done,
                persist=persist,
            )

            return self._spin_task_datastore(orig_datastore, join_type, spin_artifacts)

        cache_hit = False
        if (
            self._metadata_cache is not None
            and data_metadata is None
            and attempt is not None
            and allow_not_done is False
        ):
            # If we have a metadata cache, we can try to load the metadata
            # from the cache if it is not provided.
            data_metadata = self._metadata_cache.load_metadata(
                run_id, step_name, task_id, attempt
            )
            cache_hit = data_metadata is not None

        from_start(
            "FlowDataStore: get_task_datastore for regular task for type %s %s metadata"
            % (self.TYPE, "without" if data_metadata is None else "with")
        )
        task_datastore = TaskDataStore(
            self,
            run_id,
            step_name,
            task_id,
            attempt=attempt,
            data_metadata=data_metadata,
            mode=mode,
            allow_not_done=allow_not_done,
            persist=persist,
        )

        # Only persist in cache if it is non-changing (so done only) and we have
        # a non-None attempt
        if (
            not cache_hit
            and self._metadata_cache is not None
            and allow_not_done is False
            and attempt is not None
        ):
            self._metadata_cache.store_metadata(
                run_id, step_name, task_id, attempt, task_datastore.ds_metadata
            )

        return task_datastore

    def save_data(self, data_iter, len_hint=0):
        """Saves data to the underlying content-addressed store

        Parameters
        ----------
        data_iter : Iterator[bytes]
            Iterator over blobs to save; each item in the list will be saved individually.
        len_hint : int
            Estimate of the number of items that will be produced by the iterator,
            by default 0.

        Returns
        -------
        (str, str)
            Tuple containing the URI to access the saved resource as well as
            the key needed to retrieve it using load_data. This is returned in
            the same order as the input.
        """
        save_results = self.ca_store.save_blobs(data_iter, raw=True, len_hint=len_hint)
        return [(r.uri, r.key) for r in save_results]

    def load_data(self, keys, force_raw=False):
        """Retrieves data from the underlying content-addressed store

        Parameters
        ----------
        keys : List[str]
            Keys to retrieve
        force_raw : bool, optional
            Backward compatible mode. Raw data will be properly identified with
            metadata information but older datastores did not do this. If you
            know the data should be handled as raw data, set this to True,
            by default False

        Returns
        -------
        Iterator[bytes]
            Iterator over (key, blob) tuples
        """
        for key, blob in self.ca_store.load_blobs(keys, force_raw=force_raw):
            yield key, blob


class MetadataCache(ABC):
    @abstractmethod
    def load_metadata(self, run_id, step_name, task_id, attempt):
        raise NotImplementedError()

    @abstractmethod
    def store_metadata(self, run_id, step_name, task_id, attempt, metadata_dict):
        raise NotImplementedError()
