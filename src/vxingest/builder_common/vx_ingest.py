"""
CommonVxIngest - parent class for all VxIngest classes
NOTE about threading, database connections, and pickling! Each VxIngest
runs in its own thread. Each VxIngest also needs to query the database to find out
if a load job has already been processed - so it needs a database connection.
Each Ingest manager (usually more than one) runs in its own thread which is
maintained by its Vxingest. It is impossible to pass the VxIngest database connection
to the VxIngestManager - i.e. across python process objects (multithreading process objects)
because a database connection cannot be pickled (pythons name for object serialization).
Therefore the database credentials are stored in the load_spec, but not the database connection.
The database connection must be recreated in each process thread using the credentials that are
stored in the load_spec. It feels redundant and it is definitely confusing but blame pythons
threading model.
"""

import datetime as dt
import json
import logging
import os
import pathlib
import sys
import threading
import time
from urllib.parse import urlsplit

import boto3
import yaml
from botocore import UNSIGNED
from botocore.config import Config
from couchbase.auth import PasswordAuthenticator
from couchbase.cluster import Cluster
from couchbase.exceptions import CouchbaseException
from couchbase.options import ClusterOptions, ClusterTimeoutOptions

from vxingest.builder_common.couchbase_config import get_cb_timeout_seconds

# Get a logger with this module's name to help with debugging
logger = logging.getLogger(__name__)

MIN_FILE_AGE_HOURS_ENV_VAR = "VXINGEST_MIN_FILE_AGE_HOURS"
DEFAULT_MIN_FILE_AGE_HOURS = 4


def get_min_file_age_hours() -> float:
    """Return the minimum age required before an input file is processed."""
    configured_hours = os.environ.get("MIN_FILE_AGE_HOURS_ENV_VAR")
    if configured_hours is None:
        return DEFAULT_MIN_FILE_AGE_HOURS

    try:
        minimum_age_hours = float(configured_hours)
    except ValueError:
        logger.warning(
            "Invalid %s value %r; using the default of %s hours",
            MIN_FILE_AGE_HOURS_ENV_VAR,
            configured_hours,
            DEFAULT_MIN_FILE_AGE_HOURS,
        )
        return DEFAULT_MIN_FILE_AGE_HOURS

    if minimum_age_hours < 0:
        logger.warning(
            "Invalid %s value %r; using the default of %s hours",
            MIN_FILE_AGE_HOURS_ENV_VAR,
            configured_hours,
            DEFAULT_MIN_FILE_AGE_HOURS,
        )
        return DEFAULT_MIN_FILE_AGE_HOURS

    return minimum_age_hours


class CommonVxIngest:
    """
    Parent class for all VxIngest.
    This class is the commandline mechanism for using the builder.
    This class will maintain the couchbase collection and cluster objects for all
    the ingest managers that this thread will use. There will be VxIngestManagers started
    to match the threadcount that is passed in. The default number of threads is one.
    Args:
        object ([dict]): [parsed cmdline arguments]
    Raises:
        _e: [general exception]

    """

    def __init__(self):
        self.load_time_start = time.perf_counter()
        self.spec_file = ""
        self.credentials_file = ""
        self.thread_count = ""
        self.first_last_params = None
        self.output_dir = None
        self.load_job_id = None
        self.load_spec = {}
        self.ingest_document_id = None
        self.cb_credentials = {}
        self.collection = None
        self.common_collection = None
        self.cluster = None
        self.ingest_document_id = None
        self.ingest_document = None

    def parse_args(self, args):
        """This method is intended to be overridden"""
        return args

    def runit(self, args):
        pass

    def write_load_job_to_files(self):
        """
        write all the documents in the document_map into files in the output_dir
        """
        try:
            pathlib.Path(self.output_dir).mkdir(parents=True, exist_ok=True)
            try:
                file_name = self.load_job_id + ".json"
                complete_file_name = pathlib.Path(self.output_dir) / file_name
                with pathlib.Path(complete_file_name).open("w", encoding="utf-8") as _f:
                    _f.write(json.dumps([self.load_spec["load_job_doc"]]))
            except Exception as _e:
                logger.info(
                    "process_file - trying write load_job: Got Exception - %s", str(_e)
                )
        except Exception as _e:
            logger.error(": *** Error writing load_job to files: %s***", str(_e))
            raise _e

    def build_load_job_doc(self, lineage):
        """
        This method will build a load_job document
        """
        # stream = os.popen("git rev-parse HEAD")
        # git_hash = stream.read().strip()
        git_hash = os.environ.get("COMMIT", "unknown")
        _document_id = (
            self.load_spec["ingest_document_ids"][0]
            if "ingest_document_ids" in self.load_spec
            else None
        )
        id_parts = _document_id.split(":")
        subset = id_parts[1]
        self.load_job_id = f"LJ:{subset}:{self.__module__}:{self.__class__.__name__}:{str(int(time.time()))}"
        lj_doc = {
            "id": self.load_job_id,
            "subset": subset,
            "type": "LJ",
            "lineageId": lineage,
            "script": __file__,
            "scriptVersion": git_hash,
            "loadSpec": self.spec_file,
            "note": "",
        }
        return lj_doc

    def close_cb(self):
        """
        close couchbase connection
        """
        if self.cluster:
            self.cluster.close()

    def connect_cb(self):
        """
        create a couchbase connection and maintain the collection and cluster objects.
        """
        logger.debug("%s: data_type_manager - Connecting to couchbase")
        # get a reference to our cluster

        try:
            timeout_options = ClusterTimeoutOptions(
                kv_timeout=dt.timedelta(seconds=25),
                query_timeout=dt.timedelta(
                    seconds=get_cb_timeout_seconds(self.cb_credentials)
                ),
            )
            options = ClusterOptions(
                PasswordAuthenticator(
                    self.cb_credentials["user"], self.cb_credentials["password"]
                ),
                timeout_options=timeout_options,
            )
            _attempts = 0
            while _attempts < 3:
                try:
                    self.cluster = Cluster(self.cb_credentials["host"], options)
                    break
                except CouchbaseException as _e:
                    time.sleep(5)
                    _attempts = _attempts + 1
            if _attempts == 3:
                raise CouchbaseException(
                    "Could not connect to couchbase after 3 attempts"
                )
            if "common_collection" not in self.cb_credentials:
                self.cb_credentials["common_collection"] = "COMMON"
            if "runtime_collection" not in self.cb_credentials:
                self.cb_credentials["runtime_collection"] = "RUNTIME"

            self.collection = self.cluster.bucket(
                self.cb_credentials["bucket"]
            ).collection(self.cb_credentials["collection"])
            self.common_collection = self.cluster.bucket(
                self.cb_credentials["bucket"]
            ).collection(self.cb_credentials["common_collection"])
            self.runtime_collection = self.cluster.bucket(
                self.cb_credentials["bucket"]
            ).collection(self.cb_credentials["runtime_collection"])
            # stash the credentials for the VxIngestManager - see NOTE at the top of this file.
            self.load_spec["cb_credentials"] = self.cb_credentials
            logger.info(
                "Couchbase connection success (pid=%s, thread=%s, tid=%s)",
                os.getpid(),
                threading.current_thread().name,
                threading.get_ident(),
            )
        except Exception as _e:
            logger.exception(
                "*** builder_common.CommonVxIngest Error in connect_cb *** %s", str(_e)
            )
            raise RuntimeError(
                "*** builder_common.CommonVxIngest Error when connecting to cb database: "
            ) from _e

    def get_file_list(
        self, df_query, directory, file_pattern, file_mask, first_last_params=None
    ):
        """This method accepts a file path (directory), a query statement (df_query),
        a file pattern (file_pattern), and a file mask (file_mask). It uses the df_query statement to retrieve a
        list of file {url:file_url, mtime:mtime} records from DataFile
        objects and compares the file names in the directory that match the file_pattern (using glob)
        to the file url list that is returned from the df_query. The glob pattern matches the entire path.
        It uses the file_mask to filter the file names that represent string date times. Any file names that are not in the returned url list are added and any files
        that are in the list but have newer mtime entries are also added.
        Args:
            df_query (string): this is a query statement that should return a list of {url:file_url, mtime:mtime}
            directory (string): The full path to a directory that contains files to be ingested
            file_pattern (string): A file glob pattern that matches the files desired.
            file-mask (string): A date-time format string that is applied to the file name only (not the path)
        Raises:
            Exception: general exception
        NOTE: The files are qualified by mtime, meaning that only files that are new or have been modified
        since the last ingestion and that meet the minimum age will be considered. The minimum age
        is configured with VXINGEST_MIN_FILE_AGE_HOURS and defaults to four hours. This delay
        is necessary because of potential delays in file system updates and to avoid ingesting files that are still being written.
        This can happen because the data transfer mechanism is out of our control and often partial files exist in the directory.
        """
        file_names = []
        try:
            logger.debug(
                "get_file_list called: directory=%s, pattern=%s, mask=%s, first_last_params=%s",
                directory,
                file_pattern,
                file_mask,
                first_last_params,
            )
            # it is possible to set a query option for scan consistency but it makes this operation really slow.
            # In actual operation the ingest will do a bulk insert and wait for a period of time before getting
            # around to processing another file. I think the risk of reprocessing a file because the DF record is
            # not fully persisted is small enough to not burden the ingest with a scan consistency check.
            # Things like tests or special ingest operations may need to wait for consistency. In that case do another query with
            # scan consistency set outside of this operation.
            result = self.cluster.query(df_query)
            df_elements = list(result)
            df_full_names = [element["url"] for element in df_elements]
            logger.debug(
                "get_file_list: Found %d previously ingested files in database",
                len(df_full_names),
            )
            # Handle if the directory is a URL or a local path
            if str(directory).startswith("http://") or str(directory).startswith(
                "https://"
            ):
                logger.debug(
                    "get_file_list: Directory is a URL, skipping local file glob."
                )
                return []  # handle this in the future
            elif str(directory).startswith("s3://"):
                return self._get_s3_file_list(
                    directory,
                    file_pattern,
                    file_mask,
                    first_last_params,
                    df_elements,
                )
            elif str(directory).startswith("file://"):
                # local file path with file:// prefix
                self.load_spec["input_data_path"] = pathlib.Path(
                    directory[7:]
                ).as_posix()
                directory = directory[7:]
            if not pathlib.Path(directory).exists():
                logger.error(
                    "get_file_list: Directory %s does not exist, skipping file glob.",
                    directory,
                )
                logger.debug(
                    "get_file_list: Directory path does not exist - no files can be found"
                )
                return []
            if pathlib.Path(directory).exists() and pathlib.Path(directory).is_dir():
                # the file list is sorted by getmtime so that the oldest files are processed first
                # Skip files that have not reached the configured minimum age.
                min_file_age_hours = get_min_file_age_hours()
                oldest_allowed_mtime = (
                    dt.datetime.now().timestamp() - min_file_age_hours * 3600
                )
                sort_function = os.path.getmtime if file_mask else str
                file_list = sorted(
                    pathlib.Path(directory).glob(file_pattern), key=sort_function
                )
                # Filter out files that are newer than the configured minimum age.
                file_list = [
                    file_path
                    for file_path in file_list
                    if file_path.stat().st_mtime < oldest_allowed_mtime
                ]
                logger.debug(
                    "get_file_list: Globbed %d files from directory %s using pattern %s",
                    len(file_list),
                    directory,
                    file_pattern,
                )
                for filename in file_list:
                    try:
                        try:
                            if file_mask:
                                # if the file_mask is defined then try to parse the filename
                                # according to the mask as a datetime
                                # it will throw a ValueError if it doesn't match
                                # the file_mask is applied to the filename only - not the pat
                                _dt = dt.datetime.strptime(filename.name, file_mask)
                                # if we get here then the file matched the mask
                                # check to see if this file is in the first_latst_params range
                                if first_last_params:
                                    first_epoch = first_last_params.get(
                                        "first_epoch", 0
                                    )
                                    last_epoch = first_last_params.get(
                                        "last_epoch", sys.maxsize
                                    )
                                    file_epoch = int(_dt.timestamp())
                                    if (
                                        file_epoch < first_epoch
                                        or file_epoch > last_epoch
                                    ):
                                        logger.debug(
                                            "get_file_list: File %s (epoch %d) is outside range [%d, %d], skipping",
                                            filename.name,
                                            file_epoch,
                                            first_epoch,
                                            last_epoch,
                                        )
                                        continue
                            else:
                                # no file mask so just accept the file
                                pass
                        except ValueError:
                            logger.debug(
                                "get_file_list: File %s does not match mask %s, skipping",
                                filename.name,
                                file_mask,
                            )
                            continue
                        # check to see if this file has already been ingested
                        # (if it is not in the df_full_names - add it)
                        if str(filename) not in df_full_names:
                            logger.debug(
                                "%s - File %s is added because it isn't in any datafile document",
                                self.__class__.__name__,
                                filename,
                            )
                            file_names.append(str(filename))
                        else:
                            # it was already processed so check to see if the mtime of the
                            # file is greater than the mtime in the database entry, if so then add it
                            df_entry = next(
                                element
                                for element in df_elements
                                if element["url"] == str(filename)
                            )
                            if int(filename.stat().st_mtime) > int(df_entry["mtime"]):
                                logger.debug(
                                    "%s - File %s is added because file mtime %s is greater than df mtime %s",
                                    self.__class__.__name__,
                                    filename,
                                    int(filename.stat().st_mtime),
                                    int(df_entry["mtime"]),
                                )
                                file_names.append(str(filename))
                            else:
                                logger.debug(
                                    "%s - File %s has already been processed and mtime is not greater than DF.mtime - not adding",
                                    self.__class__.__name__,
                                    filename,
                                )
                    except Exception as _e:
                        # don't care, it just means it wasn't a properly formatted file per the mask
                        continue
            if len(file_names) == 0:
                logger.info("get_file_list: No files to Process!")
            else:
                logger.debug(
                    "get_file_list: Found %d files to process: %s",
                    len(file_names),
                    file_names,
                )
            return file_names
        except Exception as _e:
            logger.error(
                "%s get_file_list Error: %s",
                self.__class__.__name__,
                str(_e),
            )
            return file_names

    def _get_s3_file_list(
        self, directory, file_pattern, file_mask, first_last_params, df_elements
    ):
        file_names = []
        try:
            parsed_url = urlsplit(str(directory))
            bucket = parsed_url.netloc
            prefix = parsed_url.path.lstrip("/")
            if prefix and not prefix.endswith("/"):
                prefix += "/"
            if not bucket:
                logger.error("get_file_list: Invalid S3 prefix %s", directory)
                return []

            df_entries_by_url = {entry["url"]: entry for entry in df_elements}
            min_file_age_hours = get_min_file_age_hours()
            oldest_allowed_mtime = (
                dt.datetime.now().timestamp() - min_file_age_hours * 3600
            )
            eligible_files = []
            s3_client = boto3.client("s3", config=Config(signature_version=UNSIGNED))
            paginator = s3_client.get_paginator("list_objects_v2")

            for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
                for item in page.get("Contents", []):
                    key = item["Key"]
                    relative_key = key.removeprefix(prefix)
                    file_path = pathlib.PurePosixPath(relative_key)
                    if key.endswith("/") or not self._s3_key_matches_pattern(
                        relative_key, file_pattern
                    ):
                        continue

                    modified_time = item["LastModified"].timestamp()
                    if modified_time >= oldest_allowed_mtime:
                        continue

                    if file_mask:
                        try:
                            file_time = dt.datetime.strptime(file_path.name, file_mask)
                        except ValueError:
                            continue
                        if first_last_params:
                            file_epoch = int(file_time.timestamp())
                            if file_epoch < first_last_params.get(
                                "first_epoch", 0
                            ) or file_epoch > first_last_params.get(
                                "last_epoch", sys.maxsize
                            ):
                                continue

                    s3_url = f"s3://{bucket}/{key}"
                    df_entry = df_entries_by_url.get(s3_url)
                    if df_entry is None or int(modified_time) > int(df_entry["mtime"]):
                        eligible_files.append((s3_url, modified_time))

            eligible_files.sort(key=lambda entry: entry[1] if file_mask else entry[0])
            file_names = [entry[0] for entry in eligible_files]

            logger.debug(
                "get_file_list: Found %d S3 files to process from %s using pattern %s",
                len(file_names),
                directory,
                file_pattern,
            )
        except Exception as _e:
            logger.error("get_file_list Error: %s", str(_e))
        return file_names

    @staticmethod
    def _s3_key_matches_pattern(relative_key, file_pattern):
        path = pathlib.PurePosixPath(relative_key)
        if file_pattern.startswith("**/") and (
            path.match(file_pattern) or path.match(file_pattern[3:])
        ):
            return True
        return ("/" in file_pattern or "/" not in relative_key) and path.match(
            file_pattern
        )

    def get_credentials(self, load_spec):
        """get credentials from a credentials file and puts them into the load_spec
        Args:
            load_spec (dict): [this is generated from the load spec file]
        Returns:
            [dict]: [the new load_spec with the credentials]
        """
        logger.debug("credentials filename is %s", self.credentials_file)
        try:
            # check for existence of file
            if not pathlib.Path(self.credentials_file).is_file():
                raise FileNotFoundError(
                    "*** credentials_file file "
                    + self.credentials_file
                    + " can not be found!"
                )
            with pathlib.Path(self.credentials_file).open(encoding="utf-8") as _f:
                _yaml_data = yaml.load(_f, yaml.SafeLoader)
            if _yaml_data is None:
                logger.error("*** Error: Credential file is empty or invalid YAML ***")
                raise ValueError("*** Credential file is empty or invalid YAML! ***")
            load_spec["cb_connection"] = {}
            load_spec["cb_connection"]["host"] = _yaml_data["cb_host"]
            load_spec["cb_connection"]["user"] = _yaml_data["cb_user"]
            load_spec["cb_connection"]["password"] = _yaml_data["cb_password"]
            load_spec["cb_connection"]["bucket"] = _yaml_data["cb_bucket"]
            load_spec["cb_connection"]["collection"] = _yaml_data["cb_collection"]
            load_spec["cb_connection"]["scope"] = _yaml_data["cb_scope"]
            load_spec["cb_connection"]["cb_timeout_seconds"] = get_cb_timeout_seconds(
                _yaml_data
            )
            return load_spec["cb_connection"]
        except (RuntimeError, TypeError, NameError, KeyError) as e:
            logger.error(f"*** Error reading credential file: {e} ***")
            raise RuntimeError(
                f"*** Parsing error(s) in load_spec file: {e} ***"
            ) from e

    def main(self):
        """run_ingest_threads main entry. Manages a set of VxIngestManagers for processing input files"""
        logger.info("PYTHONPATH: %s", os.environ["PYTHONPATH"])
        args = self.parse_args(sys.argv[1:])
        self.runit(vars(args))
        return
