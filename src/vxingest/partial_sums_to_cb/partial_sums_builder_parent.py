"""
Program Name: Class partialsums_builder.py
Contact(s): Randy Pierce
History Log:  Initial version
Copyright 2019 UCAR/NCAR/RAL, CSU/CIRES, Regents of the University of
Colorado, NOAA/OAR/ESRL/GSL
"""

import copy
import cProfile
import json
import logging
import re
from pathlib import Path
from pstats import Stats

from couchbase.exceptions import DocumentNotFoundException
from couchbase.search import GeoBoundingBoxQuery, SearchOptions

from vxingest.builder_common.builder import Builder
from vxingest.builder_common.builder_utilities import (
    convert_to_iso,
    get_geo_index,
    initialize_data_array,
)

# Get a logger with this module's name to help with debugging
logger = logging.getLogger(__name__)


class PartialSumsBuilder(Builder):
    """
    Parent class for PARTIALSUMS builders
    1) find all the stations for the region for this ingest (model and region)
    select raw geo from `{self.bucket}`.{self.scope}.{self.collection} where type="MD" and docType="station" and subset='METAR' and version='V01'
    Use the region metadata document....
    SELECT
        geo.bottom_right.lat as br_lat,
        geo.bottom_right.lon as br_lon,
        geo.top_left.lat as tl_lat,
        geo.top_left.lon as tl_lon
    FROM `{self.bucket}`.{self.scope}.{self.collection}
    WHERE type="MD" and docType="region" and subset='COMMON' and version='V01' and name="ALL_HRRR"
    use the bounding box to select stations for the region
    [
        {
            "bottom_right": {
            "lat": 21.7692,
            "lon": -61.7802
            },
            "top_left": {
            "lat": 52.3516,
            "lon": -126.5495
            }
        }
    ]
    SELECT name,
       geo.lat,
       geo.lon
    FROM `{self.bucket}`.{self.scope}.{self.collection}
    WHERE type="MD"
    AND docType="station"
    AND subset='METAR'
    AND version='V01'
    AND geo.lat BETWEEN 21.7692 and 52.3516
    AND geo.lon BETWEEN -126.5495 AND -61.7802

    This can be done with a join but it it is probably better to do it with two queries and code.
    This is the join.
    SELECT RAW s.name
    FROM `{self.bucket}`.{self.scope}.{self.collection} s
        JOIN `{self.bucket}`.{self.scope}.{self.collection} bb ON s.geo.lat BETWEEN bb.geo.bottom_right.lat AND bb.geo.top_left.lat
        AND s.geo.lon BETWEEN bb.geo.top_left.lon AND bb.geo.bottom_right.lon
    WHERE bb.type="MD"
        AND bb.docType="region"
        AND bb.subset='COMMON'
        AND bb.version='V01'
        AND bb.name="ALL_HRRR"
        AND s.type="MD"
        AND s.docType="station"
        AND s.subset='METAR'
        AND s.version='V01'
    2) find the minimum of the maximum valid times of corresponding PARTIALSUMS documents currently in the database.
    select raw min (METAR.fcstValidEpoch) from `{self.bucket}`.{self.scope}.{self.collection} where type="DD" and docType="obs" and subset='METAR' and version='V01'  limit 10
    3) find the maximum of the minimum valid times of the obs and corresponding models that are currently in the database. This is
    the data for ALL the stations. What delineates a region is the subset of station names that are in a region. This corresponds to a
    subset of the data portion of each model.
    select raw min (METAR.fcstValidEpoch) from `{self.bucket}`.{self.scope}.{self.collection} where type="DD" and docType="model" and subset='METAR' and version='V01' and model="HRRR_OPS"
    select raw min (METAR.fcstValidEpoch) from `{self.bucket}`.{self.scope}.{self.collection} where type="DD" and docType="obs" and subset='METAR' and version='V01'  limit 10
    4) using the minimum valid time and the domain station list query for model and obs pairs within the station list.
    5) iterate that batch of data by valid time and fcstLen creating corresponding PARTIALSUMS documents.

    Args:        load_spec (dict): the load spec for this builder
        ingest_document (dict): the ingest document for this builder

    Surface  Pressure Specifics:
        Surface pressure presents some unique challenges because it is not a direct field in
        the model data. It must be calculated using the hypsometric equation from the grib fields for temperature,
        relative humidity and geopotential height. The formula is...
        P = 1013.25 * (1 - (0.0065 * z) / (T + 0.0065 * z + 273.15))) ** 5.2561
        where z is the geopotential height and T is the temperature.
        The relative humidity is calculated from the dewpoint and the temperature with the formula...
        RH = 100 * (exp((17.625 * Td) / (243.04 + Td)) / exp((17.625 * T) / (243.04 + T)))
        where Td is the dewpoint and T is the temperature.

        Variable names in the templates:
        (Netcdf)              (Grib2)                       (Sums)
        Surface Pressure      Surface Pressure              Surface Pressure
        Surface Pressure      Normalized Surface Pressure   Normalized Surface Pressure
        Altimiter Pressure.   Mean Sea Level Pressure       Mean Sea Level Pressure

        For the OBS (Netcdf) the elevation is maintained in the station metadata.
        For the models elevation is contained in a set of model station documents
        that have a top level model name and are indexed by station name.
        These documents will resemble station metadata documents but will have an
        elevation field that is derived from the model data and is not necessarily
        the same as the elevation in the obs station metadata.
        The model station documents are populated by GribBuilder.

        For SUMS the Elevation is not kept.
    """

    def __init__(self, load_spec, ingest_document):
        # PARTIALSUMS builders do not init the ingest_document. That happens in build_document
        super().__init__(load_spec, ingest_document)

        self.load_spec = load_spec
        self.domain_stations = []
        self._region_bounds_cache = {}
        self._station_geo_metadata_cache = {}
        self._station_documents_cache = {}
        # PARTIALSUMS builder specific
        # These following need to be declared here but assigned in
        # build_document because each ingest_id might redifne them
        self.ingest_document = None
        self.template = None
        self.subset = None
        self.model = None
        self.region = None
        self.sub_doc_type = None
        self.variable = None
        self.model_elements_by_fcstValid_epoch = []
        self.model_data = {}  # used to stash each fcstValidEpoch model_data for the handlers
        self.obs_data = {}  # used to stash each fcstValidEpoch obs_data for the handlers
        self.obs_station_names = []  # used to stash sorted obs names for the handlers
        self.thresholds = None
        self.not_found_stations = set()
        self.not_found_station_count = 0
        self.bucket = None
        self.scope = None
        self.collection = None

    def _construct_obs_id(self, fve, obs_placeholder):
        """Construct observation ID using ingest document's model as authoritative source.
        Removes forecast length and replaces the model component with obs_placeholder.
        Args:
            fve: dict with 'id' and 'fcstLen' keys
            obs_placeholder: string to replace model with (e.g., "obs" or "OBS:prepbufr")
        Returns:
            observation document ID
        """
        # Remove fcstLen suffix
        model_id_no_len = re.sub(":" + str(fve["fcstLen"]) + "$", "", fve["id"])
        # Split the ID and replace the model component (position 3: DD:V01:SUBSET:MODEL:...)
        parts = model_id_no_len.split(":")
        if len(parts) >= 4:
            # Replace the model part (index 3) with obs_placeholder
            parts[3] = obs_placeholder
            return ":".join(parts)
        else:
            # Fallback to old regex behavior if structure is unexpected
            logger.warning(
                "%s: unexpected model id structure: %s, falling back to regex",
                self.__class__.__name__,
                model_id_no_len,
            )
            return re.sub(self.model, obs_placeholder, model_id_no_len)

    def derive_id(self, **kwargs):
        """
        This is a private method to derive a document id from the current station,
        substituting *values from the corresponding grib fields as necessary. A *field
        represents a direct substitution and a &function|params...
        represents a handler function. There is a kwargs because different builders may
        require a different argument list.
        Args:
            template_id (string): this is an id template string
        Returns:
            [string]: The processed id with substitutions made for elements in the id template
        """
        try:
            template_id = kwargs["template_id"]
            level = kwargs.get("level")
            parts = template_id.split(":")
            new_parts = []
            for part in parts:
                if part.startswith("&"):
                    value = str(self.handle_named_function(part, level=level))
                else:
                    if part.startswith("*"):
                        value = str(self.translate_template_item(part, level=level))
                    else:
                        value = str(part)
                new_parts.append(value)
            new_id = ":".join(new_parts)
            return new_id
        except Exception as _e:
            logger.exception("PARTIALSUMSBuilder.derive_id")
            return None

    def translate_template_item(self, variable, level=None):
        """This method translates template replacements (*item or *item1*item2).
        It can translate keys or values.
        Args:
            variable ([object]): a value from the template - should be a variable or a constant
        Returns:
            [string]: It returns a value
        """
        replacements = []
        try:
            if isinstance(variable, str):
                replacements = variable.split("*")[1:]
            # this is a literal, doesn't need to be returned
            if len(replacements) == 0:
                return variable
            # pre assign these in case it isn't a replacement - makes it easier
            value = variable
            if len(replacements) > 0:
                for _ri in replacements:
                    value = self.model_data[_ri]
                    # convert each station value to iso if necessary
                    if _ri.startswith("{ISO}"):
                        value = variable.replace("*" + _ri, convert_to_iso(value))
                    else:
                        value = variable.replace("*" + _ri, str(value))
            return value
        except Exception as _e:
            logger.error(
                "PartialSumsBuilder.translate_template_item: Exception  error: %s",
                str(_e),
            )
            return None

    def handle_document(self, level=None):
        """
        This routine processes the complete document matching template items to
        the self.modelData and self.obsData
        :return: The modified document_map
        """

        try:
            new_document = copy.deepcopy(self.template)
            if self.domain_stations is None:
                return
            station_data_size = len(self.domain_stations)
            if station_data_size == 0:
                return
            # make a copy of the template, which will become the new document
            # once all the translations have occured
            new_document = initialize_data_array(new_document)
            if level is not None:
                new_document["level"] = level
            for key in self.template:
                if key == "data":
                    new_document = self.handle_data(doc=new_document, level=level)
                    continue
                new_document = self.handle_key(new_document, key, level=level)
            if new_document.get("data") is None:
                logger.info(
                    "PartialSumsBuilder.handle_document - no matched data for level %s",
                    level,
                )
                return
            # put document into document map
            if new_document["id"]:
                logger.info(
                    "PARTIALSUMSBuilder.handle_document - adding document %s",
                    new_document["id"],
                )
                self.document_map[new_document["id"]] = new_document
            else:
                logger.info(
                    "PartialSumsBuilder.handle_document - cannot add document with key %s",
                    str(new_document["id"]),
                )
        except Exception as _e:
            logger.error(
                "%s PartialSumsBuilder.handle_document: Exception instantiating builder:  error %s",
                self.__class__.__name__,
                str(_e),
            )
            raise _e

    def handle_key(self, doc, key, level=None):
        """
        This routine handles keys by substituting
        the data that correspond to the key into the values
        in the template that begin with *
        :param doc: the current document
        :param station: The current station
        :param _key: A key to be processed, This can be a key to a primitive,
        or to another dictionary, or to a named function
        """

        try:
            if key == "id":
                an_id = self.derive_id(template_id=self.template["id"], level=level)
                if an_id not in doc:
                    doc["id"] = an_id
                return doc
            if key == "level" and level is not None:
                doc[key] = level
                return doc
            if isinstance(doc[key], dict):
                # process an embedded dictionary
                tmp_doc = copy.deepcopy(self.template[key])
                for sub_key in tmp_doc:
                    tmp_doc = self.handle_key(
                        tmp_doc, sub_key, level=level
                    )  # recursion
                doc[key] = tmp_doc
            if (
                not isinstance(doc[key], dict)
                and isinstance(doc[key], str)
                and doc[key].startswith("&")
            ):
                doc[key] = self.handle_named_function(doc[key], level=level)
            else:
                doc[key] = self.translate_template_item(doc[key], level=level)
            return doc
        except Exception as _e:
            logger.exception(
                "%s PartialSumsBuilder.handle_key: Exception in builder",
                self.__class__.__name__,
            )
        return doc

    def handle_named_function(self, named_function_def, level=None):
        """
        This method processes a named function entry from a template.
        Args:
        _named_function_def ([string]): this can be either a template key or a template value.
        The _named_function_def looks like "&named_function|*field1,*field2,*field3..."
        where named_function is the literal function name of a defined function.
        The name of the function and the function parameters are seperated by a "|" and
        the parameters are seperated by a ','.
        It is expected that field1, field2, and field3 etc are all valid variable names.
        Each field will be translated from the data into value1, value2 etc.
        The method "named_function" will be called like...
        named_function({field1:value1, field2:value2, ... fieldn:valuen}) and the return value from named_function
        will be substituted into the document.
        station ([string]) the station name being processed.
        Returns:
            [string]: processed template item
        """
        func = None
        replace_with = None
        try:
            parts = named_function_def.split("|")
            func = parts[0].replace("&", "")
            params = []
            if len(parts) > 1:
                if parts[1][0] == "{":
                    params = json.loads(
                        parts[1].replace("'", '"')
                    )  # json loads requires double quotes around key/val strings
                else:
                    params = parts[1].split(",")
            if isinstance(params, dict):
                dict_params = params.copy()
            else:
                dict_params = {}
                for _p in params:
                    # be sure to slice the * off of the front of the param
                    # translate_template_item returns an array of tuples - value,interp_value, one for each station
                    # ordered by domain_stations.
                    if _p[0] == "&" or _p[0] == "*":
                        dict_params[_p[1:]] = self.translate_template_item(
                            _p, level=level
                        )
                    else:
                        dict_params[_p] = self.translate_template_item(_p, level=level)
            if level is not None:
                dict_params["level"] = level
            # call the named function using getattr
            replace_with = getattr(self, func)(dict_params)
        except Exception as _e:
            logger.exception(
                "%s handle_named_function: %s params %s: Exception instantiating builder:",
                self.__class__.__name__,
                func,
                params,
            )
        return replace_with

    def handle_fcstValidEpochs(self):
        """iterate through all the fcstValidEpochs for which we have both model data and observation data.
        For each entry in the data section, i.e for each station build a data element that
        has model and observation data, then handle the document.
        """
        try:
            _obs_data = {}
            for fve in self.model_elements_by_fcstValid_epoch:
                logger.info("handling fcstValidEpochs: %s", fve)
                try:
                    self.obs_data = {}
                    self.obs_station_names = []
                    try:
                        match self.subset:
                            case "RAOB":
                                self.domain_stations = list(
                                    self._get_station_documents()
                                )
                            case "METAR":
                                # get_stations_for_region_by_geosearch is broken for geo losts untill late 2022
                                # full_station_name_list = self.get_stations_for_region_by_geosearch(self.region, fve)
                                full_station_name_list = (
                                    self.get_stations_for_region_by_sort(
                                        self.region, fve["fcstValidEpoch"]
                                    )
                                )
                                self.domain_stations = full_station_name_list
                            case _:
                                raise ValueError(f"Unsupported subset: {self.subset}")
                    except Exception as _e:
                        logger.error(
                            "%s: Exception with builder build_document: error: %s",
                            self.__class__.__name__,
                            str(_e),
                        )

                    # construct obs_id using ingest document's model as authoritative source
                    match self.subset:
                        case "RAOB":
                            obs_id = self._construct_obs_id(fve, "OBS:prepbufr")
                        case "METAR":
                            obs_id = self._construct_obs_id(fve, "obs")
                        case _:
                            raise ValueError(
                                f"Unsupported subset: {self.subset} cannot determine obs id"
                            )
                    logger.debug("Looking up model document: %s", fve["id"])
                    try:
                        # Use a singleton to avoid redundant gets for the same model doc
                        if (
                            not hasattr(self, "_model_doc_singleton")
                            or self._model_doc_singleton.get("id") != fve["id"]
                        ):
                            _model_doc = self.load_spec["collection"].get(fve["id"])
                            self._model_doc_singleton = {
                                "id": fve["id"],
                                "doc": _model_doc,
                            }
                        else:
                            _model_doc = self._model_doc_singleton["doc"]
                        self.model_data = _model_doc.content_as[dict]
                        if not self.model_data["data"]:
                            logger.info(
                                "%s handle_fcstValidEpochs: model document %s has no data! ",
                                self.__class__.__name__,
                                fve["id"],
                            )
                            continue
                    except DocumentNotFoundException:
                        logger.info(
                            "%s handle_fcstValidEpochs: model document %s was not found! ",
                            self.__class__.__name__,
                            fve["id"],
                        )
                    except Exception as _e:
                        logger.error(
                            "%s Error getting model document: %s",
                            self.__class__.__name__,
                            str(_e),
                        )

                    logger.debug("Looking up observation document: %s", obs_id)
                    try:
                        # I don't really know how I can get here with _obs_data AND
                        # _obs_data['id'] != obs_id and still no self.obs_data
                        # but it does happen and it results in documents
                        # that have 0 hits, misses, false_alarms etc
                        # It might be from duplicate ids but it must be handled
                        # so  "or not self.obs_data"
                        if (
                            not _obs_data
                            or (_obs_data["id"] != obs_id)
                            or not self.obs_data
                        ):
                            if (
                                not hasattr(self, "_obs_doc_singleton")
                                or self._obs_doc_singleton.get("id") != obs_id
                            ):
                                _obs_doc = self.load_spec["collection"].get(obs_id)
                                self._obs_doc_singleton = {
                                    "id": obs_id,
                                    "doc": _obs_doc,
                                }
                            else:
                                _obs_doc = self._obs_doc_singleton["doc"]
                            _obs_data = _obs_doc.content_as[dict]
                            if not _obs_data["data"]:
                                logger.info(
                                    "%s handle_fcstValidEpochs: obs document %s has no data! ",
                                    self.__class__.__name__,
                                    obs_id,
                                )
                                continue
                            for key in _obs_data["data"]:
                                self.obs_data[key] = _obs_data["data"][key]
                                self.obs_station_names.append(key)
                            self.obs_station_names.sort()
                        self.handle_document()
                    except DocumentNotFoundException:
                        logger.debug(
                            "%s handle_fcstValidEpochs: obs document %s was not found! ",
                            self.__class__.__name__,
                            fve["id"],
                        )
                except Exception as _e:
                    logger.exception(
                        "%s problem getting obs document: %s",
                        self.__class__.__name__,
                        str(_e),
                    )

        except Exception as _e:
            logger.error(
                "%s handle_fcstValidEpochs: Exception instantiating builder:  error: %s",
                self.__class__.__name__,
                str(_e),
            )

    def build_document(self, queue_element):
        """
        This is the entry point for the partialsumsBuilders from the ingestManager.
        These documents are id'd by model, region, fcstValidEpoch and fcstLen. The data section is a map
        each element of which contains a sum value keyed by a variable name. The values are the
        {
            "num_recs": # matched pairs,
            "sum_obs": sum of all the observation values for each matched pair,
            "sum_model": sum of all the model values for each matched pair,
            "sum_diff": sum of all variables differences, obs-model,
            "sum2_diff": sum of all variable differences squared, obs-model,
        }

        1) get stations from couchbase and filter them so that we retain only the ones for this models region
        2) get the latest fcstValidEpoch for the partialsums's for this model and region (unfiltered - from the top level model field).
        3) get the intersection of the fcstValidEpochs that correspond for this model and the obs
        for all fcstValidEpochs greater than the first partialsums (unfiltered - from the top level model field).
        4) if we have asked for profiling go ahead and do it
        5) iterate the fcstValidEpochs an get the models and obs for each fcstValidEpoch
        6) Within the fcstValidEpoch loop iterate the model fcstLen's and handle a document for each
        fcstValidEpoch and fcstLen. This will result in a document for each fcstLen within a fcstValidEpoch.
        5) and 6) are enclosed in the handle_document()
        """

        try:
            # don't read model/obs data that VxImporter may still be writing
            logger.info("waiting for import lock to free")
            self.wait_for_import_lock()
            logger.info("importer lock free - continuing")
            # reset the builders document_map for a new file
            self.initialize_document_map()
            self.not_found_station_count = 0
            # PARTIALSUMS builder specific
            self.domain_stations = []
            # queue_element is an ingest document id
            # get the ingest document

            self.ingest_document = self.load_spec["ingest_documents"][queue_element]
            self.model = self.ingest_document["model"]
            self.template_model = self.ingest_document["template"].get(
                "model", self.model
            )
            self.region = self.ingest_document["region"]
            self.sub_doc_type = self.ingest_document["subDocType"]
            self.variable = self.ingest_document["subDocType"].lower()
            self.subset = self.ingest_document["subset"]
            self.template = self.ingest_document["template"]
            self.bucket = self.load_spec["cb_connection"]["bucket"]
            self.scope = self.load_spec["cb_connection"]["scope"]
            self.collection = self.load_spec["cb_connection"]["collection"]
            logger.info(
                "%s.build_document queue_element:%s model:%s region:%s variable:%s subset:%s",
                self.__class__.__name__,
                queue_element,
                self.model,
                self.region,
                self.variable,
                self.subset,
            )

            # get the first and last fcstValidEpoch for the {self.subset} OBS.
            # This qualifies the allowed range of fcstValidEpochs that will be processed. These are unfiltered.
            # NOTE: dataVersion is only valid for METAR
            data_version_clause = ""
            if {self.subset} == "METAR":
                data_version_clause = 'AND dataVersion = "1.0.1"'

            stmnt = f"""select MAX({self.subset}.fcstValidEpoch) maxObsEpoch, MIN({self.subset}.fcstValidEpoch) minObsEpoch
                        FROM `{self.bucket}`.{self.scope}.{self.collection}
                        WHERE type="DD"
                        AND subset='{self.subset}'
                        AND version="V01"
                        AND docType="obs"
                        {data_version_clause}
            """
            try:
                result = list(self.load_spec["cluster"].query(stmnt, read_only=True))
            except Exception as e:
                logger.info(
                    "%s.build_document Exception: %s, query: %s",
                    self.__class__.__name__,
                    e,
                    stmnt,
                )
                return self.get_document_map()
            if not result:
                logger.info(
                    "%s.build_document no obs epoch rows returned for model:%s subset:%s",
                    self.__class__.__name__,
                    self.model,
                    self.subset,
                )
                return self.get_document_map()
            minObs_fcst_valid_epochs = result[0]["minObsEpoch"]
            maxObs_fcst_valid_epochs = result[0]["maxObsEpoch"]
            if minObs_fcst_valid_epochs is None or maxObs_fcst_valid_epochs is None:
                logger.info(
                    "%s.build_document no obs epoch bounds available for model:%s subset:%s",
                    self.__class__.__name__,
                    self.model,
                    self.subset,
                )
                return self.get_document_map()

            # get the first and last fcstValidEpoch for the model for which this SUMS will be derived. This is unfiltered
            # so it uses the top level model field in the ingest document.
            stmnt = f"""SELECT MAX({self.subset}.fcstValidEpoch) maxModelEpoch, MIN({self.subset}.fcstValidEpoch) minModelEpoch
                        FROM `{self.bucket}`.{self.scope}.{self.collection}
                        WHERE type="DD"
                        AND subset='{self.subset}'
                        AND version="V01"
                        AND docType="model"
                        AND model= '{self.model}'
                """
            try:
                result = list(self.load_spec["cluster"].query(stmnt, read_only=True))
            except Exception as e:
                logger.info(
                    "%s.build_document Exception: %s, query: %s",
                    self.__class__.__name__,
                    e,
                    stmnt,
                )
                return self.get_document_map()
            if not result:
                logger.info(
                    "%s.build_document no model epoch rows returned for model:%s subset:%s",
                    self.__class__.__name__,
                    self.model,
                    self.subset,
                )
                return self.get_document_map()
            minModel_fcst_valid_epochs = result[0]["minModelEpoch"]
            maxModel_fcst_valid_epochs = result[0]["maxModelEpoch"]
            if minModel_fcst_valid_epochs is None or maxModel_fcst_valid_epochs is None:
                logger.info(
                    "%s.build_document no model epoch bounds available for model:%s subset:%s",
                    self.__class__.__name__,
                    self.model,
                    self.subset,
                )
                return self.get_document_map()

            # determine the minimum and maximum fcstValidEpochs that can be processed.
            # This is the earliest and latest fcstValidEpoch for which there are both obs and model data for this model. This is unfiltered.
            minAllowed_fcst_valid_epochs = max(
                minObs_fcst_valid_epochs,
                minModel_fcst_valid_epochs,
            )
            maxAllowed_fcst_valid_epochs = min(
                maxObs_fcst_valid_epochs, maxModel_fcst_valid_epochs
            )
            # If there is a minimum and maximum fcstValidEpoch specified in the ingest_document
            # then allow those values to override the range of fcstValidEpochs derived from the database
            # that will be processed.
            if (
                "first_last_params" in self.load_spec
                and "first_epoch" in self.load_spec["first_last_params"]
                and "last_epoch" in self.load_spec["first_last_params"]
            ):
                min_valid_epochs = max(
                    minAllowed_fcst_valid_epochs,
                    self.load_spec["first_last_params"]["first_epoch"],
                )
                max_valid_epochs = min(
                    maxAllowed_fcst_valid_epochs,
                    self.load_spec["first_last_params"]["last_epoch"],
                )
            else:
                min_valid_epochs = minAllowed_fcst_valid_epochs
                max_valid_epochs = maxAllowed_fcst_valid_epochs

            if min_valid_epochs > max_valid_epochs:
                logger.info(
                    "%s.build_document no overlapping epoch range for model:%s region:%s subset:%s",
                    self.__class__.__name__,
                    self.model,
                    self.region,
                    self.subset,
                )
                return self.get_document_map()

            # Get the latest fcstValidEpoch for SUMS currently in the database for this template model and region. This might be filtered
            # so it uses the template['model'] field.
            # It is bounded by the min_valid_epochs and max_valid_epochs derived above.
            # If there are no SUMS for this model and region in the database it will be min_valid_epochs.
            stmnt = f"""SELECT RAW MAX({self.subset}.fcstValidEpoch)
                    FROM `{self.bucket}`.{self.scope}.{self.collection}
                    WHERE type='DD'
                    AND docType='SUMS'
                    AND subDocType='{self.sub_doc_type}'
                    AND model='{self.template_model}'
                    AND region='{self.region}'
                    AND version='V01'
                    AND subset='{self.subset}'
                    AND fcstValidEpoch >= {min_valid_epochs}
                    AND fcstValidEpoch <= {max_valid_epochs}"""
            try:
                max_partialsums_fcst_valid_epochs_result = list(
                    self.load_spec["cluster"].query(stmnt, read_only=True)
                )
            except Exception as e:
                logger.info(
                    "%s.build_document Exception: %s, query: %s",
                    self.__class__.__name__,
                    e,
                    stmnt,
                )
                return self.get_document_map()
            # if there are SUMS for this model and region then get the max epoch from the query
            max_partialsums_fcst_valid_epochs = (
                max_partialsums_fcst_valid_epochs_result[0]
                if max_partialsums_fcst_valid_epochs_result
                and max_partialsums_fcst_valid_epochs_result[0] is not None
                else min_valid_epochs
            )
            # Get the intersection of the model fcstValidEpochs that correspond for this
            # ingest model and the obs for all fcstValidEpochs greater than the max_partialsums_fcst_valid_epochs
            # and less than the max_valid_epochs.
            # This could be done with implicit join but this seems to be faster with two queries when the results are large.
            # get the model fcstValidEpochs (models don't have regions) that are > the last partial_sums epoch
            # for the lower boundary use the max_partialsums_fcst_valid_epochs derived above.
            _tmp_model_fve = []
            try:
                stmnt = f"""SELECT fve.fcstValidEpoch, fve.fcstLen, meta().id
                        FROM `{self.bucket}`.{self.scope}.{self.collection} fve
                        WHERE fve.type='DD'
                            AND fve.docType='model'
                            AND fve.model='{self.model}'
                            AND fve.version='V01'
                            AND fve.subset='{self.subset}'
                            AND fve.fcstValidEpoch >= {max_partialsums_fcst_valid_epochs}
                            AND fve.fcstValidEpoch <= {max_valid_epochs}
                        ORDER BY fve.fcstValidEpoch, fve.fcstLen"""
                result = self.load_spec["cluster"].query(stmnt, read_only=True)
                _tmp_model_fve = list(result)
            except Exception as e:
                logger.info(
                    "%s.build_document Exception: %s, query: %s",
                    self.__class__.__name__,
                    e,
                    stmnt,
                )

            # get the obs fcstValidEpochs (obs don't have regions) that are > the last partialsums epoch
            _tmp_obs_fve = []
            try:
                stmnt = f"""SELECT raw obs.fcstValidEpoch
                            FROM `{self.bucket}`.{self.scope}.{self.collection} obs
                            WHERE obs.type='DD'
                                AND obs.docType='obs'
                                AND obs.version='V01'
                                AND obs.subset='{self.subset}'
                                AND obs.fcstValidEpoch >= {max_partialsums_fcst_valid_epochs}
                                AND obs.fcstValidEpoch <= {max_valid_epochs}
                        ORDER BY obs.fcstValidEpoch"""
                logger.debug("build_document start query %s", stmnt)
                result1 = self.load_spec["cluster"].query(stmnt, read_only=True)
                _tmp_obs_fve = list(result1)
                logger.debug("build_document finished query %s", stmnt)
            except Exception as e:
                logger.info(
                    "%s.build_document Exception: %s, query: %s",
                    self.__class__.__name__,
                    e,
                    stmnt,
                )

            # this will give us a list of {fcstValidEpoch:fve, fcslLen:fl, id:an_id}
            # where we know that each entry has a corresponding valid observation
            for fve in _tmp_model_fve:
                if (
                    fve["fcstValidEpoch"] in _tmp_obs_fve
                    and fve not in self.model_elements_by_fcstValid_epoch
                ):
                    self.model_elements_by_fcstValid_epoch.append(fve)

            # if we have asked for profiling go ahead and do it

            if self.do_profiling:
                with cProfile.Profile() as _pr:
                    # process the fcstValidEpochs with profiling
                    self.handle_fcstValidEpochs()
                    with Path("profiling_stats.txt").open(
                        "w", encoding="utf-8"
                    ) as stream:
                        stats = Stats(_pr, stream=stream)
                        stats.strip_dirs()
                        stats.sort_stats("time")
                        stats.dump_stats("profiling_stats.prof")
                        stats.print_stats()
            else:
                # process the model_elements_by_fcstValid_epoch without profiling
                self.handle_fcstValidEpochs()

            logger.info(
                "There were %s stations not found", self.not_found_station_count
            )
            document_map = self.get_document_map()
            return document_map
        except Exception as _e:
            logger.error(
                "%s: Exception with builder build_document: error: %s for element %s",
                self.__class__.__name__,
                str(_e),
                queue_element,
            )
            return {}

    def get_stations_for_region_by_geosearch(self, region_name):
        # NOTE: this is currently broken because we have to modify this query to
        # work with the data model that has data elements as a MAP indexed by station name
        """Using a geosearh return all the stations within the defined region
        Args:
            region_name (string): the name of the region.
        Returns:
            list: the list of stations within this region
        """
        try:
            stmnt = f"""SELECT
                    geo.bottom_right.lat as br_lat,
                    geo.bottom_right.lon as br_lon,
                    geo.top_left.lat as tl_lat,
                    geo.top_left.lon as tl_lon
                    FROM `{self.bucket}`.{self.scope}.{self.collection}
                    WHERE type='MD'
                    and docType='region'
                    and subset='COMMON'
                    and version='V01'
                    and name='{region_name}'"""
            result = self.load_spec["cluster"].query(stmnt, read_only=True)
            _boundingbox = list(result)[0]
            _domain_stations = []
            _result1 = self.load_spec["cluster"].search_query(
                "station_geo",
                GeoBoundingBoxQuery(
                    top_left=(_boundingbox["tl_lon"], _boundingbox["tl_lat"]),
                    bottom_right=(_boundingbox["br_lon"], _boundingbox["br_lat"]),
                    field="geo",
                ),
                SearchOptions(fields=["name"], limit=10000),
            )
            for elem in list(_result1):
                _domain_stations.append(elem.fields["name"])
            _domain_stations.sort()
            blacklisted_station_ids = self._get_blacklisted_station_ids()
            return [
                station
                for station in _domain_stations
                if station not in blacklisted_station_ids
            ]
        except Exception as _e:
            logger.error(
                "%s: Exception with builder: error: %s",
                self.__class__.__name__,
                str(_e),
            )
            return []

    def get_legacy_stations_for_region(self, region_name):  # @UnusedVariable
        """Using the corresponding legacy list from a document return all the stations within the defined region
        NOTE: this has nothing to do with "_LEGACY" subset obs or PARTIALSUMS's.
        Args:
            region_name (string): the name of the region.
        Returns:
            list: the list of stations within this region
        """
        try:
            classic_station_id = "MD-TEST:V01:CLASSIC_STATIONS:" + region_name
            doc = self.load_spec["collection"].get(classic_station_id.strip())
            classic_stations = doc.content_as[dict]["stations"]
            classic_stations.sort()
            blacklisted_station_ids = self._get_blacklisted_station_ids()
            return [
                station
                for station in classic_stations
                if station not in blacklisted_station_ids
            ]
        except Exception as _e:
            logger.error(
                "%s: Exception with builder: error: %s",
                self.__class__.__name__,
                str(_e),
            )
            return []

    def get_stations_for_region_by_sort(
        self, region_name, valid_epoch
    ):  # @UnusedVariable
        """Using a lat/lon filter return all the stations within the defined region
            THAT HAVE A VALID ELEVATION. This is necessary
            because the partialsums builders may need to calculate normalized pressure
            from elevation and temperature and if we have stations with no elevation
            we can't properly calculate normalized pressure.
        Args:
            region_name (string): the name of the region.
        Returns:
            list: the list of stations within this region
        """
        # get the bounding box for this region
        try:
            _boundingbox = self._get_region_bounds(region_name)
            _domain_stations = []
            for row in self._get_station_geo_metadata():
                geo_index = get_geo_index(valid_epoch, row["geo"])
                rlat = row["geo"][geo_index]["lat"]
                bb_br_lat = _boundingbox["br_lat"]
                bb_tl_lat = _boundingbox["tl_lat"]

                rlon = (
                    row["geo"][geo_index]["lon"]
                    if row["geo"][geo_index]["lon"] <= 180
                    else row["geo"][geo_index]["lon"] - 360
                )
                bb_br_lon = (
                    _boundingbox["br_lon"]
                    if _boundingbox["br_lon"] <= 180
                    else _boundingbox["br_lon"] - 360
                )
                bb_tl_lon = (
                    _boundingbox["tl_lon"]
                    if _boundingbox["tl_lon"] <= 180
                    else _boundingbox["tl_lon"] - 360
                )
                # Exclude stations without usable elevation for partial sums.
                if (
                    rlat >= bb_br_lat
                    and rlat <= bb_tl_lat
                    and rlon >= bb_tl_lon
                    and rlon <= bb_br_lon
                    and "elev" in row["geo"][geo_index]
                    and row["geo"][geo_index]["elev"] is not None
                    and row["geo"][geo_index]["elev"] != 9999
                ):
                    _domain_stations.append(row["name"])
            _domain_stations.sort()
            blacklisted_station_ids = self._get_blacklisted_station_ids()
            return [
                station
                for station in _domain_stations
                if station not in blacklisted_station_ids
            ]
        except Exception as _e:
            logger.error(
                "%s: Exception with builder: error: %s",
                self.__class__.__name__,
                str(_e),
            )
            return None

    def _get_region_bounds(self, region_name):
        if region_name not in self._region_bounds_cache:
            stmnt = f"""SELECT  geo.bottom_right.lat as br_lat,
                    geo.bottom_right.lon as br_lon,
                    geo.top_left.lat as tl_lat,
                    geo.top_left.lon as tl_lon
                    FROM `{self.bucket}`.{self.scope}.{self.collection}
                    WHERE type='MD'
                    and docType='region'
                    and subset='COMMON'
                    and version='V01'
                    and name='{region_name}'"""
            result = list(self.load_spec["cluster"].query(stmnt, read_only=True))
            self._region_bounds_cache[region_name] = result[0]
        return self._region_bounds_cache[region_name]

    def _get_station_geo_metadata(self):
        if self.subset not in self._station_geo_metadata_cache:
            stmnt = f"""SELECT
                    geo, name
                    from `{self.bucket}`.{self.scope}.{self.collection}
                    where type='MD'
                    and docType='station'
                    and subset='{self.subset}'
                    and version='V01'"""
            result = self.load_spec["cluster"].query(stmnt, read_only=True)
            self._station_geo_metadata_cache[self.subset] = list(result)
        blacklisted_station_ids = self._get_blacklisted_station_ids()
        return [
            row
            for row in self._station_geo_metadata_cache[self.subset]
            if row["name"] not in blacklisted_station_ids
        ]

    def _get_station_documents(self):
        if self.subset not in self._station_documents_cache:
            stmnt = f"""SELECT {self.subset}.*
                    FROM `{self.bucket}`.{self.scope}.{self.collection}
                    WHERE type = 'MD'
                    AND docType = 'station'
                    AND subset = '{self.subset}'
                    AND version = 'V01';"""
            result = self.load_spec["cluster"].query(stmnt)
            self._station_documents_cache[self.subset] = list(result)
        blacklisted_station_ids = self._get_blacklisted_station_ids()
        if not blacklisted_station_ids:
            return self._station_documents_cache[self.subset]
        return [
            row
            for row in self._station_documents_cache[self.subset]
            if str(row["wmoid"]) not in blacklisted_station_ids
        ]
