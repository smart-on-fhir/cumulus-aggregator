"""Lambda for running and caching query results"""

import json
import os

import awswrangler
import boto3

from shared import decorators, enums, functions


def _upsert_user_col_descriptions(data_dict, col_dict, package_name) -> dict:
    """Handle the merging of user defined data and athena dervied column types

    This function does the following:
        - Creates a list of columns for a data package from athena, with counts and types
        - If a user has defined a data dictionary entry for that column, add those keys to
          the column
        - If a user has defined an override that matches the requested package, then apply
          any keys over the defaults from the data dictionary

    param data_dict: The user-defined data dictionary from a manifest
    param col_dict: The column types dict cached from athena
    param package_name: the requested resource to look up
    """
    for col_name in col_dict["columns"]:
        if col_name != "cnt":
            col_dict["columns"][col_name]["type"] = "unspecified"
        # Then, for every bit of user defined metadata, we'll overwrite the column
        # definition with the user defined data
        if data_dict_col := data_dict.get(col_name, {}):
            for k, v in data_dict_col.items():
                if k == "overrides":
                    continue
                col_dict["columns"][col_name][k] = v
            if overrides := data_dict_col.get("overrides"):
                if override := overrides.get(package_name):
                    for k, v in override.items():
                        col_dict["columns"][col_name][k] = v
    return col_dict


def cache_data_packages(s3_client, s3_bucket_name: str, db: str):
    """Creates a cache of data package metadata information"""
    df = awswrangler.athena.read_sql_query(
        (
            f"SELECT table_name FROM information_schema.tables "  # noqa: S608
            f"WHERE table_schema = '{db}'"  # nosec
        ),
        database=db,
        s3_output=f"s3://{s3_bucket_name}/awswrangler",
        workgroup=os.environ.get("WORKGROUP_NAME"),
    )
    # this filters out system tables
    existing_data_packages = df[df["table_name"].str.contains("__")].iloc[:, 0]

    # We're going to create caches from two sources:
    # - any uploaded study manifests
    # - any columns we've detected in the aggregator database

    # We'll do the manifest first. We're prepping this for the studies endpoint,
    # which is hierarchical. so it will be easier to navigate when updating the
    # data packages later
    manifest_keys = functions.get_s3_keys(
        s3_bucket_name=s3_bucket_name, prefix=enums.BucketPath.MANIFEST.value, s3_client=s3_client
    )
    manifest_keys = [x for x in manifest_keys if x.endswith(".json")]
    manifest_metadata = {}
    for key in manifest_keys:
        manifest = functions.parse_s3_key(key)
        if manifest.study not in manifest_metadata.keys():
            manifest_metadata[manifest.study] = {}
        manifest_metadata[manifest.study][manifest.version] = functions.get_s3_json_as_dict(
            bucket=s3_bucket_name, key=key, s3_client=s3_client
        )
        # export steps may have table descriptions in them, so we'll scan through
        # to add any we might find, and then drop the build stages entirely.
        manifest_metadata[manifest.study][manifest.version]["tables"] = {}
        for actions in (
            manifest_metadata[manifest.study][manifest.version].get("stages", {}).values()
        ):
            for action in actions:
                for table in action.get("tables", []):
                    if isinstance(table, str):
                        manifest_metadata[manifest.study][manifest.version]["tables"]["name"] = (
                            table
                        )
                    else:
                        for k, v in table.items():
                            manifest_metadata[manifest.study][manifest.version]["tables"][k] = v
        manifest_metadata[manifest.study][manifest.version].pop("stages", None)

    # now we're going to load up the column dict, and cross pollinate this with the manifest
    # metadata. we want to do the following:
    # - for each column in column types, append the data dict keys if they exist
    # - after this, update each column in the sites dict to include columns not mentioned
    #   in the data dictionary
    column_types = functions.get_s3_json_as_dict(
        os.environ.get("BUCKET_NAME"),
        f"{enums.BucketPath.META.value}/{enums.JsonFilename.COLUMN_TYPES.value}.json",
    )
    dp_details = []
    aggregate_files = functions.get_s3_keys(
        s3_client, s3_bucket_name, enums.BucketPath.AGGREGATE.value
    )
    aggregate_files = [(x, enums.BucketPath.AGGREGATE.value) for x in aggregate_files]
    flat_files = functions.get_s3_keys(s3_client, s3_bucket_name, enums.BucketPath.FLAT.value)
    flat_files = [(x, enums.BucketPath.FLAT.value) for x in flat_files]
    for key, subbucket in [*aggregate_files, *flat_files]:
        # First, let's load the study metadata for each file
        dp_meta = functions.parse_s3_key(key)
        if dp_meta.get_tablename() not in list(existing_data_packages):
            continue

        # We'll start assembling the entry for the data packages cache
        dp_detail = {}
        dp_detail["study"] = dp_meta.study
        if any(dp_meta.get_tablename() in x[0] for x in flat_files):
            dp_detail["name"] = "__".join([dp_meta.data_package, dp_meta.site])
        elif any(dp_meta.get_tablename() in x[0] for x in aggregate_files):
            dp_detail["name"] = dp_meta.data_package
        # This logic produced some nasty bugs, so if something changes again in filenames
        # we'll just exit early in a test workflow.
        else:  # pragma: no cover
            raise Exception(
                f"{dp_meta.get_tablename()} not found in S3 files. Check filename construction."
            )

        # We'll then get the matching data from the col types dict
        col_types_studies = column_types.get(dp_detail["study"], {})
        col_types_studies = col_types_studies.get(dp_detail["name"], {})
        table_cols = col_types_studies[dp_meta.get_tablename()]
        # for every column in the column types, we'll add its details to the
        # data packages dict
        dp_dict = {
            **dp_detail,
            **table_cols,
            "version": dp_meta.version,
            "id": f"{dp_meta.study}__{dp_meta.data_package}__{dp_meta.version}",
        }
        if any(dp_meta.get_tablename() in x[0] for x in flat_files):
            dp_dict["site"] = dp_meta.site
            dp_dict["type"] = "flat"
            dp_dict["id"] = (
                f"{dp_meta.study}__{dp_meta.data_package}__{dp_meta.site}__{dp_meta.version}"
            )
        # We'll fetch the data dictionary from the manifest and then upsert over the column data
        data_dict = (
            manifest_metadata.get(dp_meta.study, {})
            .get(dp_meta.version, {})
            .get("data_dictionary", {})
            .get("fields", {})
        )
        dp_dict = _upsert_user_col_descriptions(data_dict, dp_dict, dp_meta.data_package)

        dp_details.append(dp_dict)
    s3_client.put_object(
        Bucket=s3_bucket_name,
        Key=f"{enums.BucketPath.CACHE.value}/{enums.JsonFilename.DATA_PACKAGES.value}.json",
        Body=json.dumps(dp_details, indent=2),
    )


def _get_metadata_from_tables(
    manifest: dict,
    study_column_types: dict,
    version: str,
    site_info: dict,
) -> dict:
    """Processes tables derived from a manifest into a flattened col dict using the column types"""
    data_dict = manifest.get("data_dictionary", {})
    output = {}
    # Note: we can't use dp.data_package here - we have the manifest, not
    # a path to a file
    output = {}
    for stage in manifest.get("stages", []):
        for action in manifest["stages"][stage]:
            for manifest_table in action.get("tables", {}):
                if action.get("type") == "export:flat":
                    # We don't know which site to expect as the upload, so we'll just create
                    # an entry for each site in a network and check all of them
                    table_names = [
                        f"{manifest_table['name']}__{x['path']}__{version}"
                        for x in site_info.values()
                    ]
                else:
                    table_names = [f"{manifest_table['name']}__{version}"]
                for table_name in table_names:
                    output[table_name] = {}
                    # let's get either the package name for an aggregate, or a package name
                    # with the site for a flat file
                    package_name = "__".join(table_name.split("__")[1:-1])
                    table_column_types = study_column_types.get(package_name, {}).get(
                        table_name, {}
                    )
                    if table_column_types != {}:
                        columns = _upsert_user_col_descriptions(
                            data_dict.copy(), table_column_types, manifest_table["name"]
                        )["columns"]
                        output[table_name]["columns"] = columns
                    if description := manifest_table.get("description"):
                        output[table_name]["description"] = description
    return output.copy()


def cache_study_data(s3_client, s3_bucket_name: str, db: str) -> None:
    """Creates a cache of study metadata information"""
    manifest_keys = functions.get_s3_keys(
        s3_bucket_name=s3_bucket_name, prefix=enums.BucketPath.MANIFEST.value, s3_client=s3_client
    )
    column_types = functions.get_s3_json_as_dict(
        os.environ.get("BUCKET_NAME"),
        f"{enums.BucketPath.META.value}/{enums.JsonFilename.COLUMN_TYPES.value}.json",
    )
    site_info = functions.get_s3_json_as_dict(
        os.environ.get("BUCKET_NAME"),
        f"{enums.BucketPath.ADMIN.value}/{enums.JsonFilename.SITES.value}.json",
    )
    manifest_keys = [x for x in manifest_keys if x.endswith(".json")]
    studies = {}
    for key in manifest_keys:
        dp = functions.parse_s3_key(key)
        if dp.study not in studies.keys():
            studies[dp.study] = {}
        study_column_types = column_types[dp.study]
        manifest = functions.get_s3_json_as_dict(
            bucket=s3_bucket_name, key=key, s3_client=s3_client
        )

        owning_site_info = next(
            (
                site_info[x]
                for x in site_info.keys()
                if site_info[x]["path"] == manifest.get("study_owner")
            ),
            {"foo": "bar"},
        )
        if display := owning_site_info.get("display"):
            manifest["study_owner_display"] = display
        else:  # pragma: no cover
            manifest["study_owner_display"] = manifest["study_owner"]
        # we'll flatten the manifest table metadata and combine it with the column_types for the api
        manifest["tables"] = _get_metadata_from_tables(
            manifest, study_column_types, dp.version, site_info
        )
        manifest.pop("stages", None)
        studies[dp.study][dp.version] = manifest
    s3_client.put_object(
        Bucket=s3_bucket_name,
        Key=f"{enums.BucketPath.CACHE.value}/{enums.JsonFilename.STUDIES.value}.json",
        Body=json.dumps(studies, indent=2),
    )


def cache_api_data(s3_client, s3_bucket_name: str, db: str, target: str) -> None:
    """Performs caching of API data"""
    if target == enums.JsonFilename.DATA_PACKAGES.value:
        # we have two different methods here doing something similar but shaping data in two ways:
        #   - A list of columns
        #   - A nested hierarchy of columns
        # The dashboard currently uses the former but may use the latter in the future
        cache_data_packages(s3_client, s3_bucket_name, db)
        cache_study_data(s3_client, s3_bucket_name, db)
    else:
        raise KeyError("Invalid API caching target")


@decorators.generic_error_handler(msg="Error caching API responses")
def cache_api_handler(event, context):
    """manages event from SNS, executes queries and stashes cache in S#"""
    del context
    s3_bucket_name = os.environ.get("BUCKET_NAME")
    s3_client = boto3.client("s3")
    db = os.environ.get("GLUE_DB_NAME")
    if "Records" in event:
        target = event["Records"][0]["Sns"]["Subject"]
    elif event.get("detail-type") == "Glue Crawler State Change":
        target = enums.JsonFilename.DATA_PACKAGES.value
    else:  # pragma: no cover
        return functions.http_response(500, "Unexpected event source")
    cache_api_data(s3_client, s3_bucket_name, db, target)
    return functions.http_response(200, "Study period update successful")
