import argparse
import io
import json

import boto3


def _get_s3_data(key: str, bucket_name: str, client) -> dict:
    """Convenience class for retrieving a dict from S3"""
    try:
        bytes_buffer = io.BytesIO()
        client.download_fileobj(Bucket=bucket_name, Key=key, Fileobj=bytes_buffer)
        return json.loads(bytes_buffer.getvalue().decode())
    except Exception:
        return {}


def _put_s3_data(key: str, bucket_name: str, client, data: dict) -> None:
    """Convenience class for writing a dict to S3"""
    b_data = io.BytesIO(json.dumps(data).encode())
    client.upload_fileobj(Bucket=bucket_name, Key=key, Fileobj=b_data)


def pivot_data_dict(bucket):
    client = boto3.client("s3")
    # We specifically want to look at just the BucketPath folders since much of the
    # raw athena data is stored in csvs, and we don't want to touch that:
    res = client.list_objects_v2(Bucket=bucket, Prefix="manifest")
    for file in res.get("Contents", []):
        key = file["Key"]
        manifest = _get_s3_data(key, bucket, client)
        migration_needed = False
        if not manifest.get("data_dictionary"):
            print(f"{key} does not have a data dictionary")
        elif isinstance(manifest["data_dictionary"], dict):
            print(f"{key} has the data dictionary expected format")
        else:
            new_data_dict = {}
            for record in manifest["data_dictionary"]:
                name = record["name"]
                del record["name"]
                new_data_dict[name] = record
            manifest["data_dictionary"] = new_data_dict
            migration_needed = True
        for stage in manifest.get("stages", {}):
            for action in manifest["stages"][stage]:
                if tables := action.get("tables"):
                    new_tables = []
                    for table in tables:
                        if (
                            isinstance(table, str)
                            and not table.endswith(".workflow")
                            and not table.endswith(".toml")
                        ):
                            print(f"{key} table {table} updated to dict format")
                            table = {"name": table}
                            migration_needed = True
                        new_tables.append(table)
                    action["tables"] = new_tables
        if migration_needed:
            _put_s3_data(key, bucket, client, manifest)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="""Updates data dictionary format""")
    parser.add_argument("-b", "--bucket", help="bucket name")
    args = parser.parse_args()
    pivot_data_dict(args.bucket)
