import csv
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

import boto3
import psycopg
from bson.json_util import dumps as bson_dumps
from botocore.config import Config
from botocore.exceptions import ClientError
from psycopg import sql
from pymongo import MongoClient


POSTGRES_TABLES = {
    "movielens": ("movies", "links", "ratings", "tags"),
    "imdb": ("ratings",),
}


def verify_count(source_table, source_rows, exported_rows):
    if source_rows != exported_rows:
        raise RuntimeError(
            f"{source_table}: source has {source_rows} rows but exported {exported_rows}."
        )


def export_postgres(directory):
    exports = {}
    with psycopg.connect(os.environ["POSTGRES_DSN"], connect_timeout=10) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            for dataset, tables in POSTGRES_TABLES.items():
                destination = directory / dataset
                destination.mkdir()
                exports[dataset] = []

                for table in tables:
                    source_table = f"{dataset}.{table}"
                    identifier = sql.Identifier(dataset, table)
                    cursor.execute(sql.SQL("SELECT count(*) FROM {}").format(identifier))
                    source_rows = cursor.fetchone()[0]
                    path = destination / f"{table}.csv"

                    with cursor.copy(
                        sql.SQL("COPY {} TO STDOUT WITH (FORMAT CSV, HEADER TRUE)").format(
                            identifier
                        )
                    ) as copy, path.open("wb") as output:
                        for block in copy:
                            output.write(block)

                    with path.open(encoding="utf-8", newline="") as exported:
                        rows = csv.reader(exported)
                        next(rows)  # CSV header
                        exported_rows = sum(1 for _ in rows)

                    verify_count(source_table, source_rows, exported_rows)
                    exports[dataset].append((path, source_table, source_rows))
    return exports


def export_tmdb(directory):
    path = directory / "tmdb_movies.jsonl"
    source_collection = "movies.tmdb_movies"
    with MongoClient(os.environ["MONGO_URI"], serverSelectionTimeoutMS=10_000) as client:
        collection = client.movies.tmdb_movies
        source_rows = collection.count_documents({})
        exported_rows = 0

        with path.open("w", encoding="utf-8") as output, collection.find({}) as documents:
            for document in documents:
                output.write(bson_dumps(document, ensure_ascii=False) + "\n")
                exported_rows += 1

    verify_count(source_collection, source_rows, exported_rows)
    return [(path, source_collection, source_rows)]


def ensure_bucket(s3, bucket, region):
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError as error:
        if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
            raise
        if region == "us-east-1":
            s3.create_bucket(Bucket=bucket)
        else:
            s3.create_bucket(
                Bucket=bucket,
                CreateBucketConfiguration={"LocationConstraint": region},
            )


def upload_dataset(s3, bucket, dataset, source_system, files, extracted_at):
    date_loaded = extracted_at.date().isoformat()
    prefix = f"raw/{dataset}/{date_loaded}"
    manifest = {
        "dataset": dataset,
        "source_system": source_system,
        "extracted_at_utc": extracted_at.isoformat(),
        "date_loaded": date_loaded,
        "files": [],
    }

    for path, source_table, row_count in files:
        key = f"{prefix}/{path.name}"
        size_bytes = path.stat().st_size
        s3.upload_file(str(path), bucket, key)
        size_in_s3 = s3.head_object(Bucket=bucket, Key=key)["ContentLength"]
        if size_in_s3 != size_bytes:
            raise RuntimeError(f"s3://{bucket}/{key} has {size_in_s3} bytes; expected {size_bytes}.")
        manifest["files"].append(
            {
                "file_name": path.name,
                "s3_key": key,
                "source_table": source_table,
                "source_row_count": row_count,
                "exported_row_count": row_count,
                "size_bytes": size_bytes,
            }
        )
        print(f"{row_count:,} rows from {source_table} -> s3://{bucket}/{key}", flush=True)

    manifest["total_row_count"] = sum(item["exported_row_count"] for item in manifest["files"])
    manifest_key = f"{prefix}/manifest.json"
    s3.put_object(
        Bucket=bucket,
        Key=manifest_key,
        Body=(json.dumps(manifest, indent=2) + "\n").encode("utf-8"),
        ContentType="application/json",
    )
    print(f"Manifest -> s3://{bucket}/{manifest_key}", flush=True)


def main():
    bucket = os.environ.get("S3_BUCKET", "").strip()
    if not bucket or "/" in bucket:
        raise SystemExit("Set S3_BUCKET to the bucket name, for example ds4300-project-data.")

    region = os.environ["AWS_DEFAULT_REGION"]
    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT_URL"],
        region_name=region,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        config=Config(s3={"addressing_style": "path"}),
    )
    ensure_bucket(s3, bucket, region)
    with TemporaryDirectory() as temporary:
        directory = Path(temporary)
        postgres_started = datetime.now(timezone.utc)
        postgres_exports = export_postgres(directory)
        tmdb_started = datetime.now(timezone.utc)
        tmdb_export = export_tmdb(directory)
        for dataset, files in postgres_exports.items():
            upload_dataset(s3, bucket, dataset, "PostgreSQL", files, postgres_started)
        upload_dataset(s3, bucket, "tmdb", "MongoDB", tmdb_export, tmdb_started)


if __name__ == "__main__":
    main()
