import json
import os

from pyspark.sql import SparkSession, functions as F
from pyspark.sql import types as T


CSV_SOURCES = (
    ("movielens", "movies.csv", "movielens_movies", ("movie_id",)),
    ("movielens", "links.csv", "movielens_links", ("movie_id",)),
    ("movielens", "ratings.csv", "movielens_ratings", ("user_id", "movie_id")),
    ("movielens", "tags.csv", "movielens_tags", ("user_id", "movie_id", "tag", "tag_timestamp")),
    ("imdb", "ratings.csv", "imdb_ratings", ("tconst",)),
)

CSV_SCHEMAS = {
    "movielens_movies": "movie_id LONG, title STRING, genres STRING",
    "movielens_links": "movie_id LONG, imdb_id STRING, tmdb_id LONG",
    "movielens_ratings": "user_id LONG, movie_id LONG, rating DECIMAL(3,1), rating_timestamp LONG",
    "movielens_tags": "user_id LONG, movie_id LONG, tag STRING, tag_timestamp LONG",
    "imdb_ratings": "tconst STRING, average_rating DECIMAL(3,1), num_votes LONG",
}

TMDB_SCHEMA = """
    _id STRUCT<`$oid`: STRING>,
    adult BOOLEAN, backdrop_path STRING, budget DECIMAL(20,2), homepage STRING,
    id LONG, imdb_id STRING, original_language STRING, original_title STRING,
    overview STRING, popularity DOUBLE, poster_path STRING, release_date STRING,
    revenue DECIMAL(20,2), runtime INT, softcore BOOLEAN, status STRING, tagline STRING,
    title STRING, video BOOLEAN, vote_average DOUBLE, vote_count LONG,
    belongs_to_collection STRUCT<id: LONG, name: STRING, poster_path: STRING, backdrop_path: STRING>,
    genres ARRAY<STRUCT<id: LONG, name: STRING>>,
    origin_country ARRAY<STRING>,
    production_companies ARRAY<STRUCT<id: LONG, logo_path: STRING, name: STRING, origin_country: STRING>>,
    production_countries ARRAY<STRUCT<iso_3166_1: STRING, name: STRING>>,
    spoken_languages ARRAY<STRUCT<english_name: STRING, iso_639_1: STRING, name: STRING>>
"""

ARRAY_FIELDS = {
    "genres": ("tmdb_genres", {"id": "genre_id", "name": "genre_name"}, "genre_id"),
    "production_companies": (
        "tmdb_production_companies",
        {"id": "company_id", "logo_path": "logo_path", "name": "company_name", "origin_country": "origin_country"},
        "company_id",
    ),
    "production_countries": (
        "tmdb_production_countries", {"iso_3166_1": "country_code", "name": "country_name"}, "country_code",
    ),
    "spoken_languages": (
        "tmdb_spoken_languages", {"iso_639_1": "language_code", "name": "name", "english_name": "english_name"}, "language_code",
    ),
}


def make_spark(bucket):
    return (
        SparkSession.builder.appName("DS4300 Silver")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "glue")
        .config("spark.sql.catalog.lake.warehouse", f"s3://{bucket}/warehouse")
        .config("spark.sql.catalog.lake.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.lake.glue.endpoint", os.environ["GLUE_ENDPOINT_URL"])
        .config("spark.sql.catalog.lake.s3.endpoint", os.environ["S3_ENDPOINT_URL"])
        .config("spark.sql.catalog.lake.s3.path-style-access", "true")
        .config("spark.sql.catalog.lake.client.region", os.environ["AWS_REGION"])
        .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT_URL"])
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "com.amazonaws.auth.EnvironmentVariableCredentialsProvider")
        .getOrCreate()
    )


def find_bronze_run(spark, bucket):
    raw = f"s3a://{bucket}/raw"
    manifests = spark.sparkContext.wholeTextFiles(f"{raw}/*/*/manifest.json")
    by_date = {}
    for manifest in manifests.values().map(json.loads).collect():
        by_date.setdefault(manifest["date_loaded"], {})[manifest["dataset"]] = manifest

    required = {"movielens", "imdb", "tmdb"}
    complete_dates = [date for date, datasets in by_date.items() if required <= datasets.keys()]
    if not complete_dates:
        raise RuntimeError("Could not find a Bronze date with manifest files for all three datasets.")
    date = max(complete_dates)
    files = {
        dataset: {file["file_name"]: file for file in manifest["files"]}
        for dataset, manifest in by_date[date].items()
    }
    return date, files


def imdb_key(column):
    cleaned = F.lower(F.trim(F.col(column)))
    digits = F.regexp_extract(cleaned, r"^(?:tt)?([0-9]+)$", 1)
    padded = F.when(F.length(digits) < 7, F.lpad(digits, 7, "0")).otherwise(digits)
    return F.when(F.length(digits) > 0, F.concat(F.lit("tt"), padded))


def clean_csv(df, table):
    if table == "movielens_links":
        return df.withColumn("imdb_id", imdb_key("imdb_id"))
    if table == "imdb_ratings":
        return df.withColumn("tconst", imdb_key("tconst"))
    if table == "movielens_ratings":
        return df.withColumn("rated_at", F.timestamp_seconds("rating_timestamp"))
    if table == "movielens_tags":
        return df.withColumn("tagged_at", F.timestamp_seconds("tag_timestamp"))
    return df


def write_iceberg(df, table):
    (
        df.writeTo(f"lake.silver.{table}")
        .using("iceberg")
        .tableProperty("format-version", "2")
        .createOrReplace()
    )


def save_checked(df, table, keys, summary, expected=None):
    rows = df.count()
    if expected is not None and rows != expected:
        raise ValueError(f"{table}: Bronze manifest records {expected} rows, Spark read {rows}.")
    cleaned = df.dropDuplicates().cache()
    try:
        cleaned_rows = cleaned.count()
        nonnull = cleaned.dropna(subset=list(keys))
        ambiguous_keys = nonnull.groupBy(*keys).count().filter(F.col("count") > 1).count()
        missing_keys = cleaned_rows - nonnull.count()
        write_iceberg(cleaned, table)
        summary.append((table, rows, cleaned_rows, rows - cleaned_rows, missing_keys, ambiguous_keys))
        print(
            f"{table}: input={rows:,} clean={cleaned_rows:,} "
            f"duplicates_removed={rows - cleaned_rows:,} "
            f"rows_missing_key={missing_keys:,} conflicting_key_groups={ambiguous_keys:,}",
            flush=True,
        )
    finally:
        cleaned.unpersist()


def save_csv_sources(spark, bucket, files, summary):
    for dataset, name, table, keys in CSV_SOURCES:
        entry = files[dataset][name]
        raw = (
            spark.read.schema(CSV_SCHEMAS[table])
            .options(header=True, enforceSchema=False, multiLine=True, escape='"', mode="FAILFAST")
            .csv(f"s3a://{bucket}/{entry['s3_key']}")
        )
        save_checked(clean_csv(raw, table), table, keys, summary, entry["exported_row_count"])


def save_tmdb(spark, bucket, entry, summary):
    raw = (
        spark.read.schema(TMDB_SCHEMA)
        .option("mode", "FAILFAST")
        .json(f"s3a://{bucket}/{entry['s3_key']}")
        .withColumnRenamed("id", "tmdb_id")
        .cache()
    )
    try:
        nested_columns = {*ARRAY_FIELDS, "origin_country", "_id", "belongs_to_collection"}
        movie = (
            raw.withColumn("imdb_id", imdb_key("imdb_id"))
            .withColumn("release_date", F.expr("try_cast(trim(release_date) as date)"))
            .select(
                *[name for name in raw.columns if name not in nested_columns],
                F.col("_id").getField("$oid").alias("mongo_document_id"),
                F.col("belongs_to_collection.id").alias("collection_id"),
                F.col("belongs_to_collection.name").alias("collection_name"),
                F.col("belongs_to_collection.poster_path").alias("collection_poster_path"),
                F.col("belongs_to_collection.backdrop_path").alias("collection_backdrop_path"),
            )
        )
        save_checked(movie, "tmdb_movies", ("tmdb_id",), summary, entry["exported_row_count"])

        for array, (table, columns, id_column) in ARRAY_FIELDS.items():
            child = raw.select("tmdb_id", F.explode(F.col(array)).alias("item")).select(
                "tmdb_id", *[F.col("item").getField(field).alias(name) for field, name in columns.items()]
            )
            save_checked(child, table, ("tmdb_id", id_column), summary)

        origins = raw.select("tmdb_id", F.explode("origin_country").alias("country_code"))
        save_checked(origins, "tmdb_origin_countries", ("tmdb_id", "country_code"), summary)
    finally:
        raw.unpersist()


def main():
    bucket = os.environ["S3_BUCKET"]
    spark = make_spark(bucket)
    spark.sparkContext.setLogLevel("WARN")
    try:
        date, files = find_bronze_run(spark, bucket)
        print(f"Using Bronze snapshot dated {date}.", flush=True)
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
        summary = []
        save_csv_sources(spark, bucket, files, summary)
        save_tmdb(spark, bucket, files["tmdb"]["tmdb_movies.jsonl"], summary)
        stats = spark.createDataFrame(
            summary,
            T.StructType([
                T.StructField("table_name", T.StringType(), False),
                T.StructField("input_rows", T.LongType(), False),
                T.StructField("clean_rows", T.LongType(), False),
                T.StructField("duplicates_removed", T.LongType(), False),
                T.StructField("rows_missing_key", T.LongType(), False),
                T.StructField("conflicting_key_groups", T.LongType(), False),
            ]),
        ).withColumn("bronze_date", F.lit(date).cast("date"))
        write_iceberg(stats, "cleaning_summary")
        stats.orderBy("table_name").show(truncate=False)
        print("Silver complete. Iceberg tables are registered in the Floci Glue database silver.", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
