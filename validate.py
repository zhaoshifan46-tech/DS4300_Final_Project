import os
from decimal import Decimal
from pathlib import Path

import psycopg
from psycopg.rows import dict_row
from pymongo import MongoClient
from pyspark.sql import functions as F

from silver import CSV_SCHEMAS, TMDB_SCHEMA, find_bronze_run, make_spark


TRACE_MOVIE_IDS = (1, 89745, 109487)
TRACE_TMDB_IDS = (862, 24428, 157336)
BASE_TABLES = {
    "movielens_movies": ("movielens", "movies.csv"),
    "movielens_links": ("movielens", "links.csv"),
    "movielens_ratings": ("movielens", "ratings.csv"),
    "movielens_tags": ("movielens", "tags.csv"),
    "imdb_ratings": ("imdb", "ratings.csv"),
    "tmdb_movies": ("tmdb", "tmdb_movies.jsonl"),
}


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def source_trace_records():
    sql = """
        WITH scores AS (
            SELECT movie_id, count(rating) AS rating_count, avg(rating) AS rating_average
            FROM movielens.ratings
            WHERE movie_id = ANY(%s)
            GROUP BY movie_id
        )
        SELECT m.movie_id, m.title, l.imdb_id, l.tmdb_id,
               s.rating_count, s.rating_average, i.average_rating AS imdb_rating
        FROM movielens.movies m
        JOIN movielens.links l USING (movie_id)
        JOIN scores s USING (movie_id)
        JOIN imdb.ratings i ON i.tconst = 'tt' || l.imdb_id
    """
    with psycopg.connect(os.environ["POSTGRES_DSN"], row_factory=dict_row, connect_timeout=10) as connection:
        rows = connection.execute(sql, (list(TRACE_MOVIE_IDS),)).fetchall()
    projection = {"_id": 0, "id": 1, "title": 1, "imdb_id": 1, "release_date": 1, "genres.name": 1}
    with MongoClient(os.environ["MONGO_URI"], serverSelectionTimeoutMS=10_000) as client:
        details = list(client.movies.tmdb_movies.find({"id": {"$in": list(TRACE_TMDB_IDS)}}, projection))
    return {row["movie_id"]: row for row in rows}, {row["id"]: row for row in details}


def raw_csv(spark, bucket, files, table):
    dataset, name = BASE_TABLES[table]
    key = files[dataset][name]["s3_key"]
    return (
        spark.read.schema(CSV_SCHEMAS[table])
        .options(header=True, enforceSchema=False, multiLine=True, escape='"', mode="FAILFAST")
        .csv(f"s3a://{bucket}/{key}")
    )


def check_source_counts(spark, files, date):
    checked = []
    for row in spark.table("lake.silver.cleaning_summary").orderBy("table_name").collect():
        name = row.table_name
        require(str(row.bronze_date) == date, f"Silver used {row.bronze_date}; latest complete Bronze date is {date}.")
        actual = spark.table(f"lake.silver.{name}").count()
        require(actual == row.clean_rows, f"{name}: expected {row.clean_rows} Silver rows, found {actual}.")
        require(row.input_rows - row.duplicates_removed == actual, f"{name}: differences do not match duplicate count.")
        if name in BASE_TABLES:
            dataset, filename = BASE_TABLES[name]
            manifest = files[dataset][filename]
            source_rows = manifest["source_row_count"]
            bronze_rows = manifest["exported_row_count"]
            require(source_rows == bronze_rows == row.input_rows, f"{name}: counts differ from the Bronze manifest.")
        else:
            source_rows = None
            bronze_rows = None
        checked.append((name, source_rows, bronze_rows, row.input_rows, actual, row.duplicates_removed))
    require(BASE_TABLES.keys() <= {row[0] for row in checked}, "Missing a source table in Silver cleaning summary.")
    return checked


def check_gold(spark):
    audit = {row.join_step: row for row in spark.table("lake.gold.join_audit").collect()}
    checks = []
    for table, grain, step in (
        ("movie_scores", ["movie_id"], "ratings_to_tmdb"),
        ("movie_genre_scores", ["movie_id", "genre_id"], "movie_scores_to_genres"),
    ):
        df = spark.table(f"lake.gold.{table}")
        rows = df.count()
        expected = audit[step].joined_rows
        require(rows == expected and rows > 0, f"{table}: expected {expected} Gold rows, found {rows}.")
        join_keys = sorted({"movie_id", "tmdb_id", "imdb_id", *grain})
        require(df.dropna(subset=join_keys).count() == rows, f"{table}: null join keys found.")
        require(df.select(*grain).distinct().count() == rows, f"{table}: duplicate grain keys found.")
        checks.append((table, expected, rows, ", ".join(grain), step))
    return checks, audit


def by_key(df, column, keys):
    return {row[column]: row for row in df.filter(F.col(column).isin(*keys)).collect()}


def individual_traces(spark, bucket, files):
    source_movies, source_details = source_trace_records()
    require(set(source_movies) == set(TRACE_MOVIE_IDS), "Missing one of the three MovieLens source records.")
    require(set(source_details) == set(TRACE_TMDB_IDS), "Missing one of the three TMDB source records.")
    imdb_keys = ["tt" + row["imdb_id"] for row in source_movies.values()]
    raw_links = by_key(raw_csv(spark, bucket, files, "movielens_links"), "movie_id", TRACE_MOVIE_IDS)
    raw_imdb = by_key(raw_csv(spark, bucket, files, "imdb_ratings"), "tconst", imdb_keys)
    tmdb_s3_key = files["tmdb"]["tmdb_movies.jsonl"]["s3_key"]
    raw_tmdb = by_key(
        spark.read.schema(TMDB_SCHEMA).option("mode", "FAILFAST").json(f"s3a://{bucket}/{tmdb_s3_key}"),
        "id",
        TRACE_TMDB_IDS,
    )
    bronze_ratings = (
        raw_csv(spark, bucket, files, "movielens_ratings")
        .filter(F.col("movie_id").isin(*TRACE_MOVIE_IDS))
        .groupBy("movie_id").agg(F.count("rating").alias("rating_count"), F.avg("rating").alias("rating_average"))
    )
    raw_ratings = {row.movie_id: row for row in bronze_ratings.collect()}
    silver_links = by_key(spark.table("lake.silver.movielens_links"), "movie_id", TRACE_MOVIE_IDS)
    silver_details = by_key(spark.table("lake.silver.tmdb_movies"), "tmdb_id", TRACE_TMDB_IDS)
    silver_imdb = by_key(spark.table("lake.silver.imdb_ratings"), "tconst", imdb_keys)
    silver_genres = (
        spark.table("lake.silver.tmdb_genres").filter(F.col("tmdb_id").isin(*TRACE_TMDB_IDS))
        .groupBy("tmdb_id").agg(F.sort_array(F.collect_set("genre_name")).alias("names"))
    )
    genres = {row.tmdb_id: row.names for row in silver_genres.collect()}
    gold = by_key(spark.table("lake.gold.movie_scores"), "movie_id", TRACE_MOVIE_IDS)
    traces = []
    for movie_id in TRACE_MOVIE_IDS:
        source = source_movies[movie_id]
        tmdb_id = source["tmdb_id"]
        imdb_id = "tt" + source["imdb_id"]
        source_detail = source_details[tmdb_id]
        bronze_link = raw_links[movie_id]
        bronze_detail = raw_tmdb[tmdb_id]
        cleaned_link = silver_links[movie_id]
        cleaned_detail = silver_details[tmdb_id]
        curated = gold[movie_id]

        require(source["imdb_id"] == bronze_link.imdb_id, f"Movie {movie_id}: source IMDb ID differs from Bronze.")
        require(bronze_link.tmdb_id == cleaned_link.tmdb_id == curated.tmdb_id == tmdb_id, f"Movie {movie_id}: TMDB ID mismatch.")
        require(source_detail["imdb_id"] == bronze_detail.imdb_id == cleaned_link.imdb_id == curated.imdb_id == imdb_id, f"Movie {movie_id}: normalized IMDb ID mismatch.")
        require(source_detail["release_date"] == bronze_detail.release_date == str(cleaned_detail.release_date) == str(curated.release_date), f"Movie {movie_id}: release date mismatch.")
        require(source_detail["title"] == bronze_detail.title == cleaned_detail.title == curated.title, f"Movie {movie_id}: TMDB title mismatch.")
        require(source["imdb_rating"] == raw_imdb[imdb_id].average_rating == silver_imdb[imdb_id].average_rating == curated.imdb_rating_10, f"Movie {movie_id}: IMDb rating mismatch.")
        rating_count = source["rating_count"]
        require(rating_count == raw_ratings[movie_id].rating_count == curated.movielens_rating_count, f"Movie {movie_id}: MovieLens rating count mismatch.")
        require(
            abs(source["rating_average"] - raw_ratings[movie_id].rating_average) <= Decimal("0.00001")
            and abs(source["rating_average"] - curated.movielens_rating_5) <= Decimal("0.00001"),
            f"Movie {movie_id}: MovieLens average mismatch.",
        )
        require(
            sorted(item["name"] for item in source_detail["genres"])
            == sorted(item.name for item in bronze_detail.genres) == genres[tmdb_id],
            f"Movie {movie_id}: genre mismatch.",
        )
        traces.append((source, curated, genres[tmdb_id]))
        print(f"Trace passed: {curated.title} (MovieLens {movie_id}, TMDB {tmdb_id}, IMDb {imdb_id}).", flush=True)
    return traces


def write_report(date, sources, gold, audit, traces):
    lines = [
        "# Step 6: Validation",
        "",
        f"Bronze snapshot: {date} (UTC). Source baselines come from the extract manifests.",
        "",
        "| Silver table | Source rows | Bronze rows | Spark input rows | Silver rows | Exact duplicates removed |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for name, source, bronze, spark_in, clean, removed in sources:
        pair = f"{source:,} | {bronze:,}" if source is not None else "— | —"
        lines.append(f"| {name} | {pair} | {spark_in:,} | {clean:,} | {removed:,} |")
    lines.extend([
        "",
        "TMDB child-table input counts are the array elements emitted by Spark before deduplication. "
        "The parent JSON is the source for these derived rows.",
        "",
        "| Gold table | Expected rows | Actual rows | Unique key | Count basis |",
        "|---|---:|---:|---|---|",
    ])
    for name, expected, actual, grain, step in gold:
        lines.append(f"| {name} | {expected:,} | {actual:,} | {grain} | Inner join output for {step} |")
    lines.extend([
        "",
        "All checked Gold join keys were non-null. Each table's stated key was unique.",
        "",
        "| Join | Left unmatched | Right unmatched | Joined rows |",
        "|---|---:|---:|---:|",
    ])
    for row in audit.values():
        lines.append(f"| {row.join_step} | {row.left_unmatched:,} | {row.right_unmatched:,} | {row.joined_rows:,} |")
    lines.extend(["", "## Three record traces"])
    for source, curated, genres in traces:
        lines.extend([
            "",
            f"### {curated.title}",
            "",
            f"- **Source** PostgreSQL MovieLens ID {source['movie_id']}, IMDb link {source['imdb_id']}, "
            f"{source['rating_count']} MovieLens ratings averaging {source['rating_average']:.3f}/5. "
            f"MongoDB TMDB ID {curated.tmdb_id}. IMDb rating {source['imdb_rating']}/10.",
            f"- **Bronze** Raw CSVs retained MovieLens link {source['imdb_id']} and IMDb identifier "
            f"{curated.imdb_id}. Raw TMDB JSON retained the release date {curated.release_date} and nested genres.",
            f"- **Silver** MovieLens link normalized to {curated.imdb_id}. The TMDB release date was typed "
            f"as a date, and genres became child rows ({', '.join(genres)}).",
            f"- **Gold** One row in movie_scores has MovieLens {curated.movielens_rating_10:.3f}/10, "
            f"IMDb {curated.imdb_rating_10}/10, and a signed MovieLens-minus-IMDb gap of {curated.rating_gap:+.3f}.",
        ])
    destination = Path("/reports/validation.md")
    destination.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("Validation complete. Report written to reports/validation.md.", flush=True)


def main():
    bucket = os.environ["S3_BUCKET"]
    spark = make_spark(bucket)
    spark.sparkContext.setLogLevel("WARN")
    try:
        date, files = find_bronze_run(spark, bucket)
        sources = check_source_counts(spark, files, date)
        gold, audit = check_gold(spark)
        traces = individual_traces(spark, bucket, files)
        write_report(date, sources, gold, audit, traces)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
