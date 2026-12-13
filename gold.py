import os

from pyspark.sql import functions as F

from silver import make_spark


def join_and_audit(left, right, keys, name, audit, left_reason, right_reason):
    left_rows = left.count()
    right_rows = right.count()
    left_only = left.join(right.select(*keys), keys, "left_anti").count()
    right_only = right.join(left.select(*keys), keys, "left_anti").count()
    joined = left.join(right, keys, "inner").cache()
    matched = joined.count()
    audit.append((name, "+".join(keys), left_rows, right_rows, left_only, right_only, matched, left_reason, right_reason))
    print(
        f"{name}: left={left_rows:,} right={right_rows:,} "
        f"left_unmatched={left_only:,} right_unmatched={right_only:,} joined={matched:,}",
        flush=True,
    )
    return joined


def validate_grain(df, keys, name):
    rows = df.count()
    if rows == 0:
        raise ValueError(f"{name} is empty. Check the key mappings and TMDB input files.")
    if rows != df.dropna(subset=keys).count():
        raise ValueError(f"{name} has null join keys: {keys}.")
    if rows != df.select(*keys).distinct().count():
        raise ValueError(f"{name} has duplicate keys: {keys}.")
    print(f"{name}: {rows:,} rows. Key {keys} is non-null and unique.", flush=True)


def save_iceberg(df, name):
    df.writeTo(f"lake.gold.{name}").using("iceberg").tableProperty("format-version", "2").createOrReplace()


def main():
    spark = make_spark(os.environ["S3_BUCKET"])
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.setJobGroup("gold", "DS4300 Gold integration")
    audit = []
    try:
        movies = spark.table("lake.silver.movielens_movies").select(
            "movie_id", F.col("title").alias("movielens_title")
        )
        links = spark.table("lake.silver.movielens_links").select("movie_id", "imdb_id", "tmdb_id")
        user_ratings = spark.table("lake.silver.movielens_ratings")
        averages = user_ratings.groupBy("movie_id").agg(
            F.avg("rating").alias("movielens_rating_5"),
            F.count("rating").alias("movielens_rating_count"),
        )
        imdb = spark.table("lake.silver.imdb_ratings").select(
            F.col("tconst").alias("imdb_id"),
            F.col("average_rating").alias("imdb_rating_10"),
            F.col("num_votes").alias("imdb_rating_count"),
        )
        tmdb = spark.table("lake.silver.tmdb_movies").select(
            "tmdb_id", "imdb_id", "title", "release_date", "revenue"
        )
        genres = spark.table("lake.silver.tmdb_genres").select("tmdb_id", "genre_id", "genre_name")

        linked = join_and_audit(
            movies, links, ["movie_id"], "movielens_movies_to_links", audit,
            "A MovieLens movie may lack a link row.",
            "A link may refer to a movie missing from the supplied movies file.",
        )
        rated = join_and_audit(
            linked, averages, ["movie_id"], "movielens_links_to_rating_averages", audit,
            "Some catalog movies have tags but no user ratings.",
            "A rating may reference a movie missing from the linked movie catalog.",
        )
        linked.unpersist()

        with_imdb = join_and_audit(
            rated, imdb, ["imdb_id"], "movielens_to_imdb", audit,
            "The linked IMDb ID may be missing or absent from the IMDb ratings file.",
            "IMDb rates many titles outside the MovieLens dataset.",
        )
        rated.unpersist()

        matched = join_and_audit(
            with_imdb, tmdb, ["tmdb_id", "imdb_id"], "ratings_to_tmdb", audit,
            "TMDB details were fetched for a sample; some IDs may also be missing or inconsistent.",
            "A sampled TMDB detail may lack a matching IMDb rating or have inconsistent cross-platform IDs.",
        )
        with_imdb.unpersist()

        scores = (
            matched.withColumn("movielens_rating_10", F.col("movielens_rating_5") * F.lit(2))
            .withColumn("rating_gap", F.col("movielens_rating_10") - F.col("imdb_rating_10"))
            .withColumn("absolute_rating_gap", F.abs("rating_gap"))
            .select(
                "movie_id", "tmdb_id", "imdb_id", "title", "movielens_title", "release_date", "revenue",
                "movielens_rating_count", "movielens_rating_5", "movielens_rating_10",
                "imdb_rating_count", "imdb_rating_10", "rating_gap", "absolute_rating_gap",
            )
        )
        validate_grain(scores, ["movie_id"], "movie_scores")

        by_genre = join_and_audit(
            scores, genres, ["tmdb_id"], "movie_scores_to_genres", audit,
            "A matched TMDB title may have no genres.",
            "Some TMDB genre rows belong to movies that lack matched ratings.",
        )
        validate_grain(by_genre, ["movie_id", "genre_id"], "movie_genre_scores")

        spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")
        save_iceberg(scores, "movie_scores")
        save_iceberg(by_genre, "movie_genre_scores")

        audit_df = spark.createDataFrame(
            audit,
            "join_step STRING, join_keys STRING, left_rows LONG, right_rows LONG, "
            "left_unmatched LONG, right_unmatched LONG, joined_rows LONG, "
            "likely_left_reason STRING, likely_right_reason STRING",
        )
        save_iceberg(audit_df, "join_audit")
        audit_df.select(
            "join_step", "join_keys", "left_rows", "right_rows", "left_unmatched", "right_unmatched", "joined_rows"
        ).show(truncate=False)
        print("Gold complete. Iceberg tables are registered in the Floci Glue database gold.", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
