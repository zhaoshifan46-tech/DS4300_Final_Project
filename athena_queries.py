import csv
import hashlib
import json
import os
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

import boto3


DATABASE = "gold"
REPORTS = Path("/reports")
PROMOTION_QUERY_NAME = "q2_high_revenue_promotion_candidates"
PREVIOUS_Q2_NAME = "q2_recent_movies_higher_on_movielens"
GENRES = """
SELECT
    genre_name,
    COUNT(DISTINCT movie_id) AS movie_count,
    CAST(ROUND(AVG(absolute_rating_gap), 3) AS DECIMAL(10, 3)) AS avg_absolute_gap
FROM movie_genre_scores
WHERE genre_name IS NOT NULL
GROUP BY genre_id, genre_name
ORDER BY AVG(absolute_rating_gap) DESC, movie_count DESC, genre_name ASC
""".strip()

PROMOTION_CANDIDATES = """
WITH revenue_ranked AS (
    SELECT
        title,
        revenue,
        movielens_rating_10,
        imdb_rating_10,
        ROW_NUMBER() OVER (ORDER BY revenue DESC, movie_id ASC) AS revenue_rank,
        COUNT(*) OVER () AS movies_with_revenue
    FROM movie_scores
    WHERE revenue > 0
)
SELECT
    title,
    revenue AS box_office_revenue,
    CAST(ROUND(movielens_rating_10, 3) AS DECIMAL(10, 3)) AS movielens_score,
    imdb_rating_10 AS imdb_score,
    revenue_rank
FROM revenue_ranked
WHERE revenue_rank <= CEIL(movies_with_revenue / 4.0)
  AND movielens_rating_10 >= 8
  AND imdb_rating_10 >= 8
ORDER BY revenue_rank
""".strip()

GENRE_DETAIL = """
WITH top_genre AS (
    SELECT genre_id, genre_name
    FROM movie_genre_scores
    WHERE genre_name IS NOT NULL
    GROUP BY genre_id, genre_name
    ORDER BY AVG(absolute_rating_gap) DESC, COUNT(DISTINCT movie_id) DESC, genre_name ASC
    LIMIT 1
)
SELECT
    movies.genre_name,
    movies.title,
    CAST(ROUND(movies.movielens_rating_10, 3) AS DECIMAL(10, 3)) AS movielens_score,
    movies.imdb_rating_10 AS imdb_score,
    CAST(ROUND(movies.absolute_rating_gap, 3) AS DECIMAL(10, 3)) AS absolute_gap
FROM movie_genre_scores AS movies
JOIN top_genre AS best ON movies.genre_id = best.genre_id AND movies.genre_name = best.genre_name
ORDER BY movies.absolute_rating_gap DESC, movies.movielens_rating_count DESC, movies.movie_id ASC
LIMIT 10
""".strip()

QUERIES = (
    ("q1_rating_gap_by_genre", "Average absolute MovieLens–IMDb score difference by TMDB genre.", GENRES),
    (PROMOTION_QUERY_NAME, "Films in the top 25% by reported revenue with ratings of at least 8/10 on MovieLens and IMDb.", PROMOTION_CANDIDATES),
    ("q3_largest_gap_genre_details", "Film-level results for the TMDB genre with the largest average absolute gap.", GENRE_DETAIL),
)


def wait_for_duck():
    url = os.environ["DUCK_HEALTH_URL"]
    stop_at = time.monotonic() + 90
    while time.monotonic() < stop_at:
        try:
            with urlopen(url, timeout=3) as response:
                if response.status == 200:
                    return
        except (URLError, TimeoutError):
            time.sleep(1)
    raise RuntimeError(f"The Floci Athena query engine did not become ready at {url}.")


def confirm_gold_tables(glue):
    for name in ("movie_scores", "movie_genre_scores", "join_audit"):
        table = glue.get_table(DatabaseName=DATABASE, Name=name)["Table"]
        properties = table.get("Parameters", {})
        if properties.get("table_type", "").upper() != "ICEBERG" or not properties.get("metadata_location"):
            raise RuntimeError(f"Glue table {DATABASE}.{name} does not point to Iceberg metadata.")
        print(f"Glue table confirmed: {DATABASE}.{name}", flush=True)


def find_saved_q2(athena):
    previous = None
    for page in athena.get_paginator("list_named_queries").paginate(WorkGroup="primary"):
        for query_id in page.get("NamedQueryIds", []):
            saved = athena.get_named_query(NamedQueryId=query_id)["NamedQuery"]
            if saved["Database"] != DATABASE:
                continue
            if saved["Name"] == PROMOTION_QUERY_NAME:
                return saved
            if saved["Name"] == PREVIOUS_Q2_NAME:
                previous = saved
    return previous


def save_named_query(athena, name, description, query):
    if name == PROMOTION_QUERY_NAME:
        saved = find_saved_q2(athena)
        if saved:
            updates = {"Name": name, "Description": description, "QueryString": query}
            query_id = saved["NamedQueryId"]
            if any(saved.get(key) != value for key, value in updates.items()):
                athena.update_named_query(NamedQueryId=query_id, **updates)
            return query_id
    params = {"Database": DATABASE, "Name": name, "Description": description, "QueryString": query}
    token = hashlib.sha256(json.dumps(params, sort_keys=True).encode()).hexdigest()
    return athena.create_named_query(**params, ClientRequestToken=token)["NamedQueryId"]


def execute(athena, bucket, query):
    query_id = athena.start_query_execution(
        QueryString=query,
        QueryExecutionContext={"Database": DATABASE},
        ResultConfiguration={"OutputLocation": f"s3://{bucket}/athena-results/"},
    )["QueryExecutionId"]
    stop_at = time.monotonic() + 180
    while time.monotonic() < stop_at:
        state = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]["Status"]
        if state["State"] == "SUCCEEDED":
            break
        if state["State"] in {"FAILED", "CANCELLED"}:
            raise RuntimeError(f"Athena query {query_id} {state['State']}: {state.get('StateChangeReason', '')}")
        time.sleep(1)
    else:
        raise TimeoutError(f"Athena query {query_id} was still running after three minutes.")

    columns = None
    rows = []
    pagination = {}
    while True:
        result = athena.get_query_results(QueryExecutionId=query_id, **pagination)
        result_set = result["ResultSet"]
        if columns is None:
            columns = [column["Name"] for column in result_set["ResultSetMetadata"]["ColumnInfo"]]
        page = []
        for row in result_set.get("Rows", []):
            cells = [item.get("VarCharValue", "") for item in row["Data"]]
            page.append(cells + [""] * (len(columns) - len(cells)))
        if not pagination and page and page[0] == columns:
            page = page[1:]
        rows.extend(page)
        next_token = result.get("NextToken")
        if not next_token:
            return query_id, columns, rows
        pagination = {"NextToken": next_token}


def markdown_cells(values):
    return "| " + " | ".join(str(value).replace("|", r"\|").replace("\n", " ") for value in values) + " |"


def write_findings(results, movie_count, revenue_count):
    top_quartile_count = (revenue_count + 3) // 4
    sections = [
        "# Step 7: Athena results",
        "",
        f"Gold coverage includes {movie_count} movies, of which {revenue_count} have positive reported TMDB revenue.",
        "MovieLens scores were multiplied by two to compare them with the IMDb 10-point scores.",
    ]
    for name, description, named_id, query_id, columns, rows in results:
        sections += ["", f"## {name}", "", description, "", f"Saved query ID {named_id}. Execution ID {query_id}."]
        sections.append("")
        if rows:
            sections += [markdown_cells(columns), markdown_cells(["---"] * len(columns))]
            sections += [markdown_cells(row) for row in rows]
        else:
            sections.append("This query returned no qualifying rows.")
        if name == "q1_rating_gap_by_genre" and rows:
            genre, count, average = rows[0]
            sections += [
                "",
                f"{genre} had the largest average absolute gap at {average} points, across {count} sampled movies in that genre.",
            ]
        if name == PROMOTION_QUERY_NAME:
            sections += [
                "",
                f"{len(rows)} of the {top_quartile_count} highest-revenue films met the 8/10 threshold on both platforms.",
            ]
            if rows:
                sections.append(f"{rows[0][0]} had the highest reported revenue among the qualifying films.")
    sections += [
        "",
        "## Limitations",
        "",
        "The sample selected the most-rated MovieLens titles within two periods, with a minimum of 20 MovieLens ratings. "
        "These comparisons apply to that sample. Films can appear in several genres, and results for a genre "
        "with few sampled movies depend strongly on individual films.",
        "The revenue ranking excludes zero or missing reported revenue. The top-quartile size is rounded up, "
        "and ties are resolved by MovieLens movie ID.",
    ]
    (REPORTS / "athena_findings.md").write_text("\n".join(sections) + "\n", encoding="utf-8")


def main():
    bucket = os.environ["S3_BUCKET"]
    endpoint = os.environ["FLOCI_ENDPOINT_URL"]
    region = os.environ["AWS_DEFAULT_REGION"]
    wait_for_duck()
    client_options = {
        "endpoint_url": endpoint,
        "region_name": region,
        "aws_access_key_id": "test",
        "aws_secret_access_key": "test",
    }
    glue = boto3.client("glue", **client_options)
    athena = boto3.client("athena", **client_options)
    confirm_gold_tables(glue)
    _, _, coverage = execute(
        athena,
        bucket,
        "SELECT COUNT(*) AS movies, "
        "COUNT(CASE WHEN revenue > 0 THEN 1 END) AS movies_with_revenue "
        "FROM movie_scores",
    )
    if len(coverage) != 1 or int(coverage[0][0]) == 0:
        raise RuntimeError("The Athena coverage query returned no Gold movies.")
    movie_count, revenue_count = map(int, coverage[0])
    print(f"Athena read {movie_count} Gold movies; {revenue_count} have positive reported revenue.", flush=True)

    results = []
    for name, description, query in QUERIES:
        query_id, columns, rows = execute(athena, bucket, query)
        named_id = save_named_query(athena, name, description, query)
        results.append((name, description, named_id, query_id, columns, rows))
        print(f"{name}: {len(rows)} result rows. Saved query {named_id}.", flush=True)

    for name, _, _, _, columns, rows in results:
        with (REPORTS / f"{name}.csv").open("w", encoding="utf-8", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(columns)
            writer.writerows(rows)
    write_findings(results, movie_count, revenue_count)
    print("Athena complete. Results written to reports/athena_findings.md and three CSVs.", flush=True)


if __name__ == "__main__":
    main()
