import argparse
import csv
import getpass
import json
import os
import re
import time
from collections import Counter
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


DATA = Path(__file__).resolve().parent / "data"
MOVIELENS = DATA / "ml-latest-small"
OUTPUT = DATA / "tmdb"
MIN_RATINGS = 20
PER_PERIOD = 100
CUTOFF_YEAR = 2010


def sample_plan():
    with (MOVIELENS / "ratings.csv").open(encoding="utf-8", newline="") as file:
        votes = Counter(row["movieId"] for row in csv.DictReader(file))
    with (MOVIELENS / "links.csv").open(encoding="utf-8", newline="") as file:
        tmdb_ids = {row["movieId"]: row["tmdbId"] for row in csv.DictReader(file) if row["tmdbId"]}

    before, after = [], []
    with (MOVIELENS / "movies.csv").open(encoding="utf-8", newline="") as file:
        for row in csv.DictReader(file):
            movie_id = row["movieId"]
            year = re.search(r"\((\d{4})\)$", row["title"].strip())
            if not year or movie_id not in tmdb_ids or votes[movie_id] < MIN_RATINGS:
                continue
            year = int(year[1])
            group = before if year < CUTOFF_YEAR else after
            group.append((movie_id, int(tmdb_ids[movie_id]), year, votes[movie_id]))

    def rank(movie):
        return (-movie[3], int(movie[0]))

    return sorted(before, key=rank)[:PER_PERIOD] + sorted(after, key=rank)[:PER_PERIOD]


def has_movie(path, movie_id):
    if not path.is_file():
        return False
    try:
        return json.loads(path.read_bytes()).get("id") == movie_id
    except (ValueError, AttributeError):
        return False


def fetch_movie(movie_id, token):
    request = Request(
        f"https://api.themoviedb.org/3/movie/{movie_id}?language=en-US",
        headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
    )
    for attempt in range(4):
        try:
            with urlopen(request, timeout=20) as response:
                payload = response.read()
            if json.loads(payload).get("id") != movie_id:
                raise RuntimeError(f"TMDB returned an unexpected movie for ID {movie_id}.")
            return payload
        except HTTPError as error:
            if error.code == 404:
                return None
            if error.code in (401, 403):
                raise RuntimeError("TMDB rejected the API Read Access Token.") from None
            if error.code not in (429, 500, 502, 503, 504) or attempt == 3:
                raise RuntimeError(f"TMDB request for {movie_id} failed with HTTP {error.code}.") from None
            delay = error.headers.get("Retry-After", "")
            time.sleep(int(delay) if delay.isdecimal() else 2 ** attempt)
        except (URLError, TimeoutError) as error:
            if attempt == 3:
                raise RuntimeError(f"Could not reach TMDB for movie {movie_id}. Run again to resume.") from error
            time.sleep(2 ** attempt)


def save_movie(path, payload):
    with NamedTemporaryFile(dir=path.parent, prefix=".tmdb-", suffix=".tmp", delete=False) as file:
        temporary = Path(file.name)
        try:
            file.write(payload)
        except Exception:
            temporary.unlink(missing_ok=True)
            raise
    try:
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description="Cache the TMDB details for the selected MovieLens sample.")
    parser.add_argument("--plan", action="store_true", help="Print the sample size without calling TMDB.")
    args = parser.parse_args()
    sample = sample_plan()
    before = sum(year < CUTOFF_YEAR for _, _, year, _ in sample)
    print(f"Selected {len(sample)} films ({before} before 2010 and {len(sample) - before} from 2010 onward).", flush=True)
    if args.plan:
        return

    OUTPUT.mkdir(parents=True, exist_ok=True)
    pending = any(not has_movie(OUTPUT / f"{movie_id}.json", movie_id) for _, movie_id, _, _ in sample)
    token = os.environ.get("TMDB_TOKEN", "").strip()
    if pending and not token:
        token = getpass.getpass("Paste your TMDB API Read Access Token: ").strip()
        if not token:
            raise SystemExit("Please enter your TMDB API Read Access Token.")

    results = []
    for position, (movielens_id, tmdb_id, year, votes) in enumerate(sample, 1):
        path = OUTPUT / f"{tmdb_id}.json"
        status = "cached"
        if not has_movie(path, tmdb_id):
            payload = fetch_movie(tmdb_id, token)
            if payload is None:
                status = "not_found"
                print(f"TMDB {tmdb_id}: no detail found (404).", flush=True)
            else:
                save_movie(path, payload)
                status = "downloaded"
            time.sleep(0.25)
        results.append((movielens_id, tmdb_id, year, votes, status))
        if position % 20 == 0 or position == len(sample):
            print(f"Processed {position}/{len(sample)}.", flush=True)

    with (DATA / "tmdb_sample.csv").open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(["movie_id", "tmdb_id", "movielens_release_year", "movielens_ratings", "status"])
        writer.writerows(results)
    counts = Counter(row[-1] for row in results)
    print(f"TMDB ready: {counts['cached'] + counts['downloaded']}; missing: {counts['not_found']}.", flush=True)


if __name__ == "__main__":
    main()
