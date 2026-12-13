# DS4300 Final Project

This project compares movie ratings from MovieLens and IMDb. TMDB adds the movie details, including genres, release dates, and reported box office revenue. I wanted to see where the ratings disagree and which box office hits could be good candidates for promotion.

## Questions

1. Which movie genres have the largest average absolute rating gap between MovieLens and IMDb?
2. Among the top 25% of sampled movies by reported box office revenue, which ones scored at least 8 out of 10 on both MovieLens and IMDb and could be shortlisted for promotion?

## Data

1. **MovieLens Latest Small** provides individual ratings and the links between MovieLens, IMDb, and TMDB movie IDs. [GroupLens download page](https://grouplens.org/datasets/movielens/latest/)
2. **IMDb Ratings** provides an average rating and a vote count for each title. The file used here is `title.ratings.tsv.gz`. [IMDb datasets](https://developer.imdb.com/non-commercial-datasets/)
3. **TMDB Movie Details** provides genres, release dates, and reported box office revenue. [TMDB Movie Details API](https://developer.themoviedb.org/reference/movie-details)

The sample includes the 100 movies with the most MovieLens ratings from before 2010 and another 100 from 2010 onward. Each selected title had at least 20 MovieLens ratings and a TMDB ID.

## Setup

Open this project folder in a terminal and start Docker Desktop. The download script also needs Python 3.

You can download the MovieLens and IMDb files from the links above. These commands also put them in the right place.

```bash
mkdir -p data reports

curl -fL https://files.grouplens.org/datasets/movielens/ml-latest-small.zip \
  -o data/ml-latest-small.zip
unzip -n data/ml-latest-small.zip -d data

curl -fL https://datasets.imdbws.com/title.ratings.tsv.gz \
  -o data/title.ratings.tsv.gz
```

After this, the MovieLens CSVs should be in `data/ml-latest-small/`, and the IMDb archive should be at `data/title.ratings.tsv.gz`. Keep the IMDb file compressed.

Run the TMDB download script next.

```bash
python3 download_tmdb.py
```

When prompted, enter your **TMDB API Read Access Token**. The script saves the JSON files in `data/tmdb/` and reuses any valid files already there. [How to get a TMDB API Read Access Token](https://developer.themoviedb.org/docs/authentication-application)

## Run the pipeline

```bash
docker compose up --build -d
docker compose wait athena
docker compose logs --tail=60 athena
```

The pipeline runs locally with Floci. Floci provides the S3, Glue, and Athena interfaces, so an AWS account is unnecessary. The first run may take longer while Docker downloads the images and Spark downloads its packages. The run is complete when the Athena logs show **Athena complete**.

## What the pipeline does

1. **Sources and Bronze.** PostgreSQL holds MovieLens and IMDb, and MongoDB holds the TMDB JSON. The Bronze step exports the source data into S3 and records file counts in manifests. Rerunning it on the same UTC date uses the same file paths.
2. **Silver.** Spark sets data types, standardizes IMDb IDs, checks for duplicate rows, and puts TMDB genres in a separate table. The cleaned data is saved as Iceberg tables.
3. **Gold.** Spark calculates each movie's average MovieLens rating, converts it to a score out of 10, and joins it to IMDb and TMDB. The final tables contain 200 matched movies and 564 movie and genre pairs.
4. **Validation and Athena.** The validation job checks counts and keys and follows three movies through the pipeline. Athena reads the Gold tables through Glue and saves and runs three queries.

## Results

Horror had the largest average absolute rating gap at **0.663 points**. I would be careful about drawing a broader conclusion since the sample had only **four horror movies**.

All 200 sampled movies had positive reported TMDB revenue. Of the **50 movies with the highest reported revenue**, **9** scored at least 8 out of 10 on both platforms. **The Lord of the Rings: The Return of the King** had the highest reported revenue among those nine. It scored **8.238** on MovieLens and **9.0** on IMDb.

The results describe the selected MovieLens sample. Movies can belong to more than one genre, so each movie can contribute to several genre averages.

The run writes `reports/validation.md`, `reports/athena_findings.md`, and three query result CSVs in `reports/`.
