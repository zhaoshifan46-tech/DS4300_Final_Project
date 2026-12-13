# Step 6: Validation

Bronze snapshot: 2026-12-13 (UTC). Source baselines come from the extract manifests.

| Silver table | Source rows | Bronze rows | Spark input rows | Silver rows | Exact duplicates removed |
|---|---:|---:|---:|---:|---:|
| imdb_ratings | 1,742,828 | 1,742,828 | 1,742,828 | 1,742,828 | 0 |
| movielens_links | 9,742 | 9,742 | 9,742 | 9,742 | 0 |
| movielens_movies | 9,742 | 9,742 | 9,742 | 9,742 | 0 |
| movielens_ratings | 100,836 | 100,836 | 100,836 | 100,836 | 0 |
| movielens_tags | 3,683 | 3,683 | 3,683 | 3,683 | 0 |
| tmdb_genres | — | — | 564 | 564 | 0 |
| tmdb_movies | 200 | 200 | 200 | 200 | 0 |
| tmdb_origin_countries | — | — | 207 | 207 | 0 |
| tmdb_production_companies | — | — | 582 | 582 | 0 |
| tmdb_production_countries | — | — | 257 | 257 | 0 |
| tmdb_spoken_languages | — | — | 350 | 350 | 0 |

TMDB child-table input counts are the array elements emitted by Spark before deduplication. The parent JSON is the source for these derived rows.

| Gold table | Expected rows | Actual rows | Unique key | Count basis |
|---|---:|---:|---|---|
| movie_scores | 200 | 200 | movie_id | Inner join output for ratings_to_tmdb |
| movie_genre_scores | 564 | 564 | movie_id, genre_id | Inner join output for movie_scores_to_genres |

All checked Gold join keys were non-null. Each table's stated key was unique.

| Join | Left unmatched | Right unmatched | Joined rows |
|---|---:|---:|---:|
| movielens_movies_to_links | 0 | 0 | 9,742 |
| movielens_links_to_rating_averages | 18 | 0 | 9,724 |
| movielens_to_imdb | 23 | 1,733,127 | 9,701 |
| ratings_to_tmdb | 9,501 | 0 | 200 |
| movie_scores_to_genres | 0 | 0 | 564 |

## Three record traces

### Toy Story

- **Source** PostgreSQL MovieLens ID 1, IMDb link 0114709, 215 MovieLens ratings averaging 3.921/5. MongoDB TMDB ID 862. IMDb rating 8.3/10.
- **Bronze** Raw CSVs retained MovieLens link 0114709 and IMDb identifier tt0114709. Raw TMDB JSON retained the release date 1995-11-22 and nested genres.
- **Silver** MovieLens link normalized to tt0114709. The TMDB release date was typed as a date, and genres became child rows (Adventure, Animation, Comedy, Family).
- **Gold** One row in movie_scores has MovieLens 7.842/10, IMDb 8.3/10, and a signed MovieLens-minus-IMDb gap of -0.458.

### The Avengers

- **Source** PostgreSQL MovieLens ID 89745, IMDb link 0848228, 69 MovieLens ratings averaging 3.870/5. MongoDB TMDB ID 24428. IMDb rating 8.0/10.
- **Bronze** Raw CSVs retained MovieLens link 0848228 and IMDb identifier tt0848228. Raw TMDB JSON retained the release date 2012-04-25 and nested genres.
- **Silver** MovieLens link normalized to tt0848228. The TMDB release date was typed as a date, and genres became child rows (Action, Adventure, Science Fiction).
- **Gold** One row in movie_scores has MovieLens 7.739/10, IMDb 8.0/10, and a signed MovieLens-minus-IMDb gap of -0.261.

### Interstellar

- **Source** PostgreSQL MovieLens ID 109487, IMDb link 0816692, 73 MovieLens ratings averaging 3.993/5. MongoDB TMDB ID 157336. IMDb rating 8.7/10.
- **Bronze** Raw CSVs retained MovieLens link 0816692 and IMDb identifier tt0816692. Raw TMDB JSON retained the release date 2014-11-04 and nested genres.
- **Silver** MovieLens link normalized to tt0816692. The TMDB release date was typed as a date, and genres became child rows (Adventure, Drama, Science Fiction).
- **Gold** One row in movie_scores has MovieLens 7.986/10, IMDb 8.7/10, and a signed MovieLens-minus-IMDb gap of -0.714.
