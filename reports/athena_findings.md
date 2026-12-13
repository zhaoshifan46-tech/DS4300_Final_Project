# Step 7: Athena results

Gold coverage includes 200 movies, of which 100 have a TMDB release date in 2010 or later.
MovieLens scores were multiplied by two to compare them with the IMDb 10-point scores.

## q1_rating_gap_by_genre

Average absolute MovieLens–IMDb score difference by TMDB genre.

Saved query ID 48d20795-ae0b-4695-9406-4f6ef1d35d46. Execution ID 9e818e3e-2625-408f-88df-3297fa05f149.

| genre_name | movie_count | avg_absolute_gap |
| --- | --- | --- |
| Horror | 4 | 0.663 |
| Music | 1 | 0.421 |
| Mystery | 17 | 0.388 |
| Comedy | 47 | 0.386 |
| Romance | 20 | 0.374 |
| Crime | 36 | 0.373 |
| Fantasy | 31 | 0.350 |
| Family | 25 | 0.348 |
| Thriller | 52 | 0.335 |
| Drama | 69 | 0.334 |
| Western | 4 | 0.309 |
| Science Fiction | 63 | 0.303 |
| Action | 85 | 0.296 |
| Adventure | 81 | 0.289 |
| War | 4 | 0.284 |
| Animation | 19 | 0.268 |
| History | 6 | 0.205 |

Horror had the largest average absolute gap at 0.663 points, across 4 sampled movies in that genre.

## q2_recent_movies_higher_on_movielens

Films released since 2010 with the largest positive MovieLens–IMDb score gaps.

Saved query ID 0f818876-85dd-4ddf-8c97-35acd8d76b7c. Execution ID 3eb03947-e982-425d-b859-861130f1d114.

| title | release_date | movielens_rating_count | movielens_score | imdb_score | movielens_minus_imdb |
| --- | --- | --- | --- | --- | --- |
| The Hunger Games: Mockingjay - Part 1 | 2014-11-19 | 23 | 7.739 | 6.6 | 1.139 |
| The Cabin in the Woods | 2012-04-12 | 22 | 8.045 | 7.0 | 1.045 |
| Bridesmaids | 2011-05-13 | 21 | 7.524 | 6.8 | 0.724 |
| Easy A | 2010-09-16 | 27 | 7.593 | 7.0 | 0.593 |
| Crazy, Stupid, Love. | 2011-07-28 | 31 | 7.968 | 7.4 | 0.568 |
| 21 Jump Street | 2012-03-14 | 26 | 7.731 | 7.2 | 0.531 |
| Limitless | 2011-03-17 | 30 | 7.900 | 7.4 | 0.500 |
| Logan | 2017-02-28 | 25 | 8.560 | 8.1 | 0.460 |
| The Town | 2010-09-15 | 22 | 7.909 | 7.5 | 0.409 |
| Harry Potter and the Deathly Hallows: Part 1 | 2010-11-17 | 47 | 7.979 | 7.7 | 0.279 |

The Hunger Games: Mockingjay - Part 1 had the largest positive difference at 1.139 points on the 10-point scale.

## q3_largest_gap_genre_details

Film-level results for the TMDB genre with the largest average absolute gap.

Saved query ID 52a5a62a-f523-48e0-8784-1036d08386c3. Execution ID 581b63ff-c9e9-45d8-995b-4d1a3cffc47c.

| genre_name | title | movielens_score | imdb_score | absolute_gap |
| --- | --- | --- | --- | --- |
| Horror | The Cabin in the Woods | 8.045 | 7.0 | 1.045 |
| Horror | Black Swan | 7.262 | 8.0 | 0.738 |
| Horror | Alien | 7.938 | 8.4 | 0.462 |
| Horror | Prometheus | 6.593 | 7.0 | 0.407 |

## Limitations

The sample selected the most-rated MovieLens titles within two periods, with a minimum of 20 MovieLens ratings. These comparisons apply to that sample. Films can appear in several genres, and results for a genre with few sampled movies depend strongly on individual films.
