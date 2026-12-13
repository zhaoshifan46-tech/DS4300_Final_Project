# Step 7: Athena results

Gold coverage includes 200 movies, of which 200 have positive reported TMDB revenue.
MovieLens scores were multiplied by two to compare them with the IMDb 10-point scores.

## q1_rating_gap_by_genre

Average absolute MovieLens–IMDb score difference by TMDB genre.

Saved query ID bc20dbc5-1696-4350-96ea-44f12d69cd71. Execution ID 2dedb3b6-5c3f-485f-ba69-e92a281854d7.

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

## q2_high_revenue_promotion_candidates

Films in the top 25% by reported revenue with ratings of at least 8/10 on MovieLens and IMDb.

Saved query ID 114dfd66-1990-40ec-b9cd-916012b4856e. Execution ID 99dd236f-172d-4f4d-99e6-c89986f138a5.

| title | box_office_revenue | movielens_score | imdb_score | revenue_rank |
| --- | --- | --- | --- | --- |
| The Lord of the Rings: The Return of the King | 1118888979.00 | 8.238 | 9.0 | 10 |
| Toy Story 3 | 1067316101.00 | 8.218 | 8.3 | 13 |
| The Dark Knight | 1008480529.00 | 8.477 | 9.1 | 21 |
| The Lord of the Rings: The Two Towers | 926287400.00 | 8.043 | 8.8 | 25 |
| The Lord of the Rings: The Fellowship of the Ring | 871368364.00 | 8.212 | 8.9 | 26 |
| Inception | 839030630.00 | 8.133 | 8.8 | 30 |
| Star Wars | 775398007.00 | 8.462 | 8.6 | 35 |
| Guardians of the Galaxy | 772776600.00 | 8.102 | 8.0 | 36 |
| Forrest Gump | 677387716.00 | 8.328 | 8.8 | 46 |

9 of the 50 highest-revenue films met the 8/10 threshold on both platforms.
The Lord of the Rings: The Return of the King had the highest reported revenue among the qualifying films.

## q3_largest_gap_genre_details

Film-level results for the TMDB genre with the largest average absolute gap.

Saved query ID 2b9e0122-d7f5-4461-a795-bc379a9bd1a5. Execution ID d722ad9b-9787-4178-9bd7-826e42c889cf.

| genre_name | title | movielens_score | imdb_score | absolute_gap |
| --- | --- | --- | --- | --- |
| Horror | The Cabin in the Woods | 8.045 | 7.0 | 1.045 |
| Horror | Black Swan | 7.262 | 8.0 | 0.738 |
| Horror | Alien | 7.938 | 8.4 | 0.462 |
| Horror | Prometheus | 6.593 | 7.0 | 0.407 |

## Limitations

The sample selected the most-rated MovieLens titles within two periods, with a minimum of 20 MovieLens ratings. These comparisons apply to that sample. Films can appear in several genres, and results for a genre with few sampled movies depend strongly on individual films.
The revenue ranking excludes zero or missing reported revenue. The top-quartile size is rounded up, and ties are resolved by MovieLens movie ID.
