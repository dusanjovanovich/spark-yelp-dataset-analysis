# Spark: Yelp dataset analysis

Exploratory analysis of a Yelp dataset with Apache Spark in Java, built in 2020 for a big data course. The first part works with plain RDDs: counts, aggregations, a correlation and some graph statistics over the users' friendship graph. The second part does the same kind of work with DataFrames and Spark SQL.

A follow-up project, `spark-yelp-sentiment-analysis`, uses the same review data for sentiment analysis.

## Dataset

Three files with a header row. The business and review files are tab-separated, and the graph file is comma-separated:

| File | Rows | Content |
|---|---|---|
| `yelp_businesses.csv` | 192,609 | id, name, address, city, postal code, lat/lng, stars, categories, ... |
| `yelp_top_reviewers_with_reviews.csv` | 883,737 | review id, user id, business id, review text (Base64), timestamp |
| `yelp_top_users_friendship_graph.csv` | 1,938,472 | `src_user_id,dst_user_id` edges |

The files are over 1 GB together, so they aren't in the repository. Put them in `src/main/resources/`.

## How it works

```
 src/main/resources/*.csv
          |
          v
 textFile() -> RDD[String] -> RemoveHeader -> split("\t")
          |
          +--> Task01  count rows per file
          +--> Task02  reviews: distinct users, lengths,
          |            top businesses, per year, PCC
          +--> Task03  businesses: ratings per city,
          |            categories, centroids per postal code
          +--> Task04  friendship graph: in/out degrees
          |
          +--> Task05  same files as DataFrames with
          |            explicit schemas
          +--> Task06  Spark SQL: join, temp view,
                       GROUP BY / ORDER BY
          |
          v
 ./output-XX.csv  (one file per subtask)
```

Each task is its own runnable class with a `main` method. The shared code lives in `src/main/java/helpers`:

- `DatasetUtils` decodes Base64 review text, extracts years and dates from timestamps, averages iterators, computes geographic centroids, and strips CSV headers per partition.
- `OutputUtils` writes the result files.
- `Schemas` holds the `StructType` schemas for the DataFrame tasks.

## Tasks and results

### Task 1: row counts

Each file is loaded into its own RDD and the header row is removed. `count()` gives the row numbers listed in the dataset table above.

### Task 2: reviews

| Question | Approach | Result |
|---|---|---|
| Distinct users | `map(user_id).distinct().count()` | 4,521 |
| Average review length | decode Base64, `map(length)`, average | 856.8 characters |
| Top 10 businesses by number of reviews | `reduceByKey`, swap, `sortByKey(false)` | top one has 411 reviews |
| Reviews per year | `mapToPair(year, 1)`, `reduceByKey` | see below |
| First and last review | `min` / `max` over timestamps | 2004-12-19 19:47 and 2018-11-14 17:10 |
| Pearson correlation between a user's review count and average review length | join two pair RDDs, accumulators for the sums | see the note below |

```
 reviews per year (2018 ends in November)
 2004 |                                            2
 2005 |                                          215
 2006 |                                          915
 2007 | ##                                     6,253
 2008 | #####                                 17,262
 2009 | ########                              24,880
 2010 | ################                      49,406
 2011 | #######################               73,947
 2012 | ##########################            83,385
 2013 | ###############################       98,336
 2014 | ################################     100,530
 2015 | ##################################   109,805
 2016 | #################################### 114,744
 2017 | #################################### 114,140
 2018 | ############################          89,917
```

### Task 3: businesses

| Question | Approach |
|---|---|
| Average rating per city | `groupByKey(city)`, average of stars |
| Top 10 categories | `flatMap` the comma-separated categories, `reduceByKey`, sort |
| Geographic centroid per postal code | `groupByKey(postal_code)`, mean lat/lng |

The most common categories are Restaurants (59,371), Shopping (31,878), Food (29,989), Home Services (19,729) and Beauty & Spas (19,370).

### Task 4: friendship graph

The top 10 users by in-degree and by out-degree come from `reduceByKey` on the source and destination columns. The mean and median degrees come from the same RDDs:

| | Mean | Median |
|---|---|---|
| Out-degree | 12.06 | 1 |
| In-degree | 3.86 | 1 |

A median of 1 with a much higher mean shows the usual long tail: most users have one or two friends in the graph, and a few have thousands.

### Task 5: DataFrames

Each file is loaded with a `SparkSession` and an explicit schema from `Schemas`, and the schemas are printed to `output-05.txt`.

### Task 6: Spark SQL

The DataFrames are registered as temporary views (`businesses` and `reviewers`) and queried with SQL. These are the queries from my original write-up. The `Task06DBase` class in this repository is an empty stub, because that code never made it into the commit.

```sql
-- a) reviews joined with their businesses
SELECT businesses.business_id, businesses.name,
       reviewers.review_id, reviewers.review_date
FROM businesses
INNER JOIN reviewers ON businesses.business_id = reviewers.business_id;

-- c) top 20 reviewers
SELECT user_id, COUNT(*) AS reviewed
FROM reviewers
GROUP BY user_id
ORDER BY reviewed DESC;   -- first 20 rows printed
```

In b), the join result is saved with `createOrReplaceTempView("temporary_table")` and queried again to show that the view works.

## Running

You need Java 8 and Maven. Spark 2.4.5 is pulled in as a dependency and runs in local mode (`local[*]`), so no cluster is needed.

```bash
mvn package
mvn exec:java -Dexec.mainClass=Task02ReviewTable
```

Or open the project in Eclipse or IntelliJ and run any of `Task01` to `Task05` directly. Results are written to the working directory as `output-XX.csv`. `Main.java` is just a scratch class that prints a schema.

## Notes

The correlation in task 2f comes out as 0.99999998, which is too good to be true. The code computes the two "means" as sums and never divides them by the number of users, which pushes the coefficient toward 1. Dividing both by the user count before the accumulator pass would fix it.

## License

MIT, see [LICENSE](LICENSE).
