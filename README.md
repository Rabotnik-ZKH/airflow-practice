# TikTok review pipeline

Local Airflow 3 stack that cleans Google Play reviews for TikTok and loads them into MongoDB.

## Start the stack

From this directory:

```bash
docker compose up -d
```

Airflow UI: [http://localhost:8080](http://localhost:8080) (user `airflow`, password `airflow`).

Unpause `process_data_dag` and `load_processed_data`, then trigger `process_data_dag`. The DAG has no timetable: it runs only when triggered. The file sensor waits up to one hour for `tiktok_google_play_reviews.csv`. The load DAG runs when the processing DAG publishes the `processed_tiktok_reviews` asset.

## Input file

Put the source CSV at `input/tiktok_google_play_reviews.csv`. That folder is mounted in the containers at `/opt/airflow/input`.

`process_data_dag` writes the cleaned file to `input/processed/tiktok_reviews.csv` and leaves it in place.

## DAGs

`process_data_dag` (`dags/process_data_dag.py`) waits for the CSV, then branches:

- an empty file runs `log_empty_file`, which echoes that the file is empty
- a file with rows runs the `process_data` task group: strip emoji and other symbols from `content`, replace nulls, the literal `null`, and empty strings with `-`, then rename `at` to `created_date` and sort newest first

![process_data_dag graph](docs/process_data_dag.png)

`load_processed_data` (`dags/load_processed_data_dag.py`) is scheduled on that asset. It clears `tiktok.reviews`, then inserts the rows again, so a second run replaces the collection instead of appending. `score` is stored as a numeric `rating`, and `created_date` is stored as a BSON date.

![load_processed_data graph](docs/load_processed_data.png)

## MongoDB

MongoDB 7 from this project is published on `localhost:27018`, so it does not collide with a local MongoDB on `27017`. Inside Docker, Airflow still uses host `mongo` and port `27017`. The Airflow connection is `mongo_default`:

```text
mongo://mongo:27017/tiktok
```

Database `tiktok`, collection `reviews`. From the host, including MongoDB Compass:

```bash
mongosh mongodb://localhost:27018/tiktok
```

## Aggregations

Top 5 comments:

```javascript
db.reviews.aggregate([
  { $group: { _id: "$content", count: { $sum: 1 } } },
  { $sort: { count: -1 } },
  { $limit: 5 }
])
```

Comments shorter than 5 characters:

```javascript
db.reviews.aggregate([
  { $match: { $expr: { $lt: [{ $strLenCP: "$content" }, 5] } } }
])
```

Average rating per day:

```javascript
db.reviews.aggregate([
  {
    $group: {
      _id: { $dateTrunc: { date: "$created_date", unit: "day" } },
      avg_rating: { $avg: "$rating" }
    }
  },
  { $sort: { _id: 1 } }
])
```
