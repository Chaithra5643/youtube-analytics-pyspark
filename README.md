# YouTube Analytics Pipeline (PySpark)

An end-to-end data engineering project that processes video metadata, channel profiles, viewer comments and trending logs using **PySpark** and the **Medallion architecture** (Bronze → Silver → Gold).

## Dataset

| File | Format | Rows |
|------|--------|------|
| videos.csv | CSV | 400,000 |
| channels.json | JSON | 5,000 |
| comments.avro | Avro | 200,000 |
| trending.json | JSON | 50,000 |

The data is synthetic (computer-generated) and used for learning purposes. `generate_data.py` can recreate a similar dataset.

## Architecture

- **Bronze:** raw ingestion of CSV, JSON and Avro files
- **Silver:** cleaning, deduplication, spam filtering, derived columns (video length class, engagement rate, virality score, channel size tier)
- **Gold:** business-ready KPIs written as CSV and partitioned Parquet

## PySpark concepts used

- Joins: broadcast, inner, left, left anti, right
- Window functions: RANK, PERCENT_RANK, NTILE, LAG, rolling AVG, cumulative SUM, ROW_NUMBER
- `F.split()` + `F.explode()` to flatten pipe-separated tags
- Aggregations with `groupBy().agg()`
- `coalesce()` / `repartition()` for output control
- Spark SQL analytics

## Outputs

- `channel_performance`: views, revenue and engagement per channel
- `video_rankings`: rank, percentile and view share per category
- `tag_analysis`: tag popularity by total views
- `sentiment`: comment sentiment by category, country and channel tier
- `videos_partitioned`: enriched videos, partitioned by category and year

## How to run

1. Install Java 8 or 11 and Python 3.8+
2. `pip install pyspark==3.5.1 fastavro setuptools`
3. Put the 4 data files in a `data/` folder (or run `python generate_data.py`)
4. On Windows, place `winutils.exe` and `hadoop.dll` in `C:\hadoop\bin`
5. `python youtube_pipeline.py`

Results are written to `output/gold/`.

## Tech stack

Python, PySpark 3.5, Spark SQL, Parquet, Avro
