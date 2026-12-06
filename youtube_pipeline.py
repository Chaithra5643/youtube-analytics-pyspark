"""
╔══════════════════════════════════════════════════════════════════════╗
║  PROJECT 4 – YOUTUBE ANALYTICS PIPELINE                           ║
║  Domain    : Social Media / Content Analytics                      ║
║  Architecture : Medallion (Bronze → Silver → Gold)                 ║
║  PySpark Concepts: Joins, Window Functions, Broadcast,             ║
║                    Aggregations, Coalesce, Explode, UDF            ║
╚══════════════════════════════════════════════════════════════════════╝
"""

import os, sys
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["PATH"] += ";C:\\hadoop\\bin"

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import *

spark = (SparkSession.builder
    .appName("YouTubeAnalyticsPipeline")
    .master("local[*]")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.jars.packages", "org.apache.spark:spark-avro_2.12:3.5.1")
    .getOrCreate())

spark.sparkContext.setLogLevel("WARN")
BASE = "."

print("=" * 65)
print("  YOUTUBE ANALYTICS PIPELINE — MEDALLION ARCHITECTURE")
print("=" * 65)

# ════════════════════════════════════════════════════════════════════
#  BRONZE LAYER
# ════════════════════════════════════════════════════════════════════
print("\n🔴 BRONZE LAYER")

bronze_videos   = spark.read.option("header","true").option("inferSchema","true").csv(f"{BASE}/data/videos.csv")
bronze_channels = spark.read.json(f"{BASE}/data/channels.json")
bronze_comments = spark.read.format("avro").load(f"{BASE}/data/comments.avro")
bronze_trending = spark.read.json(f"{BASE}/data/trending.json")

print(f"  videos   : {bronze_videos.count():,}")
print(f"  channels : {bronze_channels.count():,}")
print(f"  comments : {bronze_comments.count():,}")
print(f"  trending : {bronze_trending.count():,}")

# ════════════════════════════════════════════════════════════════════
#  SILVER LAYER
# ════════════════════════════════════════════════════════════════════
print("\n🔵 SILVER LAYER")

# Length class and engagement rate (built-in Spark expressions; same names as before,
# but no Python worker needed, so they run reliably on Windows and are faster than UDFs)
def video_length_class(sec):
    return (F.when(sec.isNull(), "Unknown")
             .when(sec < 60,   "Short (<1min)")
             .when(sec < 600,  "Medium (1-10min)")
             .when(sec < 1800, "Long (10-30min)")
             .otherwise("Very Long (>30min)"))

def engagement_rate(views, likes, comments, shares):
    return (F.when(views > 0,
                   F.round((likes + comments + shares) / views * 100, 4))
             .otherwise(F.lit(0.0)))

# ── Silver Videos ────────────────────────────────────────────────────
silver_videos = (bronze_videos
    .withColumn("publish_date", F.to_timestamp("publish_date"))
    .withColumn("year",         F.year("publish_date"))
    .withColumn("month",        F.month("publish_date"))
    .withColumn("quarter",      F.quarter("publish_date"))
    .withColumn("day_of_week",  F.dayofweek("publish_date"))
    .withColumn("length_class", video_length_class(F.col("duration_sec")))
    .withColumn("engagement_rate_pct",
        engagement_rate(F.col("views"), F.col("likes"), F.col("comments"), F.col("shares")))
    .withColumn("like_ratio",
        F.when(F.col("likes") + F.col("dislikes") > 0,
               F.round(F.col("likes") / (F.col("likes") + F.col("dislikes")) * 100, 2))
         .otherwise(None))
    .withColumn("revenue_per_1k_views",
        F.when(F.col("views") > 0,
               F.round(F.col("revenue_usd") / F.col("views") * 1000, 4))
         .otherwise(0.0))
    .withColumn("virality_score",
        F.round((F.col("shares") * 5 + F.col("likes") * 2 + F.col("comments")) / F.greatest(F.col("views"), F.lit(1)) * 100, 4))
    .filter(F.col("views") >= 0)
    .dropDuplicates(["video_id"]))

# ── Tags explosion: extract individual tags ──────────────────────────
silver_video_tags = (bronze_videos
    .withColumn("tag", F.explode(F.split(F.col("tags"), "\\|")))
    .select("video_id","channel_id","category","tag","views","likes")
    .dropDuplicates(["video_id","tag"]))

# ── Silver Channels (small → broadcast) ─────────────────────────────
silver_channels = (bronze_channels.drop("category")
    .withColumn("created_date", F.to_timestamp("created_date"))
    .withColumn("channel_age_years",
        F.round(F.datediff(F.current_date(), F.to_date("created_date")) / 365.0, 1))
    .withColumn("size_tier",
        F.when(F.col("subscriber_count") >= 1000000, "Mega (>1M)")
         .when(F.col("subscriber_count") >= 100000,  "Large (100K-1M)")
         .when(F.col("subscriber_count") >= 10000,   "Mid (10K-100K)")
         .otherwise("Small (<10K)"))
    .dropDuplicates(["channel_id"]))

# ── Silver Comments ──────────────────────────────────────────────────
silver_comments = (bronze_comments
    .withColumn("posted_at", F.to_timestamp("posted_at"))
    .withColumn("hour", F.hour("posted_at"))
    .withColumn("is_peak", F.when(F.col("hour").between(17,22),1).otherwise(0))
    .filter(F.col("is_spam") == 0)
    .dropDuplicates(["comment_id"]))

# ── Silver Trending ──────────────────────────────────────────────────
silver_trending = (bronze_trending
    .withColumn("trending_date", F.to_timestamp("trending_date"))
    .withColumn("year", F.year("trending_date"))
    .withColumn("month", F.month("trending_date"))
    .dropDuplicates(["trending_id"]))

print(f"  silver_videos  : {silver_videos.count():,}")
print(f"  silver_channels: {silver_channels.count():,}")

# ════════════════════════════════════════════════════════════════════
#  JOINS
# ════════════════════════════════════════════════════════════════════
print("\n🔗 JOINS")

# BROADCAST JOIN: videos + channels (channels small)
silver_vids_enriched = (silver_videos
    .join(F.broadcast(silver_channels), on="channel_id", how="left"))
silver_vids_enriched.createOrReplaceTempView("silver_vids_enriched")

# INNER JOIN: videos that appeared in trending
trending_videos = (silver_trending
    .join(silver_videos.select("video_id","channel_id","category","views","likes","engagement_rate_pct","revenue_usd"),
          on="video_id", how="inner"))
print(f"  Videos appeared in trending (INNER): {trending_videos.count():,}")

# LEFT JOIN: all videos with trending data if available
all_videos_with_trending = (silver_videos
    .join(silver_trending.groupBy("video_id").agg(
            F.count("*").alias("trending_appearances"),
            F.min("rank").alias("best_rank"),
            F.countDistinct("country").alias("countries_trended")),
          on="video_id", how="left")
    .fillna({"trending_appearances": 0, "countries_trended": 0}))

# LEFT ANTI: videos never in trending
never_trending = (silver_videos.join(silver_trending.select("video_id").distinct(), on="video_id", how="left_anti"))
print(f"  Never-trending videos (ANTI JOIN): {never_trending.count():,}")

# RIGHT JOIN: trending entries for channels with no videos
trending_no_video = (silver_videos
    .join(silver_trending, on="video_id", how="right"))

# COMMENT-VIDEO JOIN
comment_video_joined = (silver_comments
    .join(silver_videos.select("video_id","channel_id","category","views","publish_date","is_short"),
          on="video_id", how="inner")
    .join(F.broadcast(silver_channels.select("channel_id","channel_name","country","size_tier")),
          on="channel_id", how="left"))

# ════════════════════════════════════════════════════════════════════
#  GOLD LAYER
# ════════════════════════════════════════════════════════════════════
print("\n🟡 GOLD LAYER")

# ── GOLD 1: Channel Performance Dashboard ────────────────────────────
gold_channel_perf = (silver_vids_enriched
    .groupBy("channel_id","channel_name","category","country","size_tier","monetized","verified","channel_age_years")
    .agg(
        F.count("video_id").alias("total_videos"),
        F.sum("views").alias("total_views"),
        F.sum("likes").alias("total_likes"),
        F.sum("comments").alias("total_comments"),
        F.sum("shares").alias("total_shares"),
        F.sum("revenue_usd").alias("total_revenue"),
        F.avg("engagement_rate_pct").alias("avg_engagement_rate"),
        F.avg("like_ratio").alias("avg_like_ratio"),
        F.avg("avg_watch_pct").alias("avg_watch_pct"),
        F.max("views").alias("max_video_views"),
        F.count(F.when(F.col("is_short")==1,1)).alias("shorts_count")
    )
    .withColumn("revenue_per_video",
        F.round(F.col("total_revenue")/F.col("total_videos"),2))
    .withColumn("views_per_video",
        F.round(F.col("total_views")/F.col("total_videos"),0)))

print("  ✅ Channel Performance:")
gold_channel_perf.show(5, truncate=False)

# ── GOLD 2: Category Performance ─────────────────────────────────────
gold_category = (silver_vids_enriched
    .groupBy("category","year","month","length_class")
    .agg(
        F.count("video_id").alias("video_count"),
        F.sum("views").alias("total_views"),
        F.sum("revenue_usd").alias("total_revenue"),
        F.avg("engagement_rate_pct").alias("avg_engagement"),
        F.avg("avg_watch_pct").alias("avg_watch_pct"),
        F.sum("is_short").alias("shorts_count"),
        F.avg("virality_score").alias("avg_virality")
    ))

# ── GOLD 3: Tag Popularity ───────────────────────────────────────────
gold_tags = (silver_video_tags
    .groupBy("tag","category")
    .agg(
        F.count("video_id").alias("video_count"),
        F.sum("views").alias("total_views"),
        F.avg("likes").alias("avg_likes")
    )
    .orderBy(F.col("total_views").desc()))

print("  ✅ Top Tags:")
gold_tags.show(10)

# ── GOLD 4: Comment Sentiment Analysis ──────────────────────────────
gold_sentiment = (comment_video_joined
    .groupBy("category","country","size_tier","sentiment")
    .agg(
        F.count("comment_id").alias("comment_count"),
        F.avg("likes").alias("avg_comment_likes"),
        F.sum(F.when(F.col("is_peak")==1,1).otherwise(0)).alias("peak_hour_comments")
    )
    .withColumn("sentiment_share",
        F.round(F.col("comment_count") / F.sum("comment_count").over(Window.partitionBy("category","country")) * 100, 2)))

print("  ✅ Comment Sentiment by Category:")
gold_sentiment.show(10)

# ════════════════════════════════════════════════════════════════════
#  WINDOW FUNCTIONS
# ════════════════════════════════════════════════════════════════════
print("\n🪟 WINDOW FUNCTIONS")

# ── Window 1: Top videos per category ───────────────────────────────
win_cat_views = Window.partitionBy("category").orderBy(F.col("views").desc())
gold_top_videos = (silver_vids_enriched
    .withColumn("rank_in_category",     F.rank().over(win_cat_views))
    .withColumn("views_percentile",     F.percent_rank().over(win_cat_views))
    .withColumn("views_decile",         F.ntile(10).over(win_cat_views))
    .withColumn("category_total_views", F.sum("views").over(Window.partitionBy("category")))
    .withColumn("category_view_share",  F.round(F.col("views")/F.col("category_total_views")*100,4)))

print("  ✅ Video Rank in Category:")
gold_top_videos.select("video_id","title","category","views","rank_in_category","views_percentile","category_view_share").show(8, truncate=True)

# ── Window 2: Channel monthly publish trend ──────────────────────────
win_channel_month = Window.partitionBy("channel_id").orderBy("year","month")
gold_channel_publish_trend = (silver_vids_enriched
    .groupBy("channel_id","channel_name","year","month")
    .agg(
        F.count("video_id").alias("videos_published"),
        F.sum("views").alias("monthly_views"),
        F.sum("revenue_usd").alias("monthly_revenue")
    )
    .withColumn("prev_month_views",  F.lag("monthly_views",1).over(win_channel_month))
    .withColumn("mom_view_growth",
        F.round((F.col("monthly_views")-F.col("prev_month_views"))/F.col("prev_month_views")*100,2))
    .withColumn("cumulative_views",
        F.sum("monthly_views").over(win_channel_month.rowsBetween(Window.unboundedPreceding,0)))
    .withColumn("rolling_3mo_views",
        F.avg("monthly_views").over(win_channel_month.rowsBetween(-2,0))))

print("  ✅ Channel Monthly Growth with lag/lead/running total:")
gold_channel_publish_trend.show(8)

# ── Window 3: Country trending rank ─────────────────────────────────
win_country_rank = Window.partitionBy("country","year").orderBy(F.col("trending_appearances").desc_nulls_last())
gold_video_country_rank = (all_videos_with_trending
    .join(F.broadcast(silver_channels.select("channel_id","country")), on="channel_id", how="left")
    .withColumn("country_rank", F.row_number().over(win_country_rank))
    .withColumn("country_total_views",
        F.sum("views").over(Window.partitionBy("country")))
    .withColumn("country_view_share",
        F.round(F.col("views")/F.col("country_total_views")*100,4)))

print("  ✅ Country Video Ranking:")
gold_video_country_rank.select("video_id","country","views","trending_appearances","country_rank").show(10)

# ── Window 4: Channel revenue cumulative over time ───────────────────
win_channel_rev = Window.partitionBy("channel_id").orderBy("publish_date").rowsBetween(Window.unboundedPreceding, 0)
silver_vids_cumrev = (silver_videos
    .withColumn("cumulative_revenue",   F.sum("revenue_usd").over(win_channel_rev))
    .withColumn("cumulative_views",     F.sum("views").over(win_channel_rev))
    .withColumn("video_revenue_rank",   F.row_number().over(Window.partitionBy("channel_id").orderBy(F.col("revenue_usd").desc()))))

# ════════════════════════════════════════════════════════════════════
#  COALESCE & WRITE
# ════════════════════════════════════════════════════════════════════
print("\n💾 WRITING OUTPUTS")
os.makedirs("output/gold", exist_ok=True)

gold_channel_perf.coalesce(1).write.mode("overwrite").option("header","true").csv("output/gold/channel_performance")
gold_top_videos.coalesce(2).write.mode("overwrite").option("header","true").csv("output/gold/video_rankings")
gold_tags.coalesce(1).write.mode("overwrite").option("header","true").csv("output/gold/tag_analysis")
gold_sentiment.coalesce(1).write.mode("overwrite").option("header","true").csv("output/gold/sentiment")

silver_vids_enriched.repartition(4,"category").write.mode("overwrite").partitionBy("category","year").parquet("output/gold/videos_partitioned")

# ════════════════════════════════════════════════════════════════════
#  SPARK SQL
# ════════════════════════════════════════════════════════════════════
print("\n📊 SPARK SQL")

gold_channel_perf.createOrReplaceTempView("channel_perf")
gold_top_videos.createOrReplaceTempView("top_videos")

spark.sql("""
    SELECT category,
           size_tier,
           COUNT(*) AS channels,
           ROUND(SUM(total_views),0) AS total_views,
           ROUND(AVG(avg_engagement_rate),3) AS avg_engagement,
           ROUND(SUM(total_revenue),2) AS total_revenue,
           ROUND(AVG(revenue_per_video),2) AS avg_rev_per_video
    FROM   channel_perf
    GROUP  BY category, size_tier
    ORDER  BY total_views DESC
    LIMIT  20
""").show(20)

spark.sql("""
    SELECT category, rank_in_category, title, views, likes, engagement_rate_pct
    FROM   top_videos
    WHERE  rank_in_category <= 3
    ORDER  BY category, rank_in_category
""").show(30, truncate=True)

print("\n✅ YouTube Analytics Pipeline Complete!")
spark.stop()