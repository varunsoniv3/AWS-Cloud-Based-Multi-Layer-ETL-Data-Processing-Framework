import pandas as pd

def create_gold_category_performance(silver_df):
    
    print("--- GOLD TRANSFORMATION: CATEGORY PERFORMANCE ---")

    # 1. Crete copy of silver data
    gold_df = silver_df.copy()

    # 2. Calculate engagement rate
    gold_df["engagement_rate"] = ( (gold_df["likes"] + gold_df["comment_count"]) / gold_df["views"].replace(0, pd.NA)) * 100

    # 3. Group data by category
    category_performance = (
        gold_df.groupby("category_id")
        .agg(
            total_trending_records=("video_id", "count"),
            total_unique_videos=("video_id", "nunique"),
            average_views=("views", "mean"),
            average_likes=("likes", "mean"),
            average_comments=("comment_count", "mean"),
            average_engagement_rate=("engagement_rate", "mean")
        )
        .reset_index()
    )

    # 4. Round average metrics
    metric_columns = [
        "average_views",
        "average_likes",
        "average_comments",
        "average_engagement_rate"
    ]

    category_performance[metric_columns] = (category_performance[metric_columns].round(2))

    print("--- GOLD TRANSFORMATION SUMMARY ---")
    print(f"Total categories: {len(category_performance)}")
    print(category_performance.head())

    return category_performance
