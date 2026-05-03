# Databricks notebook source
from datetime import datetime, timezone

# Load raw table
raw = spark.table("financial_signals_raw").collect()
raw = [row.asDict() for row in raw]

def clean_signals(raw):
    result = []
    for rec in raw:
        cleaned = {
            **rec,
            "timestamp": str(rec["timestamp"]),
            "news_sentiment_score": rec["news_sentiment_score"] if rec["news_sentiment_score"] is not None else 0.0,
            "bar_return": round((rec["close"] - rec["open"]) / rec["open"], 6),
            "spread_pct": round(rec["bid_ask_spread"] / rec["close"], 6),
        }
        result.append(cleaned)
    return sorted(result, key=lambda k: (k["ticker"], k["timestamp"]))

cleaned = clean_signals(raw)

df_cleaned = spark.createDataFrame(cleaned)
df_cleaned.write.format("delta").mode("overwrite").saveAsTable("financial_signals_cleaned")

print(f"Cleaned {len(cleaned)} records into financial_signals_cleaned")