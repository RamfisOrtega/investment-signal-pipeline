# Databricks notebook source
import json

# Load JSON from DBFS
with open("/Volumes/workspace/default/investment_signals/financial_signals.json", "r") as f:    
    data = json.load(f)

signals = data["signals"]

# Create Delta table
df = spark.createDataFrame(signals)
df.write.format("delta").mode("overwrite").saveAsTable("financial_signals_raw")

print(f"Ingested {df.count()} records into financial_signals_raw")  