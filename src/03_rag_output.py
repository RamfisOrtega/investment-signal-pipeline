# Databricks notebook source
import json
import math
import re
from collections import Counter

STOPWORDS = {
    "a","an","the","and","or","but","in","on","at","to","for",
    "of","with","by","from","is","was","are","were","be","been",
    "has","have","had","will","would","could","should","may",
    "its","it","this","that","these","those","we","our","their",
    "as","not","no","more","also","than","into","over","after",
    "if","about","which","how","what","when","all","up","out"
}

def tokenise(text):
    return [w for w in re.findall(r'[a-z]+', text.lower()) if w not in STOPWORDS]

def rank_documents(query, documents, top_k=2):
    N = len(documents)
    corpus = []
    for doc in documents:
        tokens = tokenise(doc["title"] + " " + doc["body"])
        corpus.append(tokens)

    df = Counter()
    for tokens in corpus:
        for term in set(tokens):
            df[term] += 1

    query_terms = tokenise(query)
    scores = []
    for i, tokens in enumerate(corpus):
        tf = Counter(tokens)
        total = len(tokens)
        score = sum(
            (tf[t] / total) * math.log(N / (1 + df[t]))
            for t in query_terms if t in tf
        )
        scores.append((score, documents[i]))

    scores.sort(key=lambda x: x[0], reverse=True)
    return [doc["title"] for _, doc in scores[:top_k]]

# Load corpus
with open("/Volumes/workspace/default/investment_signals/rag_document_corpus.json", "r") as f:
    corpus_data = json.load(f)
documents = corpus_data["documents"]

# Load cleaned signals
cleaned = spark.table("financial_signals_cleaned").collect()
cleaned = [row.asDict() for row in cleaned]

# Score each ticker
from itertools import groupby
results = []
cleaned.sort(key=lambda r: (r["ticker"], r["timestamp"]))

for ticker, group in groupby(cleaned, key=lambda r: r["ticker"]):
    bars = list(group)
    last = bars[-1]
    query = f"{ticker} latest news catalyst"
    supporting_docs = rank_documents(query, documents, top_k=2)
    results.append({
        "ticker": ticker,
        "bar_return": last["bar_return"],
        "sentiment_score": last["news_sentiment_score"],
        "supporting_doc_1": supporting_docs[0] if len(supporting_docs) > 0 else "",
        "supporting_doc_2": supporting_docs[1] if len(supporting_docs) > 1 else "",
    })

df_output = spark.createDataFrame(results)
df_output.write.format("delta").mode("overwrite").saveAsTable("scored_signals")

print("Scored signals written to scored_signals table")
for r in results:
    print(r)