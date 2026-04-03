from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests
import pandas as pd
from pymongo import MongoClient
import json

# ---------------- EXTRACT ----------------
def extract():
    url = "https://www.reddit.com/r/hyderabad/new.json?limit=10"
    headers = {"User-Agent": "airflow-project"}

    response = requests.get(url, headers=headers)
    data = response.json()

    with open("/opt/airflow/data/raw.json", "w") as f:
        json.dump(data, f)


# ---------------- TRANSFORM ----------------
def transform():
    with open("/opt/airflow/data/raw.json", "r") as f:
        data = json.load(f)

    posts = data["data"]["children"]

    cleaned = []

    for post in posts:
        p = post["data"]
        cleaned.append({
            "post_id": p["id"],                         # UNIQUE ID
            "subreddit": p["subreddit"],                # SOURCE
            "title": p["title"],
            "author": p["author"],
            "score": p["score"],
            "created": datetime.fromtimestamp(p["created_utc"]),  # readable time
            "title_length": len(p["title"]),            # extra feature
            "engagement": p["score"]                    # extra feature
        })

    df = pd.DataFrame(cleaned)
    df.to_csv("/opt/airflow/data/processed.csv", index=False)


# ---------------- LOAD ----------------
def load():
    df = pd.read_csv("/opt/airflow/data/processed.csv")

    client = MongoClient("mongodb://host.docker.internal:27017/")
    db = client["airflow_db"]
    collection = db["reddit_posts"]

    for record in df.to_dict("records"):
        collection.update_one(
            {
                "post_id": record["post_id"],
                "subreddit": record["subreddit"]
            },
            {"$set": record},
            upsert=True
        )


# ---------------- DAG ----------------
with DAG(
    dag_id="reddit_etl_mongodb",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False
) as dag:

    extract_task = PythonOperator(
        task_id="extract",
        python_callable=extract
    )

    transform_task = PythonOperator(
        task_id="transform",
        python_callable=transform
    )

    load_task = PythonOperator(
        task_id="load",
        python_callable=load
    )

    extract_task >> transform_task >> load_task