import os
import glob
import time
import json
import pandas as pd
from google.cloud import pubsub_v1

files = glob.glob("*.json")
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = files[0]

project_id = "cloud-comp-m1"
topic_id = "smartmeter_raw"  

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(project_id, topic_id)

df = pd.read_csv("Labels.csv")

for idx, row in df.iterrows():
    payload = row.to_dict()
    data = json.dumps(payload).encode("utf-8")
    publisher.publish(topic_path, data)
    print(f"Sent row {idx}")
    time.sleep(0.1)
