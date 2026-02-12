import os
import glob
import json
from google.cloud import pubsub_v1

files = glob.glob("*.json")
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = files[0]

project_id = "cloud-comp-m1"
subscription_id = "smartmeter_clean-sub" 

subscriber = pubsub_v1.SubscriberClient()
subscription_path = subscriber.subscription_path(project_id, subscription_id)

def callback(message: pubsub_v1.subscriber.message.Message) -> None:
    obj = json.loads(message.data.decode("utf-8"))

    print(
        f"profile={obj.get('profileName')} | "
        f"time={obj.get('time')} | "
        f"temp_F={obj.get('temperature_F')} | "
        f"humidity={obj.get('humidity')} | "
        f"pressure_psi={obj.get('pressure_psi')}"
    )

    message.ack()

streaming_pull_future = subscriber.subscribe(subscription_path, callback=callback)
print(f"Listening for messages on {subscription_path}...\n")

with subscriber:
    streaming_pull_future.result()
