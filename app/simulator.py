import pandas as pd
import paho.mqtt.client as mqtt
import json
import time

# 1. Citim datele
df = pd.read_csv("synthetic_iot_dataset_challenging.csv")

# 2. Configurare Client MQTT simplu
client = mqtt.Client()
client.connect("mqtt-broker", 1883)

print("Simularea a început...")

for index, row in df.iterrows():
    data = {
        "Temperature": row['Temperature'],
        "Humidity": row['Humidity'],
        "Battery_Level": row['Battery_Level'],
        "Device_ID": "Senzor_Orange_01"
    }

    client.publish("orange/iot/sensors", json.dumps(data))
    print(f"Trimis: {data}")
    time.sleep(2)