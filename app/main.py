import paho.mqtt.client as mqtt
import pandas as pd
import joblib
import json
import warnings
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS

# Dezactivăm avertismentele de versiune
warnings.filterwarnings("ignore")

print("--- DETECTORUL PORNEȘTE (Modul Compatibilitate Coloane) ---")

# 1. Configurare InfluxDB
token = "my-super-secret-token"
org = "orange-iot"
bucket = "iot_bucket"
client_influx = InfluxDBClient(url="http://influxdb:8086", token=token, org=org)
write_api = client_influx.write_api(write_options=SYNCHRONOUS)

# 2. Încărcăm modelul
model = joblib.load('anomaly_model.pkl')


def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print("✓ Conectat la Brokerul MQTT!")
        client.subscribe("orange/iot/sensors")
        print("✓ Abonat la topic: orange/iot/sensors")
    else:
        print(f"✗ Eroare conectare MQTT, cod: {rc}")


def on_message(client, userdata, msg):
    try:
        payload = json.loads(msg.payload)

        # CREĂM CELE 6 COLOANE PE CARE LE VREA MODELUL TĂU
        # Ordinea trebuie să fie identică cu cea din eroarea scikit-learn
        input_data = pd.DataFrame([[
            payload['Temperature'],  # 1. Temperature
            payload['Humidity'],  # 2. Humidity
            payload['Battery_Level'],  # 3. Battery_Level
            0.0,  # 4. Temp_Rolling_Mean (Placeholder)
            0.0,  # 5. Temp_Rolling_Std (Placeholder)
            0  # 6. Device_ID_Encoded (Placeholder)
        ]], columns=[
            'Temperature', 'Humidity', 'Battery_Level',
            'Temp_Rolling_Mean', 'Temp_Rolling_Std', 'Device_ID_Encoded'
        ])

        # Predicție AI
        prediction = model.predict(input_data)[0]
        status = "ANOMALIE" if prediction == -1 else "NORMAL"

        # Salvare în InfluxDB
        point = Point("iot_data") \
            .tag("device", payload['Device_ID']) \
            .field("Temperature", float(payload['Temperature'])) \
            .field("Humidity", float(payload['Humidity'])) \
            .field("anomaly_status", 1 if prediction == -1 else 0)

        write_api.write(bucket=bucket, record=point)
        print(f"✓ {payload['Device_ID']} -> {status}")

    except Exception as e:
        print(f"✗ Eroare procesare: {e}")


# Configurare Client MQTT
mqtt_client = mqtt.Client()
mqtt_client.on_connect = on_connect
mqtt_client.on_message = on_message

mqtt_client.connect("mqtt-broker", 1883, 60)
mqtt_client.loop_forever()