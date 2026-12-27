import os
import requests
from dotenv import load_dotenv

load_dotenv()

response = requests.get(
    "https://api.openweathermap.org/data/2.5/weather",
    params={"q": "Karachi,PK", "appid": os.getenv("OPENWEATHERMAP_API_KEY"), "units": "metric"},
    timeout=10,
)

print("Status:", response.status_code)
data = response.json()

if response.status_code == 200:
    print("City:", data["name"], "| OWM id:", data["id"])
    print("Temp:", data["main"]["temp"], "| Condition:", data["weather"][0]["main"])
else:
    print("Error:", data.get("message"))