import requests
import os
import csv
import time
import logging
from dotenv import load_dotenv
from datetime import datetime

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

API_KEY = os.getenv('OPENWEATHERMAP_API_KEY')
if not API_KEY:
    raise ValueError("OpenWeatherMap API key is not set in the .env file")

BASE_URL = "https://api.openweathermap.org/data/2.5/weather"

project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
CITIES_CSV = os.getenv('CITIES_CSV', os.path.join(project_root, 'config', 'cities.csv'))

# 1.05 s between calls keeps us under 60 calls per minute
MIN_SECONDS_BETWEEN_CALLS = 1.05
_last_call = 0.0


def load_cities():
    with open(CITIES_CSV, newline='', encoding='utf-8') as f:
        return list(csv.DictReader(f))


def call_api(query, label):
    """One throttled API request. Returns the JSON, or None if it failed."""
    global _last_call
    params = {**query, 'appid': API_KEY, 'units': 'metric'}

    for attempt in (1, 2):
        wait = MIN_SECONDS_BETWEEN_CALLS - (time.monotonic() - _last_call)
        if wait > 0:
            time.sleep(wait)
        _last_call = time.monotonic()

        try:
            response = requests.get(BASE_URL, params=params, timeout=10)
            if response.status_code == 200:
                return response.json()
            if response.status_code == 429 and attempt == 1:
                logger.warning(f"Rate limited on {label}, waiting 60 seconds")
                time.sleep(60)
                continue
            logger.error(f"Error fetching data for {label}: {response.status_code}")
        except (requests.RequestException, ValueError) as e:
            # Only the error type: the full message contains the API key
            logger.error(f"Error fetching data for {label}: {type(e).__name__}")
        return None


def fetch_weather_data():
    weather_data = []
    cities = load_cities()

    for city in cities:
        data = call_api({'id': city['owm_city_id']}, city['name'])
        if data is None:
            continue

        try:
            weather_data.append({
                'owm_city_id': int(city['owm_city_id']),
                'city_name': city['name'],
                'country': city['country'],
                'latitude': float(city['lat']),
                'longitude': float(city['lon']),
                'temperature': float(data['main']['temp']),
                'humidity': int(data['main']['humidity']),
                'pressure': int(data['main']['pressure']),
                'wind_speed': float(data['wind']['speed']),
                'cloudiness': int(data['clouds']['all']),
                'rain_1h': float(data.get('rain', {}).get('1h', 0)),
                'condition_code': int(data['weather'][0]['id']),
                'condition_main': data['weather'][0]['main'],
                'condition_description': data['weather'][0]['description'],
                'datetime': datetime.utcfromtimestamp(data['dt']).isoformat()
            })
        except (KeyError, IndexError, TypeError, ValueError) as e:
            logger.error(f"Unexpected response for {city['name']}: {e!r}")

    logger.info(f"Fetched {len(weather_data)} of {len(cities)} cities")
    return weather_data


if __name__ == "__main__":
    data = fetch_weather_data()
    for item in data[:3]:
        print(item)
