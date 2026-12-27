"""One-time script: looks up each city once and writes config/cities.csv."""
import os
import csv

from api_client import call_api, logger, CITIES_CSV

CITY_NAMES = """
PK: Karachi, Lahore, Islamabad, Rawalpindi, Faisalabad, Multan, Peshawar, Quetta, Hyderabad, Sialkot
US: New York, Los Angeles, Chicago, Houston, Phoenix, Philadelphia, San Antonio, San Diego, Dallas, Austin, San Francisco, Seattle, Denver, Boston, Miami, Atlanta, Detroit, Minneapolis, Las Vegas, Portland
CA: Toronto, Montreal, Vancouver, Calgary, Ottawa, Edmonton
MX: Mexico City, Guadalajara, Monterrey, Puebla
GT: Guatemala City
CU: Havana
PA: Panama City
CR: San Jose
CO: Bogota, Medellin
VE: Caracas
EC: Quito
PE: Lima
BO: La Paz
CL: Santiago
AR: Buenos Aires, Cordoba
UY: Montevideo
PY: Asuncion
BR: Sao Paulo, Rio de Janeiro, Brasilia, Salvador, Fortaleza
GB: London, Manchester, Birmingham, Glasgow, Liverpool
IE: Dublin
FR: Paris, Marseille, Lyon
DE: Berlin, Hamburg, Munich, Frankfurt am Main, Cologne
ES: Madrid, Barcelona, Valencia, Seville
IT: Rome, Milan, Naples, Turin
PT: Lisbon, Porto
NL: Amsterdam, Rotterdam
BE: Brussels
CH: Zurich, Geneva
AT: Vienna
CZ: Prague
PL: Warsaw, Krakow
HU: Budapest
RO: Bucharest
BG: Sofia
GR: Athens, Thessaloniki
RS: Belgrade
HR: Zagreb
SE: Stockholm, Gothenburg
NO: Oslo
DK: Copenhagen
FI: Helsinki
IS: Reykjavik
EE: Tallinn
LV: Riga
LT: Vilnius
UA: Kyiv
BY: Minsk
RU: Moscow, Saint Petersburg, Novosibirsk
TR: Istanbul, Ankara, Izmir
IR: Tehran, Mashhad
IQ: Baghdad
SA: Riyadh, Jeddah
AE: Dubai, Abu Dhabi
QA: Doha
KW: Kuwait City
BH: Manama
OM: Muscat
JO: Amman
LB: Beirut
IL: Jerusalem
AF: Kabul
IN: Delhi, Mumbai, Bengaluru, Chennai, Kolkata, Hyderabad, Ahmedabad, Pune, Jaipur, Lucknow
BD: Dhaka, Chittagong
LK: Colombo
NP: Kathmandu
UZ: Tashkent
KZ: Almaty
JP: Tokyo, Osaka, Yokohama, Nagoya, Sapporo, Fukuoka
KR: Seoul, Busan
CN: Beijing, Shanghai, Guangzhou, Shenzhen, Chengdu, Wuhan, Xi'an, Chongqing, Tianjin
HK: Hong Kong
TW: Taipei
MN: Ulan Bator
TH: Bangkok, Chiang Mai
VN: Hanoi, Ho Chi Minh City
KH: Phnom Penh
MM: Yangon
MY: Kuala Lumpur
SG: Singapore
ID: Jakarta, Surabaya
PH: Manila, Cebu City
EG: Cairo, Alexandria
LY: Tripoli
TN: Tunis
DZ: Algiers
MA: Casablanca, Rabat, Marrakesh
SN: Dakar
GH: Accra
CI: Abidjan
NG: Lagos, Abuja, Kano
ET: Addis Ababa
KE: Nairobi, Mombasa
UG: Kampala
RW: Kigali
TZ: Dar es Salaam
CD: Kinshasa
AO: Luanda
ZM: Lusaka
ZW: Harare
MZ: Maputo
ZA: Johannesburg, Cape Town, Durban
MG: Antananarivo
SD: Khartoum
AU: Sydney, Melbourne, Brisbane, Perth, Adelaide, Canberra
NZ: Auckland, Wellington
FJ: Suva
"""


def build_cities():
    rows = []
    seen_ids = set()

    for line in CITY_NAMES.strip().splitlines():
        country, names = line.split(':')
        for name in (n.strip() for n in names.split(',')):
            data = call_api({'q': f"{name},{country}"}, name)
            if data is None or data['id'] == 0 or data['id'] in seen_ids:
                logger.warning(f"Skipped {name},{country}")
                continue
            seen_ids.add(data['id'])
            rows.append({
                'owm_city_id': data['id'],
                'name': name,
                'country': country,
                'lat': data['coord']['lat'],
                'lon': data['coord']['lon']
            })
            logger.info(f"Added {name},{country}")

    os.makedirs(os.path.dirname(CITIES_CSV), exist_ok=True)
    with open(CITIES_CSV, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=['owm_city_id', 'name', 'country', 'lat', 'lon'])
        writer.writeheader()
        writer.writerows(rows)
    logger.info(f"Wrote {len(rows)} cities to {CITIES_CSV}")


if __name__ == "__main__":
    build_cities()
