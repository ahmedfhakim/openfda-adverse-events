import json, os, requests
from dotenv import load_dotenv

load_dotenv()
BASE_URL = "https://api.fda.gov/drug/event.json"

def fetch_page(day: str, skip: int = 0, limit: int = 100) -> dict:
    params = {
        "search": f"receivedate:[{day} TO {day}]",
        "limit": limit,
        "skip": skip,
        "api_key": os.getenv("OPENFDA_API_KEY", "").strip(),
    }
    resp = requests.get(BASE_URL, params=params, timeout=30)
    resp.raise_for_status()
    return resp.json()

if __name__ == "__main__":
    data = fetch_page("20250101")
    print(data["meta"]["results"]["total"])
    with open("landing/20250101_page0.json", "w") as f:
        json.dump(data, f)
