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

def fetch_day(day: str) -> list:
    all_results = []
    skip = 0
    limit = 1000
    while True:
        # 1. fetch a page using fetch_page()
        data = fetch_page(day, skip=skip, limit=limit)
        # 2. save its raw JSON to landing/
        with open(f"landing/{day}_page{skip // limit}.json", "w") as f:
            json.dump(data, f)
        # 3. add its "results" to all_results
        all_results.extend(data["results"])
        # 4. stop if you've collected everything (compare to meta total)
        total = data["meta"]["results"]["total"]
        if len(all_results) >= total:
            break
        # 5. otherwise increase skip
        skip += limit
    return all_results

if __name__ == "__main__":
    results = fetch_day("20250101")
    print(len(results))
