import json, os, time, requests
from dotenv import load_dotenv

load_dotenv()
BASE_URL = "https://api.fda.gov/drug/event.json"
RETRYABLE_STATUSES = {429, 500, 502, 503, 504}
EMPTY_RESPONSE = {"meta": {"results": {"total": 0}}, "results": []}


def fetch_page(day: str, skip: int = 0, limit: int = 100, max_retries: int = 3) -> dict:
    params = {
        "search": f"receivedate:[{day} TO {day}]",
        "limit": limit,
        "skip": skip,
        "api_key": os.getenv("OPENFDA_API_KEY", "").strip(),
    }
    for attempt in range(1, max_retries + 1):
        try:
            resp = requests.get(BASE_URL, params=params, timeout=30)
        except (requests.ConnectionError, requests.Timeout):
            if attempt == max_retries:
                raise
            print(f"Network error, retrying in {2 ** attempt}s (attempt {attempt})")
            time.sleep(2 ** attempt)
            continue

        # openFDA returns 404 when a day has no reports: treat as empty, not an error
        if resp.status_code == 404:
            return EMPTY_RESPONSE

        # temporary problems (rate limit, server errors): wait and retry
        if resp.status_code in RETRYABLE_STATUSES and attempt < max_retries:
            print(f"Got {resp.status_code}, retrying in {2 ** attempt}s (attempt {attempt})")
            time.sleep(2 ** attempt)
            continue

        # permanent problems (403 bad key, 400 bad query): fail immediately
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