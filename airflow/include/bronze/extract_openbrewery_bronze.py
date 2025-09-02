import os, json, requests, argparse, yaml

CONF_PATH = "/opt/airflow/dags/config.yaml"
# CONF_PATH = "./airflow/dags/config.yaml"

def extract(exec_date: str):
    with open(CONF_PATH) as f:
        conf = yaml.safe_load(f)

    bronze_dir = os.path.join(conf["lake_root"], conf["task"]["bronze_output_dir"], f"ingestion_date={exec_date}")
    os.makedirs(bronze_dir, exist_ok=True)

    base_url = conf["api"]["base_url"]
    per_page = conf["api"]["per_page"]
    max_pages = conf["api"]["max_pages"]
    session = requests.Session()
    session.headers["User-Agent"] = "medallion-pipeline/1.0"

    total = 0
    for page in range(1, max_pages + 1):
        params = {"page": page, "per_page": per_page}
        r = session.get(base_url, params=params, timeout=20)
        r.raise_for_status()
        data = r.json()
        if not data:
            break
        out_path = os.path.join(bronze_dir, f"breweries_p{page:03d}.jsonl")
        with open(out_path, "w", encoding="utf-8") as f:
            for row in data:
                f.write(json.dumps(row, ensure_ascii=False) + "\n")
        total += len(data)
    if total == 0:
        raise ValueError("API returned no data.")

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--date", required=True)
    args = p.parse_args()
    extract(args.date)
