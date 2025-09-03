import argparse, os, glob, yaml
import pandas as pd

CONF_PATH = "/opt/airflow/dags/config.yaml"

def read_ndjson(path_glob: str) -> pd.DataFrame:
    paths = sorted(glob.glob(path_glob))
    print(f"Looking for files: {path_glob}")
    print(f"Found {len(paths)} files: {paths}")

    if not paths:
        raise FileNotFoundError(f"No files found for {path_glob}")

    # Concatena todos os JSONL em um único DataFrame
    dfs = [pd.read_json(p, lines=True) for p in paths]
    df = pd.concat(dfs, ignore_index=True)
    return df

def main(exec_date: str):
    with open(CONF_PATH) as f:
        conf = yaml.safe_load(f)

    lake_root = conf["lake_root"]
    bronze_dir = os.path.join(
        lake_root,
        conf["task"]["bronze_output_dir"],
        f"ingestion_date={exec_date}"
    )
    silver_dir = os.path.join(lake_root, conf["task"]["silver_output_dir"])

    os.makedirs(silver_dir, exist_ok=True)

    df = read_ndjson(os.path.join(bronze_dir, "*.jsonl"))

    print("Schema lido:")
    print(df.dtypes)
    print("Exemplo de dados:")
    print(df.head())
    # Corrige postal_code
    df = df.astype(str).fillna("N/A")
    # Salva em Parquet (precisa do pyarrow ou fastparquet instalado)
    out_path = os.path.join(silver_dir, "data.parquet")
    df.to_parquet(out_path, index=False)

    print(f"Parquet salvo em: {out_path}")

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--date", required=True)
    args = p.parse_args()
    main(args.date)
