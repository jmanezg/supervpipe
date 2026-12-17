import os
import pandas as pd

BASE = "s3://demo-lake"
clientes = pd.read_csv(f"{BASE}/entrada/clientes.csv")
clientes.drop_duplicates().to_parquet(os.environ["DESTINO_CLIENTES"])
