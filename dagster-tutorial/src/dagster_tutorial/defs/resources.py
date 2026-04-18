import json
from pathlib import Path

import dagster as dg
import pandas as pd


class SalesIOResource(dg.ConfigurableResource):
    csv_path: str
    output_dir: str = "data/output"

    def read_sales_csv(self) -> pd.DataFrame:
        return pd.read_csv(self.csv_path)

    def _ensure_output_dir(self) -> Path:
        output_path = Path(self.output_dir)
        output_path.mkdir(parents=True, exist_ok=True)
        return output_path

    def write_dataframe(self, df: pd.DataFrame, filename: str) -> str:
        path = self._ensure_output_dir() / filename
        df.to_csv(path, index=False)
        return str(path)

    def write_json(self, payload: dict, filename: str) -> str:
        path = self._ensure_output_dir() / filename
        with open(path, "w", encoding="utf-8") as file:
            json.dump(payload, file, indent=2, default=str)
        return str(path)


@dg.definitions
def resources() -> dg.Definitions:
    return dg.Definitions(
        resources={
            "sales_io": SalesIOResource(
                csv_path="data/sales_2026_04_14.csv",
                output_dir="data/output",
            )
        }
    )