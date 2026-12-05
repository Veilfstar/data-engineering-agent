"""Run the pinned Datus BIRD result comparator inside the offline evaluator."""

import json
from pathlib import Path

import pandas as pd
from datus.utils.benchmark_utils import compare_pandas_tables


def main():
    bundle = Path("/scoring")
    layout = json.loads((bundle / "cases.json").read_text(encoding="utf-8"))
    result = {}
    for case in layout:
        actual = pd.read_csv(bundle / f"{case}.prediction.csv")
        expected = pd.read_csv(bundle / f"{case}.gold.csv")
        result[case] = compare_pandas_tables(actual, expected)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
