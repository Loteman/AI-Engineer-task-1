import json
from pathlib import Path

import dlt

ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "data" / "raw"
WAREHOUSE = ROOT / "warehouse.duckdb"


@dlt.resource(name="reviews", write_disposition="replace")
def reviews():
    data = json.loads((RAW / "reviews.json").read_text(encoding="utf-8"))
    yield from data


def main() -> None:
    pipeline = dlt.pipeline(
        pipeline_name="shop_il_reviews",
        destination=dlt.destinations.duckdb(str(WAREHOUSE)),
        dataset_name="raw",
        pipelines_dir=str(ROOT / ".dlt" / "pipelines"),
    )
    load_info = pipeline.run(reviews())
    print(load_info)


if __name__ == "__main__":
    main()