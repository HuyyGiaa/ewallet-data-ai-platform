"""Draw the Gold ERD from the Gold builders, and write a PostgreSQL DDL for DBeaver.

The column list of every Gold table comes from the code, not from a drawing tool:
the Gold builders run on empty DataFrames that carry the observed Silver schemas
(``observed_schemas.json``), and the schema Spark returns is what is drawn. Keys and
references come from ``schema_relationships.yml``. So the picture shows what the
current code writes, even before a new run has produced the tables.

Outputs (``--out``, default ``data_platform/schema/generated/erd``):

* ``gold_core_erd.png`` - the 5 dimensions and 3 facts, one line per reference;
* ``gold_derived_erd.png`` - the OBT, merchant analytics and ``feat_user_90d``
  with the one table each is built from;
* ``gold_postgres.sql`` - the same tables with primary and foreign keys, to load
  into PostgreSQL and open in DBeaver (``ER Diagram``) if a DBeaver picture is wanted;
* ``silver_postgres.sql`` - the 9 Silver tables with their observed columns, keys and
  references, for the Silver ER diagram in DBeaver.

Run: ``python -m data_platform.schema.render_gold_erd`` (needs PySpark and Pillow).
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import yaml
from PIL import Image, ImageDraw, ImageFont

OBSERVED = Path("data_platform/schema/generated/observed_schemas.json")
RELATIONSHIPS = Path("data_platform/contracts/relationships/schema_relationships.yml")
OUT = Path("data_platform/schema/generated/erd")

# Columns: left dimensions, facts, right dimensions. Tables top to bottom.
CORE_LAYOUT = (
    ("dim_user", "dim_account", "dim_device"),
    ("fact_transactions", "fact_login_events", "fact_balance_snapshot"),
    ("dim_merchant_scd2", "dim_date"),
)
DERIVED_LAYOUT = (
    ("obt_transaction_enriched", "feat_user_90d", "opt_merchant_performance"),
    ("fact_transactions", "dim_user", "dim_merchant_scd2"),
)
SPARK_TYPES = {"string": "string", "integer": "int", "long": "bigint", "double": "double",
               "boolean": "boolean", "timestamp": "timestamp", "date": "date", "short": "smallint"}
POSTGRES_TYPES = {"string": "text", "int": "integer", "bigint": "bigint", "double": "double precision",
                  "boolean": "boolean", "timestamp": "timestamp", "date": "date", "smallint": "smallint"}


def gold_schemas(spark) -> dict[str, list[tuple[str, str]]]:
    """Run every core Gold builder on empty Silver frames and return name -> [(column, type)]."""

    from data_platform.processing.spark.gold.analytics_builder import build_opt_merchant_performance
    from data_platform.processing.spark.gold.dimension_builder import (
        build_dim_account, build_dim_date, build_dim_device, build_dim_merchant_scd2, build_dim_user,
        current_merchants)
    from data_platform.processing.spark.gold.fact_builder import (
        build_fact_balance_snapshot, build_fact_login_events, build_fact_transactions)
    from data_platform.processing.spark.gold.feature_builder import build_feat_user_90d
    from data_platform.processing.spark.gold.obt_builder import build_obt_transaction_enriched

    silver_tables = json.loads(OBSERVED.read_text())["zones"]["silver"]["tables"]

    def empty(table: str):
        ddl = ", ".join(f"`{c['name']}` {SPARK_TYPES.get(c['type'], c['type'])}"
                        for c in silver_tables[table]["columns"])
        return spark.createDataFrame([], ddl)

    s = {table: empty(table) for table in silver_tables}
    scd2 = build_dim_merchant_scd2(s["merchant_history"])
    gold = {
        "dim_user": build_dim_user(s["users"]),
        "dim_account": build_dim_account(s["accounts"]),
        "dim_device": build_dim_device(s["devices"]),
        "dim_date": build_dim_date(s["transactions"], s["login_events"], s["balance_snapshots"]),
        "dim_merchant_scd2": scd2,
        "fact_transactions": build_fact_transactions(s["transactions"]),
        "fact_login_events": build_fact_login_events(s["login_events"]),
        "fact_balance_snapshot": build_fact_balance_snapshot(s["balance_snapshots"]),
    }
    gold["obt_transaction_enriched"] = build_obt_transaction_enriched(
        gold["fact_transactions"], gold["dim_user"], gold["dim_account"], gold["dim_device"],
        current_merchants(scd2), gold["dim_date"])
    gold["opt_merchant_performance"] = build_opt_merchant_performance(gold["fact_transactions"],
                                                                      current_merchants(scd2))
    clock = datetime(2026, 1, 1, tzinfo=timezone.utc)
    gold["feat_user_90d"] = build_feat_user_90d(gold["fact_transactions"], gold["dim_user"],
                                                reference_timestamp=clock, materialized_at=clock)
    return {name: [(f.name, f.dataType.simpleString()) for f in frame.schema.fields]
            for name, frame in gold.items()}


def silver_schemas() -> dict[str, list[tuple[str, str]]]:
    """Observed Silver columns: name -> [(column, type)]."""

    tables = json.loads(OBSERVED.read_text())["zones"]["silver"]["tables"]
    return {table: [(c["name"], SPARK_TYPES.get(c["type"], c["type"])) for c in spec["columns"]]
            for table, spec in tables.items()}


def gold_keys(zone: str = "gold") -> tuple[dict[str, list[str]], list[tuple[str, str, str, str]]]:
    document = yaml.safe_load(RELATIONSHIPS.read_text())
    keys = document["keys"][zone]
    references = []
    for item in document["relationships"][zone]:
        parent, parent_column = item["references"].rsplit(".", 1)
        references.append((item["table"], item["column"], parent, parent_column))
    return keys, references


# ------------------------------------------------------------------ drawing
FONT = "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"
BOLD = "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"
ROW, HEADER, PAD, GAP_X, GAP_Y, MARGIN, LANE = 22, 30, 10, 170, 40, 40, 14
COLORS = {"bg": "#2b2b2b", "box": "#3c3f41", "header": "#1e1e1e", "border": "#3d7ac2",
          "text": "#e6e6e6", "type": "#8a8f98", "key": "#ffffff", "line": "#5b8fd6"}


def draw(path: Path, layout, schemas, keys, references, title: str) -> None:
    font, bold, small = (ImageFont.truetype(FONT, 14), ImageFont.truetype(BOLD, 14),
                         ImageFont.truetype(FONT, 12))
    probe = ImageDraw.Draw(Image.new("RGB", (1, 1)))
    width = {t: max(probe.textlength(f"{c}  {ty}", font=font) + 2 * PAD + 30 for c, ty in schemas[t])
             for column in layout for t in column}
    for column in layout:
        for t in column:
            width[t] = max(width[t], probe.textlength(t, font=bold) + 2 * PAD + 20)
    col_w = [max(width[t] for t in column) for column in layout]
    column_of = {t: i for i, column in enumerate(layout) for t in column}
    edges = [r for r in references if r[0] in column_of and r[2] in column_of and r[0] != r[2]]
    # A reference inside one column runs in the outer margin of that column (left of the
    # first column, right of any other); a reference between two columns runs in the gap.
    # Each edge gets its own vertical lane, so no two lines share a segment.
    lanes: dict[tuple[int, str], list] = {}
    for edge in edges:
        a, b = column_of[edge[0]], column_of[edge[2]]
        key = (a, "left" if a == 0 else "right") if a == b else (min(a, b), "gap")
        lanes.setdefault(key, []).append(edge)
    left_extra = LANE * (len(lanes.get((0, "left"), [])) + 1)
    right_extra = LANE * (len(lanes.get((len(layout) - 1, "right"), [])) + 1)
    box = {}
    x = MARGIN + left_extra
    heights, col_x = [], []
    for column, w in zip(layout, col_w):
        y = MARGIN + 40
        col_x.append((x, x + w))
        for t in column:
            h = HEADER + ROW * len(schemas[t]) + 6
            box[t] = (x, y, x + w, y + h)
            y += h + GAP_Y
        heights.append(y)
        x += w + GAP_X
    image = Image.new("RGB", (int(x - GAP_X + right_extra + MARGIN), int(max(heights) + MARGIN)), COLORS["bg"])
    d = ImageDraw.Draw(image)
    d.text((MARGIN, MARGIN), title, font=bold, fill=COLORS["text"])

    def row_y(table, column):
        names = [c for c, _ in schemas[table]]
        return box[table][1] + HEADER + ROW * names.index(column) + ROW // 2

    for (index, side), group in lanes.items():
        group.sort(key=lambda e: min(row_y(e[0], e[1]), row_y(e[2], e[3])))
        for i, (child, ccol, parent, pcol) in enumerate(group):
            if side == "left":
                lane = col_x[index][0] - LANE * (i + 1)
            elif side == "right":
                lane = col_x[index][1] + LANE * (i + 1)
            else:
                lane = col_x[index][1] + GAP_X * (i + 1) / (len(group) + 1)
            cy, py = row_y(child, ccol), row_y(parent, pcol)
            cx = box[child][2] if box[child][0] < lane else box[child][0]
            px = box[parent][2] if box[parent][0] < lane else box[parent][0]
            d.line([(cx, cy), (lane, cy), (lane, py), (px, py)], fill=COLORS["line"], width=2)
            d.ellipse((cx - 4, cy - 4, cx + 4, cy + 4), fill=COLORS["line"])  # many side
            tick = px + (6 if px < lane else -6)
            d.line([(tick, py - 6), (tick, py + 6)], fill=COLORS["line"], width=2)  # one side

    for t, (x0, y0, x1, y1) in box.items():
        d.rectangle((x0, y0, x1, y1), fill=COLORS["box"], outline=COLORS["border"], width=2)
        d.rectangle((x0, y0, x1, y0 + HEADER), fill=COLORS["header"], outline=COLORS["border"], width=2)
        d.text((x0 + PAD, y0 + 7), t, font=bold, fill=COLORS["key"])
        for i, (c, ty) in enumerate(schemas[t]):
            y = y0 + HEADER + ROW * i + 3
            is_key = c in keys.get(t, [])
            d.text((x0 + PAD, y), c, font=bold if is_key else font,
                   fill=COLORS["key"] if is_key else COLORS["text"])
            d.text((x1 - PAD - d.textlength(ty, font=small), y + 1), ty, font=small, fill=COLORS["type"])
    image.save(path)


def postgres_ddl(schemas, keys, references, schema: str = "gold_zone") -> str:
    lines = [f"-- {schema} tables; generated by data_platform/schema/render_gold_erd.py.",
             f"-- Load into PostgreSQL and open the {schema} schema in DBeaver",
             "-- (right click, View Diagram) to get its ERD.",
             f"CREATE SCHEMA IF NOT EXISTS {schema};", ""]
    for table, columns in schemas.items():
        body = [f"    {c} {POSTGRES_TYPES.get(t, t.replace('decimal', 'numeric'))}" for c, t in columns]
        body.append(f"    PRIMARY KEY ({', '.join(keys[table])})")
        lines += [f"CREATE TABLE {schema}.{table} (", ",\n".join(body), ");", ""]
    for table, column, parent, parent_column in references:
        if parent_column not in keys.get(parent, []) or len(keys[parent]) != 1:
            # merchant_id is the business key of dim_merchant_scd2, not its primary key:
            # a reference to it is a lookup of the current version, kept as a comment.
            lines.append(f"-- {table}.{column} references {parent}.{parent_column} (current version)")
            continue
        lines.append(f"ALTER TABLE {schema}.{table} ADD FOREIGN KEY ({column}) "
                     f"REFERENCES {schema}.{parent} ({parent_column});")
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", type=Path, default=OUT)
    args = parser.parse_args()
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.master("local[1]").appName("gold-erd").getOrCreate()
    try:
        schemas = gold_schemas(spark)
    finally:
        spark.stop()
    keys, references = gold_keys()
    args.out.mkdir(parents=True, exist_ok=True)
    draw(args.out / "gold_core_erd.png", CORE_LAYOUT, schemas, keys, references,
         "Gold core: 5 dimensions, 3 facts")
    draw(args.out / "gold_derived_erd.png", DERIVED_LAYOUT, schemas, keys, references,
         "Gold derived tables and their source")
    (args.out / "gold_postgres.sql").write_text(postgres_ddl(schemas, keys, references))
    (args.out / "silver_postgres.sql").write_text(
        postgres_ddl(silver_schemas(), *gold_keys("silver"), schema="silver_zone"))
    print(json.dumps({"tables": len(schemas), "references": len(references), "out": str(args.out)}))


if __name__ == "__main__":
    main()
