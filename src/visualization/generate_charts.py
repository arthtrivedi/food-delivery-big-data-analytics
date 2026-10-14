"""Create reproducible Phase 7 charts from saved Spark and MongoDB aggregates."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns

from src.config_loader import configured_path, load_settings, project_path


PALETTE = {"High": "#C2410C", "Medium": "#F59E0B", "Low": "#0F766E", "Snowy": "#64748B", "Rainy": "#2563EB", "Sunny": "#EAB308"}


def spark_csv(results_dir: Path, analysis: str) -> Path:
    matches = sorted((results_dir / analysis).glob("part-*.csv"))
    if len(matches) != 1:
        raise FileNotFoundError(f"Expected exactly one Spark CSV for {analysis}, found {len(matches)}")
    return matches[0]


def save(fig: plt.Figure, target: Path) -> None:
    fig.tight_layout()
    fig.savefig(target, dpi=180, bbox_inches="tight")
    plt.close(fig)


def bar_labels(axis, values: pd.Series, suffix: str = "") -> None:
    for patch, value in zip(axis.patches, values):
        axis.annotate(f"{float(value):.2f}{suffix}", (patch.get_x() + patch.get_width() / 2, patch.get_height()),
                      ha="center", va="bottom", fontsize=9, xytext=(0, 4), textcoords="offset points")


def generate(results_dir: Path, charts_dir: Path) -> list[str]:
    charts_dir.mkdir(parents=True, exist_ok=True)
    sns.set_theme(style="whitegrid", font_scale=1.05)
    generated: list[str] = []

    traffic, weather = (pd.read_csv(spark_csv(results_dir, name)) for name in ("delay_by_traffic", "delay_by_weather"))
    fig, axes = plt.subplots(1, 2, figsize=(12, 5))
    for axis, frame, title, key in ((axes[0], traffic, "Traffic condition", "traffic_condition"), (axes[1], weather, "Weather condition", "weather_condition")):
        sns.barplot(data=frame, x=key, y="average_delivery_delay_minutes", hue=key, palette=PALETTE, legend=False, ax=axis)
        axis.set_title(title); axis.set_xlabel(""); axis.set_ylabel("Average delivery delay (minutes)")
        bar_labels(axis, frame["average_delivery_delay_minutes"], " min")
    fig.suptitle("Delivery Delay by Operating Condition - Spark Full 10M Rows", y=1.03, fontweight="bold")
    save(fig, charts_dir / "01_delay_by_conditions.png"); generated.append("01_delay_by_conditions.png")

    distance = pd.read_csv(spark_csv(results_dir, "delay_by_distance"))
    distance["distance_bucket"] = pd.Categorical(distance["distance_bucket"], ["<5 km", "5-<10 km", "10-15 km"], ordered=True)
    distance = distance.sort_values("distance_bucket")
    fig, axis = plt.subplots(figsize=(8, 5))
    sns.barplot(data=distance, x="distance_bucket", y="average_delivery_delay_minutes", hue="distance_bucket", palette="crest", legend=False, ax=axis)
    axis.set(title="Longer Deliveries Have Higher Average Delay - Spark Full 10M Rows", xlabel="Delivery distance", ylabel="Average delivery delay (minutes)")
    bar_labels(axis, distance["average_delivery_delay_minutes"], " min")
    save(fig, charts_dir / "02_delay_by_distance.png"); generated.append("02_delay_by_distance.png")

    satisfaction = pd.read_csv(spark_csv(results_dir, "satisfaction_by_delay"))
    satisfaction["delay_bucket"] = pd.Categorical(satisfaction["delay_bucket"], ["Early (<0 min)", "0-<5 min", "5-<10 min", ">=10 min"], ordered=True)
    satisfaction = satisfaction.sort_values("delay_bucket")
    fig, axis = plt.subplots(figsize=(9, 5))
    sns.lineplot(data=satisfaction, x="delay_bucket", y="average_customer_satisfaction", marker="o", linewidth=3, color="#7C3AED", ax=axis)
    axis.set(title="Customer Satisfaction Falls as Delivery Delay Increases - Spark Full 10M Rows", xlabel="Delivery-delay bucket", ylabel="Average customer satisfaction (1-5)", ylim=(2, 3.6))
    for index, row in satisfaction.iterrows(): axis.annotate(f"{row['average_customer_satisfaction']:.2f}", (row["delay_bucket"], row["average_customer_satisfaction"]), ha="center", xytext=(0, 8), textcoords="offset points")
    save(fig, charts_dir / "03_satisfaction_by_delay.png"); generated.append("03_satisfaction_by_delay.png")

    locations = pd.read_csv(spark_csv(results_dir, "delay_by_location")).sort_values("average_delivery_delay_minutes", ascending=True)
    fig, axis = plt.subplots(figsize=(9, 6))
    sns.barplot(data=locations, y="location", x="average_delivery_delay_minutes", hue="location", palette="viridis", legend=False, ax=axis)
    axis.set(title="Average Delivery Delay by Location - Spark Full 10M Rows", xlabel="Average delivery delay (minutes)", ylabel="")
    save(fig, charts_dir / "04_delay_by_location.png"); generated.append("04_delay_by_location.png")

    methods = pd.read_csv(spark_csv(results_dir, "delivery_method_performance")).sort_values("delivery_method")
    fig, axis = plt.subplots(figsize=(9, 5))
    x = range(len(methods)); width = 0.36
    axis.bar([item - width / 2 for item in x], methods["average_delivery_delay_minutes"], width, color="#0F766E", label="Delay (minutes)")
    axis.bar([item + width / 2 for item in x], methods["average_customer_satisfaction"], width, color="#8B5CF6", label="Satisfaction (1-5)")
    axis.set(title="Delivery-Method Performance - Spark Full 10M Rows", xlabel="Delivery method", ylabel="Metric value", xticks=list(x), xticklabels=methods["delivery_method"], ylim=(0, 6.5))
    axis.legend()
    save(fig, charts_dir / "05_delivery_method_performance.png"); generated.append("05_delivery_method_performance.png")

    risks = pd.read_csv(spark_csv(results_dir, "delay_risk_combinations"))
    risks["condition"] = risks["traffic_condition"] + " / " + risks["weather_condition"]
    risk_order = ["Low / Sunny", "Low / Rainy", "Low / Snowy", "Medium / Sunny", "Medium / Rainy", "Medium / Snowy", "High / Sunny", "High / Rainy", "High / Snowy"]
    heatmap = risks.pivot(index="condition", columns="distance_bucket", values="average_delivery_delay_minutes").reindex(risk_order).reindex(columns=["<5 km", "5-<10 km", "10-15 km"])
    fig, axis = plt.subplots(figsize=(9, 7))
    sns.heatmap(heatmap, annot=True, fmt=".2f", cmap="YlOrRd", linewidths=.5, cbar_kws={"label": "Average delay (minutes)"}, ax=axis)
    axis.set(title="Delay Risk: Traffic, Weather, and Distance - Spark Full 10M Rows", xlabel="Delivery distance", ylabel="Traffic / weather")
    save(fig, charts_dir / "06_delay_risk_heatmap.png"); generated.append("06_delay_risk_heatmap.png")

    engine = pd.read_csv(results_dir / "engine_comparison.csv")
    engine = engine[engine["metric"] == "average_delivery_delay_minutes"].copy()
    engine["label"] = engine["analysis"].str.replace("delay_by_", "").str.replace("_performance", "") + " - " + engine["category"]
    engine = engine.sort_values("label")
    fig, axis = plt.subplots(figsize=(12, 6))
    x = range(len(engine)); width = .36
    axis.bar([item - width / 2 for item in x], engine["spark_full_10m_value"], width, color="#0F766E", label="Spark full 10M")
    axis.bar([item + width / 2 for item in x], engine["mongodb_subset_1m_value"], width, color="#D97706", label="MongoDB deterministic 1M subset")
    axis.set(title="Average-Delay Comparison: Full Spark vs MongoDB Subset", xlabel="Aggregate category", ylabel="Average delivery delay (minutes)", xticks=list(x), xticklabels=engine["label"], ylim=(0, 8.5))
    axis.tick_params(axis="x", rotation=35); axis.legend()
    save(fig, charts_dir / "07_spark_mongodb_delay_comparison.png"); generated.append("07_spark_mongodb_delay_comparison.png")
    return generated


def write_report(path: Path, generated: list[str]) -> None:
    inventory = "\n".join(f"| `{name}` | Saved aggregate results |" for name in generated)
    path.write_text(f"""# Phase 7 Visualization Report

**Timestamp (UTC):** {datetime.now(timezone.utc).isoformat()}

Seven reproducible PNG charts were generated from saved aggregate CSV files; the raw
10M-row CSV was not reread. Charts 1-6 use full-dataset Spark aggregates. Chart 7
explicitly compares Spark's full 10M rows with MongoDB's deterministic 1M-row subset.
It is labeled by scope and must not be interpreted as a full-dataset engine comparison.

| Chart | Source |
|---|---|
{inventory}
""", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--charts-dir", default=None, help="Optional project-relative output directory")
    args = parser.parse_args()
    settings = load_settings()
    settings_dir = configured_path(settings, "results_dir")
    charts_dir = project_path(args.charts_dir) if args.charts_dir else settings_dir / "charts"
    generated = generate(settings_dir, charts_dir)
    report = configured_path(settings, "reports_dir") / "visualization_report.md"
    write_report(report, generated)
    print(f"passed: charts={len(generated)} output={charts_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
