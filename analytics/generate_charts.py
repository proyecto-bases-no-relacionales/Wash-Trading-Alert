#!/usr/bin/env python3
"""
Genera gráficas PNG en docs/charts/ y la tabla comparativa de linaje en
docs/data_lineage.md a partir de los resultados CSV exportados desde Hive
por analytics/run_analysis.sh (Fase 8).
"""

import csv
from pathlib import Path

import matplotlib.pyplot as plt

SCRIPT_DIR = Path(__file__).resolve().parent
ROOT_DIR = SCRIPT_DIR.parent
RESULTS_DIR = SCRIPT_DIR / "results"
DOCS_DIR = ROOT_DIR / "docs"
CHARTS_DIR = DOCS_DIR / "charts"
CHARTS_DIR.mkdir(parents=True, exist_ok=True)


def load_csv(path: Path, delimiter: str = ",") -> list[dict[str, str]]:
    if not path.exists():
        print(f"[SKIP] No se encontró {path}")
        return []
    with path.open("r", encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f, delimiter=delimiter))
    return [r for r in rows if any(v and v.strip() for v in r.values())]


def to_float(value: str, default: float = 0.0) -> float:
    try:
        if value is None or value.strip() in ("", "NULL", "null", "None"):
            return default
        return float(value)
    except ValueError:
        return default


def chart_volume_quality(rows: list[dict[str, str]]) -> None:
    if not rows:
        return
    symbols = [r["symbol"] for r in rows]
    quality = [to_float(r["volume_quality_index"]) for r in rows]
    repeated = [to_float(r["avg_repeated_size_pct"]) for r in rows]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4.8))

    bars1 = ax1.bar(symbols, quality, color="#2E86AB")
    ax1.set_title("Índice de Calidad de Volumen por Activo (0–100)")
    ax1.set_ylabel("Volume Quality Index")
    ax1.set_ylim(0, 105)
    ax1.grid(axis="y", linestyle="--", alpha=0.4)
    for bar, val in zip(bars1, quality):
        ax1.text(bar.get_x() + bar.get_width() / 2, val + 1.5, f"{val:.1f}", ha="center", fontsize=9)

    bars2 = ax2.bar(symbols, repeated, color="#E07A5F")
    ax2.set_title("Operaciones con Tamaño Repetido en el Mismo Minuto (%)")
    ax2.set_ylabel("% Trades con Tamaño Repetido")
    ax2.grid(axis="y", linestyle="--", alpha=0.4)
    for bar, val in zip(bars2, repeated):
        ax2.text(bar.get_x() + bar.get_width() / 2, val + 0.5, f"{val:.1f}%", ha="center", fontsize=9)

    fig.tight_layout()
    out = CHARTS_DIR / "volume_quality_by_asset.png"
    fig.savefig(out, dpi=150)
    plt.close(fig)
    print(f"[OK] Gráfica guardada: {out}")


def chart_hourly_anomalies(rows: list[dict[str, str]]) -> None:
    if not rows:
        return
    hours = [int(to_float(r["hour_utc"])) for r in rows]
    avg_scores = [to_float(r["avg_anomaly_score"]) for r in rows]
    alerts = [to_float(r["high_alert_windows"]) for r in rows]

    fig, ax1 = plt.subplots(figsize=(10, 4.8))
    ax1.bar(hours, alerts, color="#F2CC8F", label="Ventanas con alerta alta (score >= 3)")
    ax1.set_xlabel("Hora del día (UTC)")
    ax1.set_ylabel("Ventanas con alerta alta", color="#B5651D")
    ax1.set_xticks(hours)
    ax1.grid(axis="y", linestyle="--", alpha=0.4)

    ax2 = ax1.twinx()
    ax2.plot(hours, avg_scores, color="#3D405B", marker="o", linewidth=2, label="Anomaly score promedio")
    ax2.set_ylabel("Anomaly score promedio (0–4)", color="#3D405B")
    ax2.set_ylim(0, 4.2)

    ax1.set_title("Actividad Sospechosa y Anomaly Score Promedio por Hora (UTC)")
    fig.tight_layout()
    out = CHARTS_DIR / "hourly_anomaly_trend.png"
    fig.savefig(out, dpi=150)
    plt.close(fig)
    print(f"[OK] Gráfica guardada: {out}")


def chart_spread_vs_anomalies(rows: list[dict[str, str]]) -> None:
    if not rows:
        return
    symbols = [r["symbol"] for r in rows]
    spread_bps = [to_float(r["avg_spread_bps"]) for r in rows]
    anomaly = [to_float(r["avg_anomaly_score"]) for r in rows]
    trades = [max(to_float(r["total_trades"]), 1.0) for r in rows]
    max_t = max(trades)
    sizes = [120 + (t / max_t) * 600 for t in trades]

    fig, ax = plt.subplots(figsize=(8.5, 5))
    ax.scatter(spread_bps, anomaly, s=sizes, color="#81B29A", edgecolors="#264653", alpha=0.85)
    offsets = [(10, 10), (10, -14), (10, 10), (10, 6), (10, 6)]
    for idx, (sym, x, y) in enumerate(zip(symbols, spread_bps, anomaly)):
        dx, dy = offsets[idx % len(offsets)]
        ax.annotate(sym, (x, y), textcoords="offset points", xytext=(dx, dy), fontsize=9, fontweight="bold")

    ax.set_title("Spread Promedio (bps) vs. Anomaly Score Promedio (tamaño = trades)")
    ax.set_xlabel("Spread promedio (basis points)")
    ax.set_ylabel("Anomaly score promedio (0–4)")
    ax.grid(True, linestyle="--", alpha=0.4)
    fig.tight_layout()
    out = CHARTS_DIR / "spread_vs_anomaly.png"
    fig.savefig(out, dpi=150)
    plt.close(fig)
    print(f"[OK] Gráfica guardada: {out}")


def chart_repeated_and_zero_impact(
    q2_rows: list[dict[str, str]],
    q3_rows: list[dict[str, str]],
) -> None:
    if not q2_rows or not q3_rows:
        return

    # Q2: Tomar el lote exacto más repetido de cada activo
    top_per_symbol: dict[str, dict[str, str]] = {}
    for r in q2_rows:
        sym = r.get("symbol", "")
        occ = to_float(r.get("occurrences", "0"))
        if sym and (sym not in top_per_symbol or occ > to_float(top_per_symbol[sym].get("occurrences", "0"))):
            top_per_symbol[sym] = r

    top_q2 = sorted(top_per_symbol.values(), key=lambda x: to_float(x.get("occurrences", "0")))
    q2_labels = [f"{r['symbol']} ({r['qty'].rstrip('0').rstrip('.')})" for r in top_q2]
    q2_occ = [to_float(r["occurrences"]) for r in top_q2]

    # Q3: Top 6 ventanas de alto volumen con cambio de precio casi nulo
    top_q3 = list(reversed(q3_rows[:6]))
    q3_labels = [f"{r['symbol']} {r['window_start'][11:16]}" for r in top_q3]
    q3_ratios = [to_float(r["volume_vs_avg_ratio"]) for r in top_q3]
    q3_dp = [to_float(r["price_change_pct"]) for r in top_q3]
    q3_colors = ["#D1495B" if int(to_float(r["anomaly_score"])) >= 4 else "#EDAE49" for r in top_q3]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 4.8))

    bars1 = ax1.barh(q2_labels, q2_occ, color="#457B9D")
    ax1.set_title("Q2: Lote Exacto Más Repetido por Activo")
    ax1.set_xlabel("Ejecuciones con tamaño idéntico")
    ax1.set_xlim(0, max(q2_occ) * 1.24)
    ax1.grid(axis="x", linestyle="--", alpha=0.4)
    for bar, val in zip(bars1, q2_occ):
        ax1.text(val + max(q2_occ) * 0.02, bar.get_y() + bar.get_height() / 2, f"{int(val):,}", va="center", fontsize=9)

    bars2 = ax2.barh(q3_labels, q3_ratios, color=q3_colors)
    ax2.set_title("Q3: Alto Volumen con Impacto de Precio Casi Nulo")
    ax2.set_xlabel("Múltiplo del volumen promedio por minuto (rojo=score 4/4, ámbar=3/4)")
    ax2.set_xlim(0, max(q3_ratios) * 1.48)
    ax2.grid(axis="x", linestyle="--", alpha=0.4)
    for bar, ratio, dp in zip(bars2, q3_ratios, q3_dp):
        ax2.text(
            ratio + max(q3_ratios) * 0.02,
            bar.get_y() + bar.get_height() / 2,
            f"{ratio:.2f}x (ΔP {dp:+.4f}%)",
            va="center",
            fontsize=8.5,
        )

    fig.tight_layout()
    out = CHARTS_DIR / "repeated_sizes_and_zero_impact.png"
    fig.savefig(out, dpi=150)
    plt.close(fig)
    print(f"[OK] Gráfica guardada: {out}")


def generate_lineage_markdown(rows: list[dict[str, str]]) -> None:
    if not rows:
        return
    # Normalizar nombres de columnas con prefijo de tabla (ej. s.symbol -> symbol)
    raw_row = rows[0]
    row = {k.split(".")[-1]: v for k, v in raw_row.items() if k is not None}
    raw_json = row.get("layer1_raw_json", "").replace("|", "\\|")
    md = f"""# Linaje de Datos (Data Lineage) — Evento Real End-to-End

Seguimiento de una misma operación real (`{row.get("symbol", "")}`, `agg_trade_id = {row.get("agg_trade_id", "")}`) a través de las 4 capas del pipeline analítico:

| Capa | Tabla / Origen | Representación del Evento |
| :--- | :--- | :--- |
| **1. Raw (Bronze)** | MongoDB → HDFS (`raw_trades`) | `{raw_json}` |
| **2. Clean (Silver)** | `clean_trades` (Parquet) | `price = {row.get("layer2_clean_price", "")}`, `qty = {row.get("layer2_clean_qty", "")}`, `trade_ts = {row.get("layer2_clean_ts", "")}`, `is_buyer_maker = {row.get("layer2_clean_buyer_maker", "")}` |
| **3. Enriched (Silver+)** | `enriched_trades` (JOIN `static_token_metadata`) | `asset = {row.get("layer3_enriched_asset", "")}`, `category = {row.get("layer3_enriched_category", "")}`, `notional_usdt = {row.get("layer3_enriched_notional_usdt", "")}` |
| **4. Insight (Gold)** | `features_1min` (Parquet) | `window = {row.get("layer4_feature_window", "")}`, `trade_count = {row.get("layer4_trade_count", "")}`, `pct_repeated_size = {row.get("layer4_pct_repeated_size", "")}`, **`anomaly_score = {row.get("layer4_anomaly_score", "")}/4`** |
"""
    out = DOCS_DIR / "data_lineage.md"
    out.write_text(md, encoding="utf-8")
    print(f"[OK] Reporte de linaje guardado: {out}")


def main() -> None:
    chart_volume_quality(load_csv(RESULTS_DIR / "q5_volume_quality_ranking.csv"))
    chart_hourly_anomalies(load_csv(RESULTS_DIR / "q4_hourly_anomalies.csv"))
    chart_spread_vs_anomalies(load_csv(RESULTS_DIR / "q6_spread_vs_anomalies.csv"))
    chart_repeated_and_zero_impact(
        load_csv(RESULTS_DIR / "q2_most_repeated_sizes.csv"),
        load_csv(RESULTS_DIR / "q3_high_volume_zero_price_change.csv"),
    )
    lineage_tsv = RESULTS_DIR / "q7_data_lineage_sample.tsv"
    if lineage_tsv.exists():
        generate_lineage_markdown(load_csv(lineage_tsv, delimiter="\t"))
    else:
        generate_lineage_markdown(load_csv(RESULTS_DIR / "q7_data_lineage_sample.csv"))


if __name__ == "__main__":
    main()
