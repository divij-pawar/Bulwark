#!/usr/bin/env python3
"""Generates monitoring/grafana/dashboards/bulwark.json.

The dashboard is code: edit this file and rerun it rather than editing the
JSON by hand.
"""
import json
import pathlib

DS = {"type": "prometheus", "uid": "prometheus"}
panels = []
_id = 0
y = 0


def nid():
    global _id
    _id += 1
    return _id


def row(title):
    global y
    panels.append({"type": "row", "title": title, "id": nid(), "collapsed": False,
                   "gridPos": {"h": 1, "w": 24, "x": 0, "y": y}})
    y += 1


def ts(title, targets, x, w=8, h=8, unit="short", stack=False, desc=""):
    p = {
        "type": "timeseries", "title": title, "id": nid(), "datasource": DS, "description": desc,
        "gridPos": {"h": h, "w": w, "x": x, "y": y},
        "fieldConfig": {"defaults": {"unit": unit, "custom": {
            "lineWidth": 1, "fillOpacity": 15 if stack else 5,
            "stacking": {"mode": "normal" if stack else "none"}}}, "overrides": []},
        "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
        "targets": [{"datasource": DS, "expr": e, "legendFormat": l, "refId": chr(65 + i)}
                    for i, (e, l) in enumerate(targets)],
    }
    panels.append(p)


def stat(title, expr, x, w=4, h=4, unit="short", decimals=None, thresholds=None):
    p = {
        "type": "stat", "title": title, "id": nid(), "datasource": DS,
        "gridPos": {"h": h, "w": w, "x": x, "y": y},
        "fieldConfig": {"defaults": {"unit": unit, "thresholds": {"mode": "absolute", "steps": thresholds or [
            {"color": "green", "value": None}]}}, "overrides": []},
        "options": {"colorMode": "value", "graphMode": "area", "reduceOptions": {"calcs": ["lastNotNull"]}},
        "targets": [{"datasource": DS, "expr": expr, "refId": "A"}],
    }
    if decimals is not None:
        p["fieldConfig"]["defaults"]["decimals"] = decimals
    panels.append(p)


def q(quantile, metric, by=""):
    return f'histogram_quantile({quantile}, sum by (le{by}) (rate({metric}_bucket[1m])))'


# --- headline stats ---------------------------------------------------------------
row("Overview")
stat("Orders / s", 'sum(rate(bulwark_gateway_decisions_total[1m]))', 0, unit="reqps", decimals=0)
stat("Pre-trade p99", q(0.99, "bulwark_gateway_check_duration_seconds"), 4, unit="s")
stat("Fills / s", 'sum(rate(bulwark_engine_events_total{type="fill"}[1m]))', 8, unit="short", decimals=0)
stat("Fill → read model p99", q(0.99, "bulwark_engine_fill_to_persist_seconds"), 12, unit="s")
stat("Engine lag (records)", 'sum(bulwark_consumer_lag_records{group="bulwark-engine"})', 16, decimals=0,
     thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 10000}, {"color": "red", "value": 50000}])
stat("Open margin calls", 'sum(bulwark_risk_open_breaches{type="margin_call"}) or vector(0)', 20, decimals=0,
     thresholds=[{"color": "green", "value": None}, {"color": "red", "value": 1}])
y += 4

# --- gateway --------------------------------------------------------------------------
row("Pre-trade gateway")
ts("Decisions / s", [
    ('sum by (result) (rate(bulwark_gateway_decisions_total[1m]))', "{{result}}"),
], 0, unit="reqps")
ts("Rejections by reason", [
    ('sum by (reason) (rate(bulwark_gateway_decisions_total{result="rejected"}[1m]))', "{{reason}}"),
], 8, unit="reqps", stack=True)
ts("Pipeline latency (in-process)", [
    (q(0.5, "bulwark_gateway_check_duration_seconds"), "p50"),
    (q(0.99, "bulwark_gateway_check_duration_seconds"), "p99"),
    (q(0.999, "bulwark_gateway_check_duration_seconds"), "p99.9"),
], 16, unit="s", desc="Time inside Gateway.Check; excludes network and gRPC framing.")
y += 8
ts("Control propagation (produce → enforced)", [
    (q(0.5, "bulwark_gateway_control_propagation_seconds", ", kind"), "p50 {{kind}}"),
    (q(0.99, "bulwark_gateway_control_propagation_seconds", ", kind"), "p99 {{kind}}"),
], 0, unit="s")
ts("Accounts per replica / reservations expired", [
    ('bulwark_gateway_accounts{job="gateway"}', "accounts {{instance}}"),
    ('sum(increase(bulwark_gateway_reservations_expired_total{job="gateway"}[5m]))', "expired reservations (5m)"),
], 8)
ts("Admin outbox relay delay", [
    (q(0.5, "bulwark_admin_outbox_relay_seconds"), "p50"),
    (q(0.99, "bulwark_admin_outbox_relay_seconds"), "p99"),
], 16, unit="s")
y += 8

# --- engine ---------------------------------------------------------------------------
row("Post-trade engine")
ts("Account events / s", [
    ('sum by (type) (rate(bulwark_engine_events_total[1m]))', "{{type}}"),
], 0, unit="short", stack=True)
ts("Fill latency", [
    (q(0.99, "bulwark_engine_fill_to_book_seconds"), "exec → positions p99"),
    (q(0.5, "bulwark_engine_fill_to_persist_seconds"), "exec → read model p50"),
    (q(0.99, "bulwark_engine_fill_to_persist_seconds"), "exec → read model p99"),
], 8, unit="s")
ts("Consumer lag by partition", [
    ('max by (partition) (bulwark_consumer_lag_records{group="bulwark-engine"})', "p{{partition}}"),
], 16, stack=True)
y += 8
ts("Commit duration / batch size", [
    (q(0.99, "bulwark_engine_commit_seconds"), "commit p99"),
    (q(0.5, "bulwark_engine_commit_seconds"), "commit p50"),
], 0, unit="s")
ts("Partitions per worker", [
    ('bulwark_engine_partitions', "{{member}}"),
], 8, stack=True, desc="Moves during rebalances (scale out, failover).")
ts("Mark-to-market pass", [
    (q(0.99, "bulwark_engine_mtm_seconds"), "p99"),
    (q(0.5, "bulwark_engine_mtm_seconds"), "p50"),
], 16, unit="s", desc="Valuing every owned account (positions, margin, VaR, breach checks).")
y += 8

# --- risk -------------------------------------------------------------------------------
row("Portfolio risk")
ts("Exposure", [
    ('sum(bulwark_risk_gross_notional)', "gross"),
    ('sum(bulwark_risk_net_notional)', "net"),
], 0, unit="currencyUSD")
ts("Equity / unrealized P&L / VaR", [
    ('sum(bulwark_risk_equity)', "equity"),
    ('sum(bulwark_risk_unrealized_pnl)', "unrealized P&L"),
    ('sum(bulwark_risk_var99_sum)', "Σ 1-day VaR 99%"),
], 8, unit="currencyUSD")
ts("Open breaches / deleverage sagas", [
    ('sum by (type) (bulwark_risk_open_breaches)', "open {{type}}"),
    ('sum by (state) (increase(bulwark_engine_sagas_total[5m]))', "saga {{state}} (5m)"),
], 16, stack=False)
y += 8

# --- venue & reliability ----------------------------------------------------------------
row("Venue simulator & reliability")
ts("Venue", [
    ('sum(rate(bulwark_sim_orders_total{job="simulator"}[1m]))', "orders in"),
    ('sum by (type) (rate(bulwark_sim_events_total{job="simulator"}[1m]))', "{{type}} out"),
], 0, unit="short")
ts("Failure signals", [
    ('sum(increase(bulwark_engine_dlq_total[5m]))', "dead-lettered (5m)"),
    ('sum(increase(bulwark_gateway_publish_failures_total[5m]))', "publish failures (5m)"),
    ('sum(increase(bulwark_produce_errors_total[5m]))', "produce errors (5m)"),
    ('sum by (kind) (increase(bulwark_engine_rebalance_total[5m]))', "rebalance {{kind}} (5m)"),
], 8)
ts("Partition recovery time", [
    (q(0.99, "bulwark_engine_partition_recovery_seconds"), "p99"),
    (q(0.5, "bulwark_engine_partition_recovery_seconds"), "p50"),
], 16, unit="s", desc="Loading a partition's committed state when it is assigned.")
y += 8

dash = {
    "uid": "bulwark", "title": "Bulwark — real-time risk", "tags": ["bulwark"],
    "timezone": "browser", "schemaVersion": 39, "version": 1, "refresh": "5s",
    "time": {"from": "now-15m", "to": "now"}, "panels": panels,
}
out = pathlib.Path(__file__).resolve().parent.parent / "monitoring/grafana/dashboards/bulwark.json"
out.write_text(json.dumps(dash, indent=2) + "\n")
print(f"wrote {out} ({len(panels)} panels)")
