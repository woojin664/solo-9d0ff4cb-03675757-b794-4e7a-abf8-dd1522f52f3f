"""告警解除演练台（服务换实例场景）。

页面与逻辑全部在本文件内：
- 两个样例实例（A/B）轮流挂在同一个 HTTP 地址（/metrics）上，以 Prometheus
  文本格式暴露 requests_total / failures_total；
- 后台抓取线程真正通过 HTTP 请求该地址；每轮（一次切换周期）最多一笔抓取在途；
- 每次切换开启新一轮，旧抓取即使晚到，也会因轮次号不匹配被整体丢弃，
  既不能建立基线也不能改动告警；
- 用同一轮内相邻两个成功样本的计数增量计算错误率：
  失败增量 / 请求增量 > 5% 告警，<= 5% 解除；
- 抓取失败 / 只有基线 / 无新增请求 => “待判断”，原告警状态保持不变。
"""

from __future__ import annotations

import math
import os
import re
import threading
import time
import urllib.request
import urllib.error
from datetime import datetime

from flask import Flask, jsonify, render_template, request

app = Flask(__name__)

# 抓取线程访问本进程的 /metrics；容器内与本地运行都走回环地址。
SCRAPE_URL = os.environ.get("SCRAPE_URL", "http://127.0.0.1:5000/metrics")
SCRAPE_TIMEOUT = float(os.environ.get("SCRAPE_TIMEOUT", "10"))
RATE_THRESHOLD = 0.05  # 错误率 > 5% 告警，<= 5% 解除
HISTORY_LIMIT = 30
LOG_LIMIT = 60

_lock = threading.RLock()

# ---- 实例数据：A/B 各自维护单调递增的 Prometheus 计数器 ------------------
_instances = {
    "A": {"requests_total": 0, "failures_total": 0},
    "B": {"requests_total": 0, "failures_total": 0},
}
_active_instance = "A"

# ---- 轮次（round）：每次切换/重置开启新一轮，轮次号单调递增 --------------
_round_id = 0
_round = None  # 当前轮状态 dict

# 一次性回包控制：下一次 /metrics 生效后自动复位
_pending_delay = 0.0
_pending_fail = False

# 全部抓取记录（含历史轮次，供界面展示“迟到回包”）
_scrapes: dict[int, dict] = {}
_scrape_seq = 0
_logs: list[dict] = []

# 全局告警：只能被“当前轮里的有效判定样本”改变；待判断/失败/迟到回包都不动它
_alarm_active = False


def _now() -> str:
    return datetime.now().strftime("%H:%M:%S")


def _log(level: str, message: str) -> None:
    _logs.insert(0, {"time": _now(), "level": level, "message": message})
    del _logs[LOG_LIMIT:]


def _new_round(reason: str) -> None:
    """开启新一轮。调用方需持锁。旧轮次对象保持冻结，迟到回包只会落到旧对象上。"""
    global _round_id, _round
    _round_id += 1
    _round = {
        "round_id": _round_id,
        "instance": _active_instance,
        "baseline": None,       # 首份成功样本：{"requests_total", "failures_total", "scrape_id"}
        "last_sample": None,    # 最近一份成功样本
        "in_flight_id": None,   # 本轮在途抓取 id（每轮最多一笔）
        "verdict": "pending",   # pending | alarm | ok
        "last_rate": None,      # 最近一次判定用的错误率
        "reason": reason,
        "started_at": _now(),
    }


# 启动即有第 1 轮
_new_round("启动")
_log("info", "演练台启动，初始实例 A，第 1 轮开始（首份成功样本只做基线）")


# --------------------------------------------------------------------------
# 模拟被监控服务：两个实例轮流占用的同一个 HTTP 地址
# --------------------------------------------------------------------------
@app.get("/metrics")
def metrics():
    """Prometheus 文本格式指标端点。

    延迟与失败均为“一次性”开关，仅作用于下一次回包。
    计数器在延迟结束后才读取，并带上当前实例标签，因此切换后迟到的回包
    会体现为新实例的数据——抓取线程靠轮次号而不是靠数据内容识别它。
    """
    global _pending_delay, _pending_fail
    with _lock:
        delay = _pending_delay
        will_fail = _pending_fail
        _pending_delay = 0.0
        _pending_fail = False
        inst = _active_instance
        req = _instances[inst]["requests_total"]
        fail = _instances[inst]["failures_total"]
    if delay > 0:
        time.sleep(delay)
    if will_fail:
        return (
            "# 模拟抓取失败：服务端主动返回 500\n",
            500,
            {"Content-Type": "text/plain; charset=utf-8"},
        )
    body = (
        "# HELP http_requests_total 累计请求总数（按实例标签区分）\n"
        "# TYPE http_requests_total counter\n"
        f'http_requests_total{{instance="{inst}"}} {req}\n'
        "# HELP http_failures_total 累计失败请求总数（按实例标签区分）\n"
        "# TYPE http_failures_total counter\n"
        f'http_failures_total{{instance="{inst}"}} {fail}\n'
    )
    return body, 200, {"Content-Type": "text/plain; version=0.0.4; charset=utf-8"}


# --------------------------------------------------------------------------
# 抓取（scrape）：后台线程通过真实 HTTP 调用 /metrics
# --------------------------------------------------------------------------
def _parse_metrics(text: str) -> dict:
    """解析 Prometheus 文本，取出两个计数器与 instance 标签。"""
    out: dict = {}
    label_re = re.compile(r'^(http_requests_total|http_failures_total)\{([^}]*)\}\s+(\d+)\s*$')
    for line in text.splitlines():
        m = label_re.match(line.strip())
        if not m:
            continue
        name, labels, value = m.groups()
        label_inst = re.search(r'instance="([^"]+)"', labels)
        out[name] = int(value)
        out["instance_label"] = label_inst.group(1) if label_inst else None
    return out


def _finish_scrape(scrape_id: int, round_id: int, ok: bool,
                   parsed: dict | None, error: str | None,
                   status_code: int | None, elapsed_ms: int) -> None:
    """抓取回包统一入口。旧轮次回包在此被整体丢弃。"""
    global _alarm_active

    with _lock:
        sc = _scrapes.get(scrape_id)
        if sc is None:
            return
        sc.update({
            "status": "success" if ok else "failed",
            "ok": ok,
            "error": error,
            "http_status": status_code,
            "elapsed_ms": elapsed_ms,
            "finished_at": _now(),
        })
        if parsed is not None:
            sc["metrics"] = {
                "requests_total": parsed.get("http_requests_total"),
                "failures_total": parsed.get("http_failures_total"),
                "instance_label": parsed.get("instance_label"),
            }

        # 核心保护：轮次号不匹配 => 迟到回包，冻结为 stale，不触碰任何判断状态
        if round_id != _round_id:
            sc["stale"] = True
            _log(
                "warn",
                f"第 {round_id} 轮的抓取 #{scrape_id} 迟到（当前已到第 {_round_id} 轮），"
                f"回包整体丢弃：基线与告警均不改动",
            )
            return

        # 回包属于当前轮，释放本轮在途槽位
        _round["in_flight_id"] = None

        if not ok:
            # 抓取失败：待判断，原告警照旧
            _round["verdict"] = "pending"
            _log("warn", f"抓取失败（{error}）：待判断，原告警状态保持不变")
            return

        label_inst = (parsed or {}).get("instance_label")
        if label_inst and label_inst != _round["instance"]:
            # 正常情况下同一轮内实例不会变化；记录标签不匹配，便于人工核对
            _log("warn", f"回包实例标签为 {label_inst}，与本轮实例 {_round['instance']} 不一致")

        sample = {
            "requests_total": parsed["http_requests_total"],
            "failures_total": parsed["http_failures_total"],
            "scrape_id": scrape_id,
        }

        if _round["baseline"] is None:
            # 首份成功样本只做基线，不参与判断
            _round["baseline"] = sample
            _round["last_sample"] = sample
            _round["verdict"] = "pending"
            _log("info", f"首份成功样本已记录为基线（请求 {sample['requests_total']} / "
                         f"失败 {sample['failures_total']}）：本轮待判断，原告警照旧")
            return

        prev = _round["last_sample"]
        d_req = sample["requests_total"] - prev["requests_total"]
        d_fail = sample["failures_total"] - prev["failures_total"]

        if d_req <= 0:
            # 无新增请求：无法用增量判断
            _round["last_sample"] = sample
            _round["verdict"] = "pending"
            _log("info", "相邻样本间无新增请求：待判断，原告警照旧")
            return

        rate = d_fail / d_req
        _round["last_rate"] = rate
        _round["last_sample"] = sample
        if rate > RATE_THRESHOLD:
            _round["verdict"] = "alarm"
            changed = not _alarm_active
            _alarm_active = True
            _log(
                "error",
                f"错误率 {d_fail}/{d_req} = {rate:.2%} > 5%：告警"
                + ("（状态切换：新增告警）" if changed else "（告警持续）"),
            )
        else:
            _round["verdict"] = "ok"
            changed = _alarm_active
            _alarm_active = False
            _log(
                "info",
                f"错误率 {d_fail}/{d_req} = {rate:.2%} <= 5%：解除告警"
                + ("（状态切换：告警解除）" if changed else "（本就无告警）"),
            )


def _scrape_worker(scrape_id: int, round_id: int):
    start = time.monotonic()
    try:
        with urllib.request.urlopen(SCRAPE_URL, timeout=SCRAPE_TIMEOUT) as resp:
            text = resp.read().decode("utf-8")
            status = resp.status
        parsed = _parse_metrics(text)
        if "http_requests_total" not in parsed or "http_failures_total" not in parsed:
            raise ValueError("回包缺少 http_requests_total / http_failures_total 指标")
        elapsed = int((time.monotonic() - start) * 1000)
        _finish_scrape(scrape_id, round_id, True, parsed, None, status, elapsed)
    except urllib.error.HTTPError as exc:
        elapsed = int((time.monotonic() - start) * 1000)
        _finish_scrape(scrape_id, round_id, False, None,
                       f"HTTP {exc.code}", exc.code, elapsed)
    except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
        elapsed = int((time.monotonic() - start) * 1000)
        reason = f"超时（>{SCRAPE_TIMEOUT:g}s）" if isinstance(exc, TimeoutError) else str(exc)
        _finish_scrape(scrape_id, round_id, False, None, reason, None, elapsed)


@app.post("/api/scrape")
def api_scrape():
    global _scrape_seq
    with _lock:
        if _round["in_flight_id"] is not None:
            return jsonify({"error": "本轮已有一笔抓取在途，每轮最多一笔，请等待回包或切换实例开新轮"}), 409
        _scrape_seq += 1
        scrape_id = _scrape_seq
        round_id = _round_id
        record = {
            "scrape_id": scrape_id,
            "round_id": round_id,
            "instance": _round["instance"],
            "status": "in_flight",
            "ok": None,
            "stale": False,
            "http_status": None,
            "error": None,
            "elapsed_ms": None,
            "started_at": _now(),
            "finished_at": None,
            "metrics": None,
        }
        _scrapes[scrape_id] = record
        _round["in_flight_id"] = scrape_id
        # 只保留最近 HISTORY_LIMIT 条
        if len(_scrapes) > HISTORY_LIMIT:
            for old_id in sorted(_scrapes)[: len(_scrapes) - HISTORY_LIMIT]:
                _scrapes.pop(old_id, None)
        _log("info", f"第 {round_id} 轮发起抓取 #{scrape_id}（目标实例 {_round['instance']}）")

    threading.Thread(
        target=_scrape_worker, args=(scrape_id, round_id), daemon=True
    ).start()
    return jsonify({"ok": True, "scrape_id": scrape_id, "round_id": round_id})


# --------------------------------------------------------------------------
# 演练操作：加计数 / 切换实例 / 回包延迟或失败 / 重置
# --------------------------------------------------------------------------
@app.post("/api/incr")
def api_incr():
    body = request.get_json(silent=True) or {}
    inst = body.get("instance")
    req = int(body.get("requests", 0) or 0)
    fail = int(body.get("failures", 0) or 0)
    if inst not in _instances:
        return jsonify({"error": "instance 必须是 A 或 B"}), 400
    if req < 0 or fail < 0 or req + fail <= 0:
        return jsonify({"error": "计数必须为非负整数，且至少增加一项"}), 400
    if fail > req:
        return jsonify({"error": "失败增量不能大于请求增量"}), 400
    with _lock:
        _instances[inst]["requests_total"] += req
        _instances[inst]["failures_total"] += fail
        _log("info", f"实例 {inst} 计数增加：请求 +{req}，失败 +{fail}")
        return jsonify({"ok": True, "instances": _snapshot_instances()})


@app.post("/api/switch")
def api_switch():
    global _active_instance
    with _lock:
        target = request.get_json(silent=True).get("instance") if request.get_json(silent=True) else None
        if target is not None and target not in _instances:
            return jsonify({"error": "instance 必须是 A 或 B"}), 400
        if target is None or target == _active_instance:
            target = "B" if _active_instance == "A" else "A"
        prev = _active_instance
        in_flight = _round["in_flight_id"]
        _active_instance = target
        _new_round(f"实例 {prev} -> {target}")
        if in_flight is not None:
            _log("warn", f"切换到实例 {target}，立即开启第 {_round_id} 轮；"
                         f"第 {_round_id - 1} 轮在途抓取 #{in_flight} 晚到将被丢弃")
        else:
            _log("info", f"切换到实例 {target}，立即开启第 {_round_id} 轮，可马上抓取")
        return jsonify({"ok": True, "active_instance": target, "round_id": _round_id})


@app.post("/api/delay")
def api_delay():
    global _pending_delay
    body = request.get_json(silent=True) or {}
    seconds = float(body.get("seconds", 2))
    if not (0 < seconds <= 20):
        return jsonify({"error": "延迟秒数需在 (0, 20] 之间"}), 400
    with _lock:
        _pending_delay = seconds
        _log("info", f"已设置下一次 /metrics 回包延迟 {seconds:g} 秒（一次性）")
        return jsonify({"ok": True, "pending_delay": _pending_delay})


@app.post("/api/fail")
def api_fail():
    global _pending_fail
    with _lock:
        _pending_fail = True
        _log("warn", "已设置下一次 /metrics 回包返回 500（一次性）")
        return jsonify({"ok": True, "pending_fail": True})


@app.post("/api/clear-faults")
def api_clear_faults():
    global _pending_delay, _pending_fail
    with _lock:
        _pending_delay, _pending_fail = 0.0, False
        _log("info", "已清除尚未生效的延迟/失败开关")
        return jsonify({"ok": True})


@app.post("/api/reset")
def api_reset():
    global _alarm_active, _active_instance, _pending_delay, _pending_fail, _scrapes, _scrape_seq, _round_id
    with _lock:
        # 抬高轮次号，使任何在途回包全部作废
        for inst in _instances.values():
            inst["requests_total"] = 0
            inst["failures_total"] = 0
        _active_instance = "A"
        _alarm_active = False
        _pending_delay, _pending_fail = 0.0, False
        _scrapes = {}
        _scrape_seq = 0
        _round_id = 0
        _new_round("手动重置")
        _log("info", "演练台已重置：计数清零、告警清除、回到实例 A 第 1 轮")
        return jsonify({"ok": True})


# --------------------------------------------------------------------------
# 状态快照与页面
# --------------------------------------------------------------------------
def _snapshot_instances():
    return {k: dict(v) for k, v in _instances.items()}


@app.get("/api/state")
def api_state():
    with _lock:
        scrape_list = [_scrapes[k] for k in sorted(_scrapes, reverse=True)]
        return jsonify({
            "active_instance": _active_instance,
            "alarm_active": _alarm_active,
            "threshold": RATE_THRESHOLD,
            "instances": _snapshot_instances(),
            "round": dict(_round),
            "current_round_id": _round_id,
            "in_flight": _round["in_flight_id"] is not None,
            "pending_delay": _pending_delay,
            "pending_fail": _pending_fail,
            "scrapes": scrape_list,
            "logs": list(_logs),
        })


@app.get("/")
def index():
    return render_template("index.html")


if __name__ == "__main__":
    # threaded=True：延迟回包期间界面仍可操作（例如切换实例开新轮）
    app.run(host="0.0.0.0", port=5000, threaded=True)
