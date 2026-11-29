#!/usr/bin/env python3
"""演练台端到端自测：通过真实 HTTP 接口驱动页面同款 API。

覆盖场景：
  1. 首份成功样本只做基线 -> 待判断
  2. 增量错误率 > 5% -> 告警
  3. 增量错误率 <= 5% -> 解除
  4. 抓取失败（500）-> 待判断，原告警照旧
  5. 无新增请求 -> 待判断，原告警照旧
  6. 每轮最多一笔在途，重复发起被 409 拒绝
  7. 切换实例立即开新轮，可马上抓取
  8. 旧轮次迟到回包（延迟期间切换）被丢弃，不改基线/告警
  9. 切换实例本身不改变全局告警
 10. 重置后回到初始状态
 11. 读取 /diagnostics 不触发抓取、不消耗故障开关；重置不清累计
 12. 当前轮成功/失败分别累计，闭合关系成立
 13. 切换后旧抓取在途（stale），迟到 500 结束记过期而非失败
 14. 重置时在途抓取继续统计，结束后记过期
 15. 抓取记录滚动淘汰后累计数仍继续
 16. 演练页可直接打开诊断端点

用法：python3 -I scripts/selftest.py [base_url]
"""
import json
import sys
import time
import urllib.request
import urllib.error

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:5000"
PASS, FAIL = 0, 0


def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def state():
    return call("GET", "/api/state")[1]


def diagnostics():
    """读取 /diagnostics，解析为 dict；同时返回原始文本以校验格式。"""
    with urllib.request.urlopen(BASE + "/diagnostics", timeout=15) as resp:
        text = resp.read().decode()
        ctype = resp.headers.get("Content-Type", "")
    values = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        name, _, val = line.partition(" ")
        values[name] = int(val)
    return values, text, ctype


def wait_diag(predicate, timeout=12, what="诊断条件"):
    """轮询 /diagnostics 直到 predicate 为真（用于等在途回包落到累计里）。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        d, _, _ = diagnostics()
        if predicate(d):
            return d
        time.sleep(0.1)
    raise AssertionError(f"{what} 超时未满足")


def closed(d):
    """闭合校验：已受理 = 成功 + 失败 + 过期 + 当前轮在途 + 旧轮在途。"""
    return d["drill_scrapes_accepted_total"] == (
        d["drill_scrapes_success_total"] + d["drill_scrapes_failure_total"]
        + d["drill_scrapes_expired_total"]
        + d["drill_scrapes_in_flight_current"] + d["drill_scrapes_in_flight_stale"]
    )


def wait_complete(scrape_id, timeout=12):
    """等待某笔抓取离开 in_flight。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        st = state()
        for s in st["scrapes"]:
            if s["scrape_id"] == scrape_id and s["status"] != "in_flight":
                return s
        time.sleep(0.1)
    raise AssertionError(f"抓取 #{scrape_id} 超时未完成")


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {detail}")


def scrape_ok():
    status, data = call("POST", "/api/scrape")
    assert status == 200, (status, data)
    return data["scrape_id"], data["round_id"]


def main():
    print(f"目标：{BASE}\n== 重置环境 ==")
    call("POST", "/api/reset")
    call("POST", "/api/clear-faults")

    print("== 场景1：首份成功样本只做基线 ==")
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 0})
    sid, rid = scrape_ok()
    s = wait_complete(sid)
    st = state()
    check("基线已记录", st["round"]["baseline"] is not None)
    check("首份样本后为待判断", st["round"]["verdict"] == "pending", str(st["round"]))
    check("首份样本不产生告警", st["alarm_active"] is False)
    check("抓取记录成功", s["status"] == "success" and s["http_status"] == 200)

    print("== 场景2：错误率 > 5% -> 告警（100 请求 / 10 失败 = 10%）==")
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 10})
    sid, _ = scrape_ok()
    wait_complete(sid)
    st = state()
    check("判定为告警", st["round"]["verdict"] == "alarm", str(st["round"]))
    check("全局告警已置位", st["alarm_active"] is True)
    check("错误率记录为 10%", abs(st["round"]["last_rate"] - 0.10) < 1e-9)

    print("== 场景3：错误率 <= 5% -> 解除（100 请求 / 2 失败 = 2%）==")
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 2})
    sid, _ = scrape_ok()
    wait_complete(sid)
    st = state()
    check("判定为正常/解除", st["round"]["verdict"] == "ok", str(st["round"]))
    check("全局告警已清除", st["alarm_active"] is False)

    print("== 场景4：抓取失败 -> 待判断，原告警照旧 ==")
    # 先制造一个告警
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 20})
    sid, _ = scrape_ok()
    wait_complete(sid)
    st = state()
    check("前置：告警再次置位", st["alarm_active"] is True)
    call("POST", "/api/fail")
    sid, _ = scrape_ok()
    s = wait_complete(sid)
    st = state()
    check("失败抓取记录为 failed/500", s["status"] == "failed" and s["http_status"] == 500)
    check("失败后为待判断", st["round"]["verdict"] == "pending")
    check("原告警保持不变", st["alarm_active"] is True)

    print("== 场景5：无新增请求 -> 待判断，原告警照旧 ==")
    sid, _ = scrape_ok()
    wait_complete(sid)
    st = state()
    check("无新增请求时待判断", st["round"]["verdict"] == "pending", str(st["round"]))
    check("原告警保持不变", st["alarm_active"] is True)

    print("== 场景6：每轮最多一笔在途，重复发起被 409 ==")
    call("POST", "/api/delay", {"seconds": 2})
    sid1, rid1 = scrape_ok()
    status, data = call("POST", "/api/scrape")
    check("在途时第二次抓取被拒(409)", status == 409, str((status, data)))
    s1 = wait_complete(sid1)
    check("延迟抓取最终成功", s1["status"] == "success" and s1["elapsed_ms"] >= 1500)

    print("== 场景7：切换实例立即开新轮，可马上抓取 ==")
    status, data = call("POST", "/api/switch", {})
    check("切换到 B", data["active_instance"] == "B" and data["round_id"] == rid1 + 1)
    st = state()
    check("新轮无在途、无基线", st["round"]["baseline"] is None and st["in_flight"] is False)
    call("POST", "/api/incr", {"instance": "B", "requests": 50, "failures": 0})
    sid, rid_b = scrape_ok()
    check("切换后可立即抓取", rid_b == rid1 + 1)
    s = wait_complete(sid)
    st = state()
    check("B 首份样本做基线、待判断", s["status"] == "success" and st["round"]["verdict"] == "pending")

    print("== 场景8：旧轮迟到回包在切回后到达 -> 丢弃，不改基线/告警 ==")
    # B 轮制造延迟抓取，在途时切回 A（再切到 B 验证“切回原实例后才到”）
    call("POST", "/api/delay", {"seconds": 3})
    sid_late, rid_late = scrape_ok()  # 属于 B 轮
    call("POST", "/api/switch", {})   # -> A，新轮
    call("POST", "/api/incr", {"instance": "A", "requests": 10, "failures": 0})
    sid_a, rid_a = scrape_ok()        # A 轮立即抓取并应先完成
    s_a = wait_complete(sid_a)
    st = state()
    check("A 轮抓取正常完成并成为基线", s_a["status"] == "success"
          and st["round"]["baseline"]["scrape_id"] == sid_a)
    alarm_before_late = st["alarm_active"]
    call("POST", "/api/switch", {})   # -> B，模拟“切回原实例”
    s_late = wait_complete(sid_late)  # 此时 B 的迟到回包才到
    st = state()
    check("迟到回包标记 stale 已丢弃", s_late["stale"] is True and s_late["status"] == "success")
    check("丢弃不改变全局告警", st["alarm_active"] == alarm_before_late)
    check("当前轮基线不被迟到回包改写",
          st["round"]["baseline"] is None or st["round"]["baseline"]["scrape_id"] != sid_late)

    print("== 场景9：切换实例本身不改变全局告警 ==")
    call("POST", "/api/reset")
    # 场景8 结束时当前实例为 B，这里显式切到 A 再构造告警
    st0 = state()
    if st0["active_instance"] != "A":
        call("POST", "/api/switch", {"instance": "A"})
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 0})
    sid, _ = scrape_ok(); wait_complete(sid)  # 基线
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 30})
    sid, _ = scrape_ok(); wait_complete(sid)  # 增量 30/100 = 30% > 5% 告警
    st = state()
    check("前置：告警置位（增量错误率 30%）",
          st["alarm_active"] is True and st["round"]["verdict"] == "alarm"
          and abs(st["round"]["last_rate"] - 0.30) < 1e-9)
    call("POST", "/api/switch", {})
    st = state()
    check("切换后告警依旧", st["alarm_active"] is True)
    check("切换后新一轮待判断", st["round"]["verdict"] == "pending")

    print("== 场景10：重置恢复初始状态 ==")
    call("POST", "/api/reset")
    st = state()
    check("告警清除", st["alarm_active"] is False)
    check("回到实例 A 第 1 轮", st["active_instance"] == "A" and st["current_round_id"] == 1)
    check("计数清零", st["instances"]["A"]["requests_total"] == 0
          and st["instances"]["B"]["failures_total"] == 0)
    check("无在途抓取", st["in_flight"] is False)

    # ---------------- 诊断端点相关场景 ----------------
    print("== 场景11：读取 /diagnostics 不触发抓取、不消耗故障开关 ==")
    call("POST", "/api/reset")
    d0, text0, ctype0 = diagnostics()
    check("诊断响应为标准 Prometheus 文本",
          ctype0.startswith("text/plain; version=0.0.4"), ctype0)
    check("诊断含 HELP/TYPE 行", "# TYPE drill_scrapes_accepted_total counter" in text0)
    # 设置一次性故障开关后只读诊断：若诊断触发了抓取，开关就会被消耗掉
    call("POST", "/api/delay", {"seconds": 1})
    call("POST", "/api/fail")
    d1, _, _ = diagnostics()
    diagnostics()
    st = state()
    check("读诊断后开关仍在", st["pending_delay"] == 1 and st["pending_fail"] is True)
    check("读诊断不发起抓取（在途仍 0、受理数不变）",
          d1["drill_scrapes_in_flight_current"] == 0
          and d1["drill_scrapes_accepted_total"] == d0["drill_scrapes_accepted_total"])
    call("POST", "/api/clear-faults")

    print("== 场景12：当前轮成功/失败分别累计，闭合关系成立 ==")
    call("POST", "/api/reset")
    base, _, _ = diagnostics()
    a0 = base["drill_scrapes_accepted_total"]
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 0})
    sid, _ = scrape_ok(); wait_complete(sid)                 # 当前轮成功
    call("POST", "/api/fail")
    sid, _ = scrape_ok(); wait_complete(sid)                 # 当前轮失败(500)
    d, _, _ = diagnostics()
    check("受理数增加 2", d["drill_scrapes_accepted_total"] == a0 + 2, str(d))
    check("当前轮成功 +1", d["drill_scrapes_success_total"] == base["drill_scrapes_success_total"] + 1)
    check("当前轮失败 +1", d["drill_scrapes_failure_total"] == base["drill_scrapes_failure_total"] + 1)
    check("闭合：受理 = 成功+失败+过期+两类在途", closed(d), str(d))
    check("无在途时两类在途均为 0",
          d["drill_scrapes_in_flight_current"] == 0 and d["drill_scrapes_in_flight_stale"] == 0)

    print("== 场景13：切换后旧抓取在途（stale），迟到 500 记过期而非失败 ==")
    call("POST", "/api/delay", {"seconds": 3})
    sid_late, _ = scrape_ok()             # 发起于当前轮，回包被延迟
    d_mid, _, _ = diagnostics()
    check("切换前该抓取属当前轮在途", d_mid["drill_scrapes_in_flight_current"] == 1
          and d_mid["drill_scrapes_in_flight_stale"] == 0, str(d_mid))
    call("POST", "/api/switch", {})       # 切走 -> 旧抓取变成旧轮在途
    d_sw, _, _ = diagnostics()
    check("切换后归入旧轮在途", d_sw["drill_scrapes_in_flight_current"] == 0
          and d_sw["drill_scrapes_in_flight_stale"] == 1, str(d_sw))
    check("切换后在途仍闭合", closed(d_sw), str(d_sw))
    s_late = wait_complete(sid_late)
    d_end, _, _ = diagnostics()
    check("迟到成功回包记过期", d_end["drill_scrapes_expired_total"] == d_sw["drill_scrapes_expired_total"] + 1
          and d_end["drill_scrapes_success_total"] == d_sw["drill_scrapes_success_total"],
          str(d_end))
    check("结束时旧轮在途归零", d_end["drill_scrapes_in_flight_stale"] == 0, str(d_end))
    check("迟到结束不改界面判定", s_late["stale"] is True)

    # 再构造一次“迟到且收到 500”的回包：延迟与 500 都必须在下一次 /metrics 开始前设好
    call("POST", "/api/delay", {"seconds": 3})
    call("POST", "/api/fail")
    sid_late2, _ = scrape_ok()
    call("POST", "/api/switch", {})
    d_before500, _, _ = diagnostics()
    wait_complete(sid_late2)
    d_500, _, _ = diagnostics()
    check("迟到 500 也记过期而非失败",
          d_500["drill_scrapes_expired_total"] == d_before500["drill_scrapes_expired_total"] + 1
          and d_500["drill_scrapes_failure_total"] == d_before500["drill_scrapes_failure_total"],
          str(d_500))
    check("迟到 500 后闭合", closed(d_500), str(d_500))

    print("== 场景14：重置时在途抓取继续统计，结束后记过期 ==")
    call("POST", "/api/delay", {"seconds": 3})
    sid_reset, _ = scrape_ok()
    d_pre, _, _ = diagnostics()
    call("POST", "/api/reset")
    d_post, _, _ = diagnostics()
    check("重置后受理数不清零", d_post["drill_scrapes_accepted_total"] == d_pre["drill_scrapes_accepted_total"])
    check("重置后旧在途仍可见", d_post["drill_scrapes_in_flight_stale"] == 1
          and d_post["drill_scrapes_in_flight_current"] == 0, str(d_post))
    check("重置后在途仍闭合", closed(d_post), str(d_post))
    # 重置已清空展示记录，不能再靠 /api/state 等待；改为等诊断里旧在途归零
    d_done = wait_diag(lambda d: d["drill_scrapes_in_flight_stale"] == 0, what="重置前抓取结束")
    check("重置前发出的抓取结束后记过期",
          d_done["drill_scrapes_expired_total"] == d_post["drill_scrapes_expired_total"] + 1,
          str(d_done))
    check("重置前抓取结束不影响新第 1 轮界面（不残留 harness 记录）", state()["in_flight"] is False)

    print("== 场景15：抓取记录滚动淘汰后累计数仍继续 ==")
    before, _, _ = diagnostics()
    # 连续抓取，超过 HISTORY_LIMIT(30) 的展示记录上限；每轮一笔，不切换也可重复抓取
    for _ in range(35):
        sid, _ = scrape_ok()
        wait_complete(sid)
    d_roll, _, _ = diagnostics()
    st = state()
    check("展示记录被限制在 30 条", len(st["scrapes"]) == 30, str(len(st["scrapes"])))
    check("淘汰后已受理仍按实际笔数累计",
          d_roll["drill_scrapes_accepted_total"] == before["drill_scrapes_accepted_total"] + 35,
          str(d_roll))
    check("淘汰后成功数仍按实际笔数累计",
          d_roll["drill_scrapes_success_total"] == before["drill_scrapes_success_total"] + 35,
          str(d_roll))
    check("淘汰后闭合仍成立", closed(d_roll), str(d_roll))

    print("== 场景16：演练页可直接打开诊断端点 ==")
    with urllib.request.urlopen(BASE + "/", timeout=15) as resp:
        page = resp.read().decode()
    check("演练页含 /diagnostics 链接", 'href="/diagnostics"' in page)

    print(f"\n结果：{PASS} 通过 / {FAIL} 失败")
    sys.exit(1 if FAIL else 0)


if __name__ == "__main__":
    main()
