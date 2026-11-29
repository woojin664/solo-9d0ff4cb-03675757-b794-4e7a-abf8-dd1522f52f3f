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

    print(f"\n结果：{PASS} 通过 / {FAIL} 失败")
    sys.exit(1 if FAIL else 0)


if __name__ == "__main__":
    main()
