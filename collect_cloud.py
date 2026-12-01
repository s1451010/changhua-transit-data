from datetime import datetime, timedelta, timezone
import os
import time
import pandas as pd
import requests

# 強制使用台灣時區 (UTC+8)
TW_TZ = timezone(timedelta(hours=8))

CLIENT_ID = os.environ.get("TDX_CLIENT_ID", "").strip()
CLIENT_SECRET = os.environ.get("TDX_CLIENT_SECRET", "").strip()


def get_token():
    url = "https://tdx.transportdata.tw/auth/realms/TDXConnect/protocol/openid-connect/token"
    res = requests.post(
        url,
        data={
            "grant_type": "client_credentials",
            "client_id": CLIENT_ID,
            "client_secret": CLIENT_SECRET,
        },
        timeout=20,
    )
    res.raise_for_status()
    return res.json()["access_token"]


def fetch_tdx_list(url, headers, label):
    """安全呼叫 TDX API：自動間隔避開限流，確認回傳為非空清單才放行"""
    for attempt in range(1, 4):
        time.sleep(1.5)  # 每次請求前暫停 1.5 秒，避免觸發 TDX 免費版每秒請求上限
        try:
            res = requests.get(url, headers=headers, timeout=20)
            if res.status_code == 200:
                data = res.json()
                if isinstance(data, list) and len(data) > 0:
                    return data
                print(f"[{label}] 第 {attempt} 次回傳非清單或空資料：{str(data)[:120]}")
            else:
                print(f"[{label}] 第 {attempt} 次 HTTP {res.status_code}：{res.text[:120]}")
        except Exception as e:
            print(f"[{label}] 第 {attempt} 次連線異常：{e}")
        time.sleep(4)
    raise RuntimeError(f"[{label}] 連續 3 次無法取得有效資料，中止本次寫入以免產生空白列。")


def save_static_data(headers, today_str):
    """一次性下載靜態資料：MOOVO站點座標、公車站牌座標、今日台鐵彰化站時刻表"""
    if not os.path.exists("static_moovo_stations.csv") or os.path.getsize("static_moovo_stations.csv") < 200:
        data = fetch_tdx_list(
            "https://tdx.transportdata.tw/api/basic/v2/Bike/Station/City/ChanghuaCounty?%24format=JSON",
            headers,
            "MOOVO站點",
        )
        pd.json_normalize(data).to_csv("static_moovo_stations.csv", index=False, encoding="utf-8-sig")

    if not os.path.exists("static_bus_stops.csv") or os.path.getsize("static_bus_stops.csv") < 200:
        data = fetch_tdx_list(
            "https://tdx.transportdata.tw/api/basic/v2/Bus/Stop/City/ChanghuaCounty?%24format=JSON",
            headers,
            "公車站牌",
        )
        pd.json_normalize(data).to_csv("static_bus_stops.csv", index=False, encoding="utf-8-sig")

    tra_file = f"static_tra_changhua_{today_str}.csv"
    if not os.path.exists(tra_file) or os.path.getsize(tra_file) < 200:
        data = fetch_tdx_list(
            f"https://tdx.transportdata.tw/api/basic/v2/Rail/TRA/DailyTimetable/Station/3360/{today_str}?%24format=JSON",
            headers,
            "台鐵時刻表",
        )
        pd.json_normalize(data).to_csv(tra_file, index=False, encoding="utf-8-sig")


def collect_realtime_snapshot():
    token = get_token()
    headers = {"Authorization": f"Bearer {token}"}

    now_tw = datetime.now(TW_TZ)
    now_str = now_tw.strftime("%Y-%m-%d %H:%M:%S")
    today_str = now_tw.strftime("%Y-%m-%d")

    save_static_data(headers, today_str)

    # A. 抓取 MOOVO 即時車輛數
    bike_url = "https://tdx.transportdata.tw/api/basic/v2/Bike/Availability/City/ChanghuaCounty?%24format=JSON"
    bike_data = fetch_tdx_list(bike_url, headers, "MOOVO即時車況")
    df_bike = pd.json_normalize(bike_data)
    df_bike["FetchTime"] = now_str

    bike_cols = [
        "StationUID",
        "StationID",
        "ServiceStatus",
        "ServiceType",
        "AvailableRentBikes",
        "AvailableReturnBikes",
        "SrcUpdateTime",
        "UpdateTime",
        "AvailableRentBikesDetail.GeneralBikes",
        "AvailableRentBikesDetail.ElectricBikes",
        "FetchTime",
    ]
    df_bike = df_bike.reindex(columns=bike_cols)

    bike_file = f"log_moovo_{today_str}.csv"
    df_bike.to_csv(
        bike_file,
        mode="a",
        header=not os.path.exists(bike_file),
        index=False,
        encoding="utf-8-sig",
    )

    # B. 抓取彰化市區公車預估到站時間 (N1)
    bus_url = "https://tdx.transportdata.tw/api/basic/v2/Bus/EstimatedTimeOfArrival/Streaming/City/ChanghuaCounty?%24format=JSON"
    bus_data = fetch_tdx_list(bus_url, headers, "公車即時動態")
    df_bus = pd.json_normalize(bus_data)

    keep_cols = [
        "RouteUID",
        "RouteName.Zh_tw",
        "Direction",
        "StopUID",
        "StopName.Zh_tw",
        "EstimateTime",
        "StopStatus",
        "UpdateTime",
    ]
    df_bus = df_bus.reindex(columns=keep_cols)
    df_bus["FetchTime"] = now_str

    bus_file = f"log_bus_n1_{today_str}.csv"
    df_bus.to_csv(
        bus_file,
        mode="a",
        header=not os.path.exists(bus_file),
        index=False,
        encoding="utf-8-sig",
    )

    print(f"[{now_str} TST] 成功寫入 -> MOOVO: {len(df_bike)} 站 | 公車動態: {len(df_bus)} 筆")


if __name__ == "__main__":
    collect_realtime_snapshot()
