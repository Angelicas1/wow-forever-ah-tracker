import os
import sys
import gzip
import json
import time
import math
import argparse
import statistics
import threading
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests

# ================= AYARLAR =================
# GitHub Secrets'tan okunur (lokalde test için ortam değişkeni tanımlanabilir)
CLIENT_ID = os.environ.get("BNET_CLIENT_ID", "").strip()
CLIENT_SECRET = os.environ.get("BNET_CLIENT_SECRET", "").strip()

ROLLING_HOURS = 72              # Son 72 saat (3 gün) kayan pencere
MIN_SNAPSHOT_GAP_SEC = 1800     # 30 dk içindeki çift manuel tetiklemede aynı saati şişirme
PROBE_WORKERS = 14              # İlk kurulumda EU house_id keşfi için paralel işçi
DOWNLOAD_WORKERS = 8            # 8 sunucuyu aynı anda indir

# US sunucuları kesin bilinen kimlikler; EU ilk çalışmada otomatik keşfedilip servers_config.json'a kaydedilir
KNOWN_US_SERVERS = [
    {"key": "US_NORMAL_ALLIANCE", "region": "us", "ruleset_id": 2, "house_id": 111, "label": "US Normal Alliance"},
    {"key": "US_NORMAL_HORDE",    "region": "us", "ruleset_id": 2, "house_id": 114, "label": "US Normal Horde"},
    {"key": "US_PVP_ALLIANCE",    "region": "us", "ruleset_id": 1, "house_id": 110, "label": "US PvP Alliance"},
    {"key": "US_PVP_HORDE",       "region": "us", "ruleset_id": 1, "house_id": 113, "label": "US PvP Horde"},
]

# EU tarafında Alliance vs Horde ayrımı için klasik/Forever fraksiyon-özel eşya ID'leri (tarif, pet, başlangıç)
ALLIANCE_MARKER_ITEMS = {
    728,    # Recipe: Westfall Stew
    2697,   # Recipe: Goretusk Liver Pie
    2699,   # Recipe: Redridge Goulash
    2700,   # Recipe: Succulent Pork Ribs
    3678,   # Recipe: Crocolisk Steak
    5482,   # Recipe: Kaldorei Spider Kabob
    5486,   # Recipe: Strider Stew
    6892,   # Recipe: Smoked Bear Meat
    8485,   # Cat Carrier (Bombay)
    8486,   # Cat Carrier (Cornish Rex)
    8487,   # Cat Carrier (Orange Tabby)
    8488,   # Cat Carrier (Silver Tabby)
    8490,   # Cat Carrier (Siamese)
    8491,   # Cat Carrier (Black Tabby)
    8500,   # Great Horned Owl
    8501,   # Hawk Owl
    8497,   # Rabbit Crate (Snowshoe)
}

HORDE_MARKER_ITEMS = {
    5483,   # Recipe: Scorpid Surprise
    5484,   # Recipe: Roasted Kodo Meat
    5489,   # Recipe: Dig Rat Stew
    12226,  # Recipe: Crispy Bat Wing
    10393,  # Undercity Cockroach
    10394,  # Brown Prairie Dog
    10392,  # Crimson Snake
    10360,  # Black Kingsnake
    10361,  # Brown Snake
    5488,   # Recipe: Crispy Lizard Tail
    5485,   # Recipe: Fillet of Frenzy
    16111,  # Recipe: Spiced Chili Crab (neutral/horde heavy)
    3734,   # Recipe: Big Bear Steak
}

SUMMARY_FIELDS = [
    "last_min",     # 0: Son anlık en ucuz (g)
    "last_top5",    # 1: Son anlık ilk 5 birim ortalaması (g)
    "last_qty",     # 2: Son anlık toplam AH stoğu
    "med_24h",      # 3: Son 24 saat medyan en ucuz (g)
    "p25_24h",      # 4: Son 24 saat alt çeyrek %25 fiyat (g)
    "med_72h",      # 5: Son 72 saat medyan en ucuz (g)
    "p25_72h",      # 6: Son 72 saat alt çeyrek %25 fiyat (g)
    "samples_24h",  # 7: Son 24 saatteki gözlem sayısı
    "samples_72h",  # 8: Son 72 saatteki gözlem sayısı
    "sold_24h",     # 9: Son 24 saat tahmini satılan adet
    "sold_72h",     # 10: Son 72 saat tahmini satılan adet
    "is_comm",      # 11: 1=Stackli (commodity), 0=Tekli (regular)
]

thread_local = threading.local()

def get_session():
    if not hasattr(thread_local, "s"):
        s = requests.Session()
        s.headers.update({"Accept-Encoding": "gzip"})
        thread_local.s = s
    return thread_local.s

def get_token(region, cid, csec):
    url = f"https://{region}.battle.net/oauth/token"
    try:
        r = requests.post(url, data={"grant_type": "client_credentials"}, auth=(cid, csec), timeout=20)
        if r.status_code == 200:
            return r.json()["access_token"]
    except Exception:
        pass
    r = requests.post("https://oauth.battle.net/token", data={"grant_type": "client_credentials"}, auth=(cid, csec), timeout=20)
    r.raise_for_status()
    return r.json()["access_token"]

def api_get(token, url, params=None, timeout=60):
    r = None
    for attempt in range(1, 4):
        try:
            r = get_session().get(url, headers={"Authorization": f"Bearer {token}"}, params=params, timeout=timeout)
            if r.status_code == 429:
                wait = min(float(r.headers.get("Retry-After", 1.5 * attempt)), 5.0)
                time.sleep(wait)
                continue
            return r
        except Exception:
            if attempt == 3:
                raise
            time.sleep(0.8 * attempt)
    return r

def fetch_ah_raw(token, region, ruleset_id, house_id):
    ns = f"dynamic-forever-{region}"
    base = f"https://{region}.api.blizzard.com/data/wow/ruleset/{ruleset_id}/auctions/{house_id}"
    r = api_get(token, base, params={"namespace": ns, "locale": "en_US"}, timeout=90)
    if r is None or r.status_code != 200:
        code = r.status_code if r is not None else -1
        raise RuntimeError(f"AH fetch failed ({region} R{ruleset_id}/H{house_id}): HTTP {code}")
    j = r.json()
    reg = j.get("auctions", []) or []

    comm_href = (j.get("commodities") or {}).get("href")
    if comm_href and "namespace=" not in comm_href:
        comm_href += ("&" if "?" in comm_href else "?") + f"namespace={ns}"
    if comm_href:
        rc = api_get(token, comm_href, timeout=90)
    else:
        rc = api_get(token, base + "/commodities", params={"namespace": ns, "locale": "en_US"}, timeout=90)
    comm = (rc.json().get("auctions", []) or []) if (rc is not None and rc.status_code == 200) else []
    return reg, comm, j

def _classify_faction_from_payload(meta_json, reg, comm):
    # 1) JSON içinde faction veya isim varsa doğrudan kullan
    text_blob = json.dumps({
        k: meta_json.get(k) for k in ("name", "faction", "auction_house", "type") if k in meta_json
    }).lower()
    if "alliance" in text_blob:
        return "ALLIANCE"
    if "horde" in text_blob:
        return "HORDE"
    if "neutral" in text_blob or "blackwater" in text_blob:
        return "NEUTRAL"

    # 2) Fraksiyon-özel eşya işaretçilerine göre puanla
    present_ids = set()
    for a in reg:
        iid = (a.get("item") or {}).get("id")
        if iid:
            present_ids.add(int(iid))
    for a in comm:
        iid = (a.get("item") or {}).get("id")
        if iid:
            present_ids.add(int(iid))

    a_score = len(present_ids & ALLIANCE_MARKER_ITEMS)
    h_score = len(present_ids & HORDE_MARKER_ITEMS)
    if a_score > h_score:
        return "ALLIANCE"
    if h_score > a_score:
        return "HORDE"
    return "UNKNOWN"

def discover_eu_servers(token_eu):
    """
    EU Forever sunucularının (Normal/PvP x Alliance/Horde) house_id'lerini otomatik keşfeder.
    Önce Blizzard index uç noktalarını dener, bulamazsa paralel tarama yapar.
    """
    ns = "dynamic-forever-eu"
    found = []

    # 1) Önce ruleset listesini kontrol et
    rulesets = {1: "PVP", 2: "NORMAL"}
    try:
        ri = api_get(token_eu, "https://eu.api.blizzard.com/data/wow/ruleset/index",
                     params={"namespace": ns, "locale": "en_US"}, timeout=20)
        if ri is not None and ri.status_code == 200:
            rs_list = ri.json().get("rulesets") or []
            if rs_list:
                rulesets = {}
                for rs in rs_list:
                    rid = int(rs.get("id"))
                    rname = str(rs.get("name") or "").upper()
                    if "PVP" in rname:
                        rulesets[rid] = "PVP"
                    elif "NORMAL" in rname or "PVE" in rname:
                        rulesets[rid] = "NORMAL"
                    else:
                        rulesets[rid] = "PVP" if rid == 1 else ("NORMAL" if rid == 2 else f"R{rid}")
    except Exception:
        pass

    print(f"🔎 EU Forever rulesetleri: {rulesets}")

    for rid, rtag in sorted(rulesets.items()):
        if rtag not in ("PVP", "NORMAL"):
            continue
        candidate_houses = []

        # 1a) /ruleset/{rid}/auctions/index dene
        for path in (
            f"https://eu.api.blizzard.com/data/wow/ruleset/{rid}/auctions/index",
            f"https://eu.api.blizzard.com/data/wow/ruleset/{rid}",
        ):
            try:
                rx = api_get(token_eu, path, params={"namespace": ns, "locale": "en_US"}, timeout=20)
                if rx is not None and rx.status_code == 200:
                    rj = rx.json()
                    for key in ("auctions", "auction_houses", "houses"):
                        for item in (rj.get(key) or []):
                            hid = item.get("id")
                            if not hid and isinstance(item.get("key"), dict):
                                href = str(item["key"].get("href") or "")
                                tail = href.split("?")[0].rstrip("/").split("/")[-1]
                                if tail.isdigit():
                                    hid = int(tail)
                            if hid and int(hid) not in candidate_houses:
                                candidate_houses.append(int(hid))
            except Exception:
                pass

        # 1b) Index boşsa yaygın aralığı (1..250) hızlı paralel tara
        if not candidate_houses:
            print(f"   ↳ EU R{rid} ({rtag}) house_id aralığı taranıyor (1..250)...")
            def _probe(hid):
                u = f"https://eu.api.blizzard.com/data/wow/ruleset/{rid}/auctions/{hid}"
                try:
                    rp = api_get(token_eu, u, params={"namespace": ns, "locale": "en_US"}, timeout=12)
                    if rp is not None and rp.status_code == 200:
                        pj = rp.json()
                        cnt = len(pj.get("auctions") or [])
                        if cnt > 0 or pj.get("commodities"):
                            return hid
                except Exception:
                    pass
                return None

            with ThreadPoolExecutor(max_workers=PROBE_WORKERS) as ex:
                for res in ex.map(_probe, range(1, 251)):
                    if res is not None:
                        candidate_houses.append(res)

        if not candidate_houses:
            print(f"   ⚠️ EU R{rid} ({rtag}) için aktif AH bulunamadı.")
            continue

        # Bulunan house'ları analiz et (en büyük 2'si Alliance + Horde, varsa küçük 3. Neutral)
        house_infos = []
        for hid in sorted(candidate_houses):
            try:
                reg, comm, meta_j = fetch_ah_raw(token_eu, "eu", rid, hid)
                total_n = len(reg) + len(comm)
                faction = _classify_faction_from_payload(meta_j, reg, comm)
                house_infos.append({"house_id": hid, "total": total_n, "faction": faction})
                print(f"   ✅ EU R{rid} ({rtag}) House {hid}: {len(reg)} reg + {len(comm)} comm -> tahmin: {faction}")
            except Exception as e:
                print(f"   ⚠️ EU R{rid}/H{hid} okunamadı: {e}")

        # En kalabalık 2 AH'yi seç (Neutral AH küçük olduğu için otomatik elenir)
        house_infos.sort(key=lambda x: x["total"], reverse=True)
        top2 = [h for h in house_infos if h["faction"] != "NEUTRAL"][:2]
        if len(top2) == 2:
            # İkisi de aynı tahmin edildiyse veya UNKNOWN ise US kuralını uygula (küçük house_id = Alliance, büyük = Horde)
            if top2[0]["faction"] == top2[1]["faction"] or "UNKNOWN" in (top2[0]["faction"], top2[1]["faction"]):
                top2.sort(key=lambda x: x["house_id"])
                top2[0]["faction"] = "ALLIANCE"
                top2[1]["faction"] = "HORDE"
            for h in top2:
                f_code = h["faction"]
                lbl_r = "Normal" if rtag == "NORMAL" else "PvP"
                lbl_f = "Alliance" if f_code == "ALLIANCE" else "Horde"
                found.append({
                    "key": f"EU_{rtag}_{f_code}",
                    "region": "eu",
                    "ruleset_id": rid,
                    "house_id": h["house_id"],
                    "label": f"EU {lbl_r} {lbl_f}",
                })
        elif len(top2) == 1:
            h = top2[0]
            f_code = h["faction"] if h["faction"] in ("ALLIANCE", "HORDE") else "ALLIANCE"
            lbl_r = "Normal" if rtag == "NORMAL" else "PvP"
            lbl_f = "Alliance" if f_code == "ALLIANCE" else "Horde"
            found.append({
                "key": f"EU_{rtag}_{f_code}",
                "region": "eu",
                "ruleset_id": rid,
                "house_id": h["house_id"],
                "label": f"EU {lbl_r} {lbl_f}",
            })

    return found

def load_or_build_server_config(data_dir, token_eu, rediscover=False):
    cfg_path = os.path.join(data_dir, "servers_config.json")
    if os.path.exists(cfg_path) and not rediscover:
        with open(cfg_path, "r", encoding="utf-8") as f:
            servers = json.load(f)
        if len(servers) >= 8:
            return servers

    servers = list(KNOWN_US_SERVERS)
    if token_eu:
        eu_servers = discover_eu_servers(token_eu)
        servers.extend(eu_servers)

    with open(cfg_path, "w", encoding="utf-8") as f:
        json.dump(servers, f, ensure_ascii=False, indent=2)
    print(f"💾 Sunucu haritası kaydedildi ({len(servers)} sunucu): {cfg_path}")
    return servers

def summarize_live_ah(reg, comm):
    """
    Ham AH listesini item bazında özetler ve satış tahmini için kompakt durum çıkarır.
    """
    item_buckets = {}
    comm_ids = set()
    reg_active = {}        # auction_id -> [item_id, price_g, qty, time_left]
    comm_low_tiers = {}    # item_id -> [[price_g, qty], ...] (en ucuz 5 kademe)

    for a in comm:
        iid = (a.get("item") or {}).get("id")
        if not iid:
            continue
        iid = int(iid)
        qty = max(1, int(a.get("quantity") or 1))
        up = a.get("unit_price")
        if not up or up <= 0:
            continue
        pg = round(float(up) / 10000.0, 4)
        item_buckets.setdefault(iid, []).append((pg, qty))
        comm_ids.add(iid)

    for a in reg:
        iid = (a.get("item") or {}).get("id")
        if not iid:
            continue
        iid = int(iid)
        qty = max(1, int(a.get("quantity") or 1))
        bo = a.get("buyout") or 0
        up = a.get("unit_price") or 0
        copper = float(up) if up > 0 else (float(bo) / qty if bo > 0 else 0.0)
        if copper <= 0:
            continue
        pg = round(copper / 10000.0, 4)
        item_buckets.setdefault(iid, []).append((pg, qty))
        aid = a.get("id")
        if aid is not None:
            reg_active[str(aid)] = [iid, pg, qty, str(a.get("time_left") or "")]

    snapshot_items = {}  # str(iid) -> [min_g, top5_g, total_qty, is_comm]
    for iid, entries in item_buckets.items():
        entries.sort(key=lambda x: x[0])
        min_g = entries[0][0]
        total_qty = sum(q for _, q in entries)
        top5 = []
        for f, q in entries:
            need = 5 - len(top5)
            if need <= 0:
                break
            top5.extend([f] * min(q, need))
        top5_g = round(sum(top5) / len(top5), 4)
        is_c = 1 if iid in comm_ids else 0
        snapshot_items[str(iid)] = [min_g, top5_g, total_qty, is_c]

        if is_c:
            # Aynı fiyattaki kademeleri birleştirip en ucuz 5 katmanı sakla
            merged = []
            for f, q in entries:
                if merged and merged[-1][0] == f:
                    merged[-1][1] += q
                else:
                    merged.append([f, q])
                if len(merged) >= 6:
                    break
            comm_low_tiers[str(iid)] = merged[:5]

    curr_state = {"reg": reg_active, "comm": comm_low_tiers}
    return snapshot_items, curr_state

def estimate_sales(prev_state, curr_state, elapsed_sec):
    """
    Bir önceki saatle mevcut saat arasındaki farktan muhafazakâr satış tahmini çıkarır.
    - Regular auctions: LONG/VERY_LONG (veya <1.8s farkta MEDIUM) iken kaybolan ilanlar = tahmini satış.
    - Commodities: En ucuz fiyat katmanında (prev_min * 1.03 içi) azalan adet (aşırı oynak iptalleri törpüleyerek).
    """
    sold_by_item = {}
    if not prev_state or elapsed_sec <= 0 or elapsed_sec > 7200:
        return sold_by_item

    # 1) Regular auctions (kesin auction_id takibi)
    prev_reg = prev_state.get("reg") or {}
    curr_reg = curr_state.get("reg") or {}
    valid_tl = {"VERY_LONG", "LONG"}
    if elapsed_sec < 5400:
        valid_tl.add("MEDIUM")

    for aid, info in prev_reg.items():
        if aid not in curr_reg:
            iid, _pg, qty, tl = info
            if tl in valid_tl:
                k = str(iid)
                sold_by_item[k] = sold_by_item.get(k, 0) + int(qty)

    # 2) Commodities (alt fiyat bandı erime tahmini)
    prev_comm = prev_state.get("comm") or {}
    curr_comm = curr_state.get("comm") or {}
    for iid_str, p_tiers in prev_comm.items():
        if not p_tiers:
            continue
        p_min = p_tiers[0][0]
        c_tiers = curr_comm.get(iid_str) or []
        if not c_tiers:
            # Tamamen tükendiyse en ucuz katmanın tamamı (max 200 cap)
            sold_by_item[iid_str] = sold_by_item.get(iid_str, 0) + min(int(p_tiers[0][1]), 200)
            continue

        c_min = c_tiers[0][0]
        # Fiyat yükseldiyse, önceki p_min..c_min altındaki katmanlar satın alınmış demektir
        if c_min > p_min:
            eaten = sum(int(q) for f, q in p_tiers if f < c_min)
            if eaten > 0:
                sold_by_item[iid_str] = sold_by_item.get(iid_str, 0) + min(eaten, 500)
        elif c_min == p_min:
            # Aynı en ucuz fiyattaki stok azaldıysa fark kadar satış
            diff = int(p_tiers[0][1]) - int(c_tiers[0][1])
            if diff > 0:
                sold_by_item[iid_str] = sold_by_item.get(iid_str, 0) + min(diff, 500)

    return sold_by_item

def percentile_25(vals):
    if not vals:
        return None
    s = sorted(vals)
    idx = (len(s) - 1) * 0.25
    lo = int(math.floor(idx))
    hi = int(math.ceil(idx))
    if lo == hi:
        return round(s[lo], 4)
    return round(s[lo] + (s[hi] - s[lo]) * (idx - lo), 4)

def build_server_summary(history_obj, now_ts):
    """
    72 saatlik history dosyasından her item için 24s ve 72s medyan, alt çeyrek ve satış özeti üretir.
    """
    snaps = history_obj.get("snapshots") or []
    cutoff_24 = now_ts - 24 * 3600
    cutoff_72 = now_ts - ROLLING_HOURS * 3600

    snaps = [s for s in snaps if s["ts"] >= cutoff_72]
    snaps.sort(key=lambda x: x["ts"])
    if not snaps:
        return {}, 0, 0

    snaps_24 = [s for s in snaps if s["ts"] >= cutoff_24]
    latest_snap = snaps[-1]

    # Item bazlı diziler topla
    acc = {}  # iid -> {p24, p72, s24, s72, last_min, last_top5, last_qty, is_comm}
    for s in snaps:
        in_24 = s["ts"] >= cutoff_24
        is_latest = (s is latest_snap)
        items = s.get("items") or {}
        for iid_str, arr in items.items():
            # arr: [min_g, top5_g, qty, is_comm, sold_est]
            min_g, top5_g, qty, is_c = arr[0], arr[1], arr[2], arr[3]
            sold = arr[4] if len(arr) > 4 else 0
            rec = acc.get(iid_str)
            if rec is None:
                rec = {
                    "p24": [], "p72": [], "s24": 0, "s72": 0,
                    "last_min": min_g, "last_top5": top5_g, "last_qty": qty, "is_comm": is_c,
                }
                acc[iid_str] = rec
            rec["p72"].append(min_g)
            rec["s72"] += int(sold)
            if in_24:
                rec["p24"].append(min_g)
                rec["s24"] += int(sold)
            if is_latest:
                rec["last_min"] = min_g
                rec["last_top5"] = top5_g
                rec["last_qty"] = qty
                rec["is_comm"] = is_c
            else:
                # Son snapte yoksa en güncel görülen değerleri güncel tut ama last_qty=0 olsun
                rec["last_min"] = min_g
                rec["last_top5"] = top5_g
                rec["last_qty"] = 0
                rec["is_comm"] = is_c

    # Latest snap'te aktif olanların last_qty'sini kesinleştir
    latest_items = latest_snap.get("items") or {}
    compact = {}
    for iid_str, rec in acc.items():
        if iid_str in latest_items:
            l_arr = latest_items[iid_str]
            rec["last_min"], rec["last_top5"], rec["last_qty"], rec["is_comm"] = l_arr[0], l_arr[1], l_arr[2], l_arr[3]
        p24 = rec["p24"]
        p72 = rec["p72"]
        med_72 = round(statistics.median(p72), 4) if p72 else rec["last_min"]
        p25_72 = percentile_25(p72) if p72 else rec["last_min"]
        med_24 = round(statistics.median(p24), 4) if p24 else med_72
        p25_24 = percentile_25(p24) if p24 else p25_72
        compact[iid_str] = [
            rec["last_min"],
            rec["last_top5"],
            int(rec["last_qty"]),
            med_24,
            p25_24,
            med_72,
            p25_72,
            len(p24),
            len(p72),
            int(rec["s24"]),
            int(rec["s72"]),
            int(rec["is_comm"]),
        ]

    return compact, len(snaps_24), len(snaps)

def load_gz_json(path, default):
    if not os.path.exists(path):
        return default
    try:
        with gzip.open(path, "rt", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default

def save_gz_json(path, obj):
    with gzip.open(path, "wt", encoding="utf-8", compresslevel=6) as f:
        json.dump(obj, f, separators=(",", ":"), ensure_ascii=False)

def main():
    parser = argparse.ArgumentParser(description="WoW Forever 8-Server 7/24 AH Collector")
    parser.add_argument("--data-dir", default="data", help="Veri klasörü")
    parser.add_argument("--rediscover-eu", action="store_true", help="EU house_id'lerini yeniden tara")
    args = parser.parse_args()

    if not CLIENT_ID or not CLIENT_SECRET:
        print("❌ HATA: BNET_CLIENT_ID ve BNET_CLIENT_SECRET ortam değişkenleri tanımlı değil!")
        sys.exit(1)

    os.makedirs(args.data_dir, exist_ok=True)
    t0 = time.time()
    now_ts = int(time.time())
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"🚀 WoW Forever 8-Sunucu AH Toplayıcı Başladı ({now_iso})")

    tokens = {}
    for region in ("us", "eu"):
        try:
            tokens[region] = get_token(region, CLIENT_ID, CLIENT_SECRET)
            print(f"   🔑 {region.upper()} Battle.net token alındı.")
        except Exception as e:
            print(f"   ⚠️ {region.upper()} token alınamadı: {e}")

    servers = load_or_build_server_config(args.data_dir, tokens.get("eu"), rediscover=args.rediscover_eu)

    def _fetch_one(srv):
        reg_code = srv["region"]
        tok = tokens.get(reg_code)
        if not tok:
            return srv, None, f"{reg_code.upper()} token yok"
        try:
            reg, comm, _ = fetch_ah_raw(tok, reg_code, srv["ruleset_id"], srv["house_id"])
            snap_items, curr_state = summarize_live_ah(reg, comm)
            return srv, (len(reg), len(comm), snap_items, curr_state), None
        except Exception as e:
            return srv, None, str(e)

    results = {}
    with ThreadPoolExecutor(max_workers=min(DOWNLOAD_WORKERS, max(1, len(servers)))) as ex:
        futs = [ex.submit(_fetch_one, s) for s in servers]
        for fut in as_completed(futs):
            srv, payload, err = fut.result()
            results[srv["key"]] = (srv, payload, err)

    summary_out = {
        "updated_utc": now_iso,
        "updated_ts": now_ts,
        "fields": SUMMARY_FIELDS,
        "servers": {},
        "global_med_72h": {},
    }

    global_med_collector = {}  # iid_str -> [med_72h_server1, ...]
    ok_count = 0

    for srv in servers:
        skey = srv["key"]
        _, payload, err = results[skey]
        hist_path = os.path.join(args.data_dir, f"history_{skey.lower()}.json.gz")
        state_path = os.path.join(args.data_dir, f"prev_state_{skey.lower()}.json.gz")

        hist = load_gz_json(hist_path, {"server": srv, "snapshots": []})
        prev_state_wrap = load_gz_json(state_path, None)

        if payload is not None:
            reg_n, comm_n, snap_items, curr_state = payload
            prev_ts = (prev_state_wrap or {}).get("ts", 0)
            elapsed = now_ts - prev_ts if prev_ts else 0
            sold_map = estimate_sales((prev_state_wrap or {}).get("state"), curr_state, elapsed)

            # Snap içine sold_est ekle
            enriched_items = {}
            for iid_str, arr in snap_items.items():
                enriched_items[iid_str] = [arr[0], arr[1], arr[2], arr[3], int(sold_map.get(iid_str, 0))]

            snaps = hist.get("snapshots") or []
            # Aynı 30 dk içinde üst üste manuel tetiklendiyse son kaydı güncelle, yoksa yeni ekle
            if snaps and (now_ts - snaps[-1]["ts"]) < MIN_SNAPSHOT_GAP_SEC:
                snaps[-1] = {"ts": now_ts, "items": enriched_items}
            else:
                snaps.append({"ts": now_ts, "items": enriched_items})

            cutoff_72 = now_ts - ROLLING_HOURS * 3600
            snaps = [s for s in snaps if s["ts"] >= cutoff_72]
            hist["server"] = srv
            hist["snapshots"] = snaps

            save_gz_json(hist_path, hist)
            save_gz_json(state_path, {"ts": now_ts, "state": curr_state})
            ok_count += 1
            tot_sold = sum(sold_map.values())
            print(f"   ✅ {srv['label']:<20} | {reg_n:>5} reg + {comm_n:>5} comm | {len(snap_items):>4} eşya | Tahmini son 1s satış: {tot_sold} | 72s kayıt: {len(snaps)}")
        else:
            print(f"   ⚠️ {srv['label']:<20} | İndirilemedi ({err}) -> Mevcut geçmiş korundu")

        # Özeti oluştur
        compact_items, n24, n72 = build_server_summary(hist, now_ts)
        summary_out["servers"][skey] = {
            "meta": srv,
            "samples_24h": n24,
            "samples_72h": n72,
            "item_count": len(compact_items),
            "items": compact_items,
        }
        for iid_str, vals in compact_items.items():
            med72 = vals[5]
            if med72 and med72 > 0:
                global_med_collector.setdefault(iid_str, []).append(med72)

    # 8-sunucu çapraz medyan (yerel reset/tuzak yakalamak için)
    for iid_str, mlist in global_med_collector.items():
        if len(mlist) >= 2:
            summary_out["global_med_72h"][iid_str] = round(statistics.median(mlist), 4)

    summary_path = os.path.join(args.data_dir, "summary_8servers.json.gz")
    save_gz_json(summary_path, summary_out)
    size_kb = os.path.getsize(summary_path) / 1024.0
    print(f"\n📦 Özet yazıldı: {summary_path} ({size_kb:.1f} KB) | Başarılı sunucu: {ok_count}/{len(servers)} | Süre: {round(time.time() - t0, 1)} sn")

    if ok_count == 0:
        sys.exit(1)

if __name__ == "__main__":
    main()
