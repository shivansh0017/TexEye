# === MULTI-LOOM PUBLISHER · All Scenarios (topic-safe, 5-scenarios) ===
import csv, json, time, ssl, sys, signal, re
from io import StringIO
from pathlib import Path
import paho.mqtt.client as mqtt

print("\n=== MULTI-LOOM PUBLISHER · All Scenarios (topic-safe) ===\n")

# ---------- CONFIG ----------
IOT_ENDPOINT = "a5gi772p48vam-ats.iot.us-east-1.amazonaws.com"
IOT_PORT     = 8883

CA_PATH   = r"C:\Users\Maggi\Desktop\website\certificates\AmazonRootCA1.pem"
CERT_PATH = r"C:\Users\Maggi\Desktop\website\certificates\4842944220dc4459e530bcb99e42eefe128074e536064699158c534e23734c4e-certificate.pem.crt"
KEY_PATH  = r"C:\Users\Maggi\Desktop\website\certificates\4842944220dc4459e530bcb99e42eefe128074e536064699158c534e23734c4e-private.pem.key"

# Accept a directory *or* a single CSV file
CSV_INPUT = Path(r"C:\Users\Maggi\Desktop\website\data\texeye_scenarios_unified_IST.csv")


PUBLISH_EVERY_SECONDS = 1.5
MQTT_CLIENT_ID = "texeye-all-scenarios"
BASE_TELEM_TOPIC = "factory/textiles/looms/{deviceId}/telemetry"
BASE_EVENT_TOPIC = "factory/textiles/looms/{deviceId}/events/{scenario}"
# ----------------------------

# Standardize to THESE 5 only
SCEN_NAMES = {
    "scenario1": "defect_detection",
    "defect":    "defect_detection",
    "scenario2": "firmware_stall",
    "stall":     "firmware_stall",
    "scenario3": "rca",
    "rca":       "rca",
    "scenario4": "supply_shortage",
    "supply":    "supply_shortage",
    "scenario5": "production_quality",
    "quality":   "production_quality",
}

# --- Helpers -------------------------------------------------
TOKEN_RX = re.compile(r"[^A-Za-z0-9._-]+")

def safe_token(x: str, fallback: str = "unk"):
    """Make a token safe for MQTT topic segments."""
    if not x:
        return fallback
    x = str(x).strip()
    x = x.replace("+", "").replace("#", "").replace("/", " ")
    x = TOKEN_RX.sub("_", x)
    x = x.strip("._-")
    return x or fallback

def clean_text(s):
    return s.replace("\ufeff", "").strip() if isinstance(s, str) else s

def to_float(x, default=None):
    try:
        return float(clean_text(x))
    except:
        return default

def to_int(x, default=None):
    try:
        return int(float(clean_text(x)))
    except:
        return default

def sniff_reader(text: str):
    try:
        dialect = csv.Sniffer().sniff(text, delimiters=[",","\t",";","|"])
        delim = dialect.delimiter
    except Exception:
        delim = ","
    return csv.DictReader(StringIO(text), delimiter=delim)

def infer_scenario_from_name(name: str) -> str:
    s = name.lower()
    for k,v in SCEN_NAMES.items():
        if k in s:
            return v
    return "defect_detection"

# ---- Normalization to unified keys ----
def normalize_row(r, scen_hint: str):
    # device / time (support multiple spellings)
    device = clean_text(
        r.get("device_id") or r.get("deviceId") or r.get("loom_id") or r.get("loom") or ""
    )
    if device and device.lower().startswith("loom_"):
        device = "Loom" + device.split("_",1)[1]
    if device and device.lower().startswith("loom"):
        device = "Loom" + ''.join(ch for ch in device if ch.isdigit())
    ts = clean_text(r.get("timestamp") or r.get("time") or r.get("date_time") or "")

    # Ambient + health (map many aliases → unified)
    telem = {
        "timestamp": ts,
        "device_id": device,
        "deviceId": device,  # keep both for compatibility
        "temp_C":            to_float(r.get("temp_C") or r.get("temperature_C") or r.get("temp_self_env_C") or r.get("temperature_°C")),
        "temperature_mcu_C": to_float(r.get("temperature_mcu_C") or r.get("temp_self_mcu_C")),
        "humidity_pct":      to_float(r.get("humidity_pct") or r.get("rh") or r.get("humidity")),
        "dust_ug_m3":        to_float(r.get("dust_ug_m3") or r.get("pm25") or r.get("dust")),
        "voc_ppb":           to_float(r.get("voc_ppb") or r.get("voc")),
        "ehu_score":         to_int(r.get("ehu_score") or r.get("ehu") or r.get("ehi")),
        "cpu_load_pct":      to_int(r.get("cpu_load_pct") or r.get("frame_drop_rate_%")),
        "cam_status":        clean_text(r.get("cam_status") or r.get("camera_status") or "OK"),
        "sensor_health":     clean_text(r.get("sensor_health") or "OK"),
        "comm_status":       clean_text(r.get("comm_status") or "Stable"),
        "power_voltage_V":   to_float(r.get("power_voltage_V") or r.get("voltage_V") or r.get("vcc")),
        "status":            clean_text(r.get("status") or r.get("self_status") or r.get("system_status") or "Healthy"),
        "phase":             clean_text(r.get("phase") or "NORMAL"),
        # optional networking
        "packet_loss_pct":   to_float(r.get("packet_loss_pct")),
        "reconnect_attempts":to_int(r.get("reconnect_attempts")),
        "restart_count":     to_int(r.get("restart_count")),
    }

    # Scenario detection + event envelope
    scen = clean_text(r.get("scenario")) or scen_hint
    scen = SCEN_NAMES.get(scen, scen)  # remap aliases
    event = {"timestamp": ts, "device_id": device, "deviceId": device, "scenario": scen}

    if scen == "defect_detection":
        event.update({
            "defect_detected": clean_text(r.get("defect_detected") or r.get("detected") or r.get("alert") in ("DEFECT","Yes","yes")) in (True, "True", "yes", "Yes"),
            "defect_type": clean_text(r.get("defect_type") or r.get("defect")),
            "defect_severity": clean_text(r.get("defect_severity") or r.get("severity")),
            "defect_confidence_pct": to_float(r.get("defect_confidence_pct") or r.get("confidence_%")),
            "meters_since_last_defect": to_float(r.get("meters_since_last_defect")),
        })
    elif scen == "firmware_stall":
        event.update({
            "alert": clean_text(r.get("alert") or "STALL_PRE"),
            "stall_stage": clean_text(r.get("phase") or r.get("stage")),
            "notes": clean_text(r.get("remark") or r.get("notes")),
        })
    elif scen == "rca":
        event.update({
            "incident_id": clean_text(r.get("incident_id")),
            "root_cause_category": clean_text(r.get("root_cause_category") or r.get("rca_key")),
            "root_cause": clean_text(r.get("root_cause") or r.get("rca_value")),
            "action_taken": clean_text(r.get("action_taken")),
            "action_owner": clean_text(r.get("action_owner")),
            "verification_due": clean_text(r.get("verification_due")),
            "time_to_resolve_min": to_int(r.get("time_to_resolve_min")),
            "downtime_min": to_int(r.get("downtime_min")),
            "scrap_meters": to_float(r.get("scrap_meters")),
        })
    elif scen == "supply_shortage":
        event.update({
            "consumable_type": clean_text(r.get("consumable_type") or r.get("item") or r.get("consumable")),
            "yarn_level_pct": to_int(r.get("yarn_level_pct") or r.get("stock_pct")),
            "reorder_point_pct": to_int(r.get("reorder_point_pct")),
            "eta_empty_min": to_int(r.get("eta_empty_min") or r.get("eta_minutes") or (60*to_int(r.get("eta_hours")) if r.get("eta_hours") else None)),
            "risk": clean_text(r.get("risk") or r.get("severity")),
            "alert": "SUPPLY_LOW" if (to_int(r.get("yarn_level_pct") or r.get("stock_pct"), 100) <= to_int(r.get("reorder_point_pct"), 30)) else "None",
        })
    elif scen == "production_quality":
        event.update({
            "meters_woven": to_float(r.get("meters_woven") or r.get("meters_today")),
            "first_quality_pct": to_float(r.get("first_quality_pct") or r.get("ok_rate_pct")),
            "defects_per_1000m": to_float(r.get("defects_per_1000m") or r.get("defects_per_km")),
            "cost_of_quality_inr": to_float(r.get("cost_of_quality_inr")),
            "shift_id": clean_text(r.get("shift_id")),
            "batch_id": clean_text(r.get("batch_id")),
        })

    # let site mapping pass through if present
    for k in ("site_city","site_factory"):
        if r.get(k): event[k] = clean_text(r.get(k))

    return telem, event, scen, device, ts

def load_all_rows(path_like: Path):
    p = Path(path_like)
    if p.is_file():
        files = [p]
    elif p.is_dir():
        files = sorted(p.glob("*.csv"))
    else:
        print(f"[ERROR] Path not found: {p}")
        sys.exit(1)

    if not files:
        print(f"[ERROR] No CSVs found in folder: {p}")
        sys.exit(1)

    combined = []
    for f in files:
        scen_hint = infer_scenario_from_name(f.name)
        raw_lines = []
        for line in f.read_text(encoding="utf-8").splitlines(True):
            t = line.strip()
            if not t or t in ("{","}"): 
                continue
            raw_lines.append(line)
        if not raw_lines:
            continue
        reader = sniff_reader("".join(raw_lines))
        if not reader.fieldnames:
            continue
        for r in reader:
            telem, event, scen, device, ts = normalize_row(r, scen_hint)
            if not device or not ts:
                continue
            combined.append((telem, event, scen))

    if not combined:
        print("[ERROR] Parsed 0 usable rows. Check headers/columns in your CSV.")
        sys.exit(1)

    print(f"[CSV] Loaded {len(combined)} rows from {len(files)} file(s).")
    return combined


# graceful stop
_stop=False
def _handle_sigint(sig,frame):
    global _stop; _stop=True
    print("\n[SYS] Ctrl+C received, finishing…")
signal.signal(signal.SIGINT,_handle_sigint)

def main():
    client = mqtt.Client(client_id=MQTT_CLIENT_ID, protocol=mqtt.MQTTv5)
    client.tls_set(ca_certs=str(CA_PATH), certfile=str(CERT_PATH), keyfile=str(KEY_PATH),
                   cert_reqs=ssl.CERT_REQUIRED, tls_version=ssl.PROTOCOL_TLS_CLIENT)

    print(f"[MQTT] Connecting {IOT_ENDPOINT}:{IOT_PORT}")
    client.connect(IOT_ENDPOINT, IOT_PORT)
    client.loop_start()

    rows = load_all_rows(CSV_INPUT)
    try:
        for telem, event, scen in rows:
            if _stop: break

            # sanitize topic tokens
            did_safe  = safe_token(telem.get("device_id") or telem.get("deviceId"), "Loom")
            scen_safe = safe_token(scen or "defect_detection", "defect_detection")

            # unify keys in payload as well
            telem["device_id"] = telem.get("device_id") or did_safe
            telem["deviceId"]  = telem.get("deviceId")  or did_safe
            event["device_id"] = event.get("device_id") or did_safe
            event["deviceId"]  = event.get("deviceId")  or did_safe
            event["scenario"]  = scen_safe

            # 1) Telemetry
            t_topic = BASE_TELEM_TOPIC.format(deviceId=did_safe)
            try:
                client.publish(t_topic, json.dumps(telem, ensure_ascii=False), qos=1).wait_for_publish()
                print(f"[PUB] telem → {t_topic} :: {telem.get('timestamp','')}")
            except Exception as e:
                print(f"[WARN] Telemetry publish failed for topic='{t_topic}': {e}")

            # 2) Scenario event
            e_topic = BASE_EVENT_TOPIC.format(deviceId=did_safe, scenario=scen_safe)
            try:
                client.publish(e_topic, json.dumps(event, ensure_ascii=False), qos=1).wait_for_publish()
                print(f"[PUB] event:{scen_safe} → {e_topic}")
            except Exception as e:
                print(f"[WARN] Event publish failed for topic='{e_topic}': {e}")

            time.sleep(PUBLISH_EVERY_SECONDS)
    finally:
        client.loop_stop(); client.disconnect()
        print("[MQTT] Disconnected.")

if __name__=="__main__":
    main()