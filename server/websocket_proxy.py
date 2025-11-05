# websocket_proxy.py  — AWS IoT MQTT → Local WebSocket (TexEye, baked defaults, thread-safe for Py 3.13)
import asyncio, json, ssl, argparse, re, time, csv, os, threading
import websockets
import paho.mqtt.client as mqtt

# ======= BAKED DEFAULTS (edit these if you move files/endpoint) =======
DEFAULTS = {
    "endpoint": "a5gi772p48vam-ats.iot.us-east-1.amazonaws.com",
    "port": 8883,
    "topics": [
        "factory/textiles/looms/+/telemetry",
        "factory/textiles/looms/+/events/#",
    ],
    "cert": r"C:\Users\Maggi\Desktop\website\certificates\4842944220dc4459e530bcb99e42eefe128074e536064699158c534e23734c4e-certificate.pem.crt",
    "key":  r"C:\Users\Maggi\Desktop\website\certificates\4842944220dc4459e530bcb99e42eefe128074e536064699158c534e23734c4e-private.pem.key",
    "ca":   r"C:\Users\Maggi\Desktop\website\certificates\AmazonRootCA1.pem",
    "ws_host": "0.0.0.0",
    "ws_port": 8765,
    "site_lookup": "",
    "client_id": "texeye-proxy",
    "quiet": False,
}
# =====================================================================

CLIENTS = set()
PENDING = []                 # messages queued before WS is up
GLOBAL_LOOP: asyncio.AbstractEventLoop | None = None  # set in main()

RX_TELEM = re.compile(r"/looms/(?P<dev>[^/]+)/telemetry$")
RX_EVENT = re.compile(r"/looms/(?P<dev>[^/]+)/events/(?P<scen>[^/]+)$")
FIVE_SCENARIOS = {"defect_detection","firmware_stall","rca","supply_shortage","production_quality"}

def parse_args():
    ap = argparse.ArgumentParser(description="AWS IoT MQTT → Local WebSocket proxy (TexEye)", add_help=True)
    ap.add_argument("--endpoint", default=DEFAULTS["endpoint"])
    ap.add_argument("--port", type=int, default=DEFAULTS["port"])
    ap.add_argument("--topics", nargs="+", default=DEFAULTS["topics"])
    ap.add_argument("--client-id", default=DEFAULTS["client_id"])
    ap.add_argument("--cert", default=DEFAULTS["cert"])
    ap.add_argument("--key",  default=DEFAULTS["key"])
    ap.add_argument("--ca",   default=DEFAULTS["ca"])
    ap.add_argument("--ws-host", default=DEFAULTS["ws_host"])
    ap.add_argument("--ws-port", type=int, default=DEFAULTS["ws_port"])
    ap.add_argument("--site-lookup", default=DEFAULTS["site_lookup"])
    ap.add_argument("--quiet", action="store_true", default=DEFAULTS["quiet"])
    return ap.parse_args()

def load_site_lookup(path):
    if not path: return {}
    try:
        with open(path, newline="", encoding="utf-8") as f:
            rdr = csv.DictReader(f)
            out={}
            for r in rdr:
                did = (r.get("device_id") or r.get("deviceId") or "").strip()
                if not did: continue
                out[did] = {
                    "site_city": (r.get("site_city") or "").strip(),
                    "site_factory": (r.get("site_factory") or "").strip()
                }
            return out
    except Exception as e:
        print("[SITE] Failed to load lookup:", e)
        return {}

# ---------- websocket ----------
async def ws_handler(ws):
    CLIENTS.add(ws)
    try:
        # on first client, flush any pending messages
        while PENDING:
            data = PENDING.pop(0)
            try:    await ws.send(data)
            except: break
        async for _ in ws:
            pass
    finally:
        CLIENTS.discard(ws)

def _schedule_coro(coro):
    """Schedule coroutine on the main loop from any thread."""
    if GLOBAL_LOOP and GLOBAL_LOOP.is_running():
        asyncio.run_coroutine_threadsafe(coro, GLOBAL_LOOP)
    else:
        # Loop not ready yet — buffer; will be flushed on first WS client
        try:
            data = coro.cr_frame.f_locals.get('data')  # best-effort extract
        except Exception:
            data = None
        if data is not None:
            PENDING.append(data)

def broadcast(obj, quiet=False):
    """Thread-safe: may be called from MQTT callback thread."""
    data = json.dumps(obj, ensure_ascii=False)
    if not quiet:
        print("[WS→N]", data[:160] + ("..." if len(data) > 160 else ""))
    if CLIENTS:
        _schedule_coro(_bcast(data))
    else:
        PENDING.append(data)

async def _bcast(data: str):
    dead = []
    for ws in list(CLIENTS):
        try:
            await ws.send(data)
        except:
            dead.append(ws)
    for ws in dead:
        try: await ws.close()
        except: pass
        CLIENTS.discard(ws)

# ---------- mqtt ----------
def infer_from_topic(topic: str):
    m = RX_TELEM.search(topic)
    if m: return m.group("dev"), None, True
    m = RX_EVENT.search(topic)
    if m: return m.group("dev"), m.group("scen"), False
    return None, None, None

def build_mqtt(args, site_map, quiet=False):
    c = mqtt.Client(client_id=args.client_id, protocol=mqtt.MQTTv311)
    c.tls_set(ca_certs=args.ca, certfile=args.cert, keyfile=args.key,
              cert_reqs=ssl.CERT_REQUIRED, tls_version=ssl.PROTOCOL_TLS_CLIENT)
    c.tls_insecure_set(False)

    def on_disconnect(client, ud, rc):
        if rc != 0:
            print("[MQTT] Unexpected disconnect rc=", rc, "→ reconnecting...")
            delay = 1
            while True:
                try:
                    time.sleep(delay)
                    client.reconnect()
                    print("[MQTT] Reconnected")
                    break
                except Exception as e:
                    delay = min(delay * 2, 30)
                    print(f"[MQTT] Reconnect failed: {e} · retry in {delay}s")

    def on_connect(client, ud, flags, rc):
        print("MQTT connected rc=", rc)
        for t in args.topics:
            client.subscribe(t, qos=1)
            print("Subscribed:", t)

    def on_message(client, ud, msg):
        try:
            payload = json.loads(msg.payload.decode("utf-8", "ignore"))
        except Exception:
            payload = {"raw": msg.payload.decode("utf-8", "ignore")}
        dev, scen, _ = infer_from_topic(msg.topic)
        if dev and not payload.get("device_id"): payload["device_id"] = dev
        if dev and not payload.get("deviceId"):  payload["deviceId"]  = dev
        if scen and not payload.get("scenario"): payload["scenario"]   = scen
        if "scenario" in payload:
            s = str(payload["scenario"]).strip().lower()
            if s in FIVE_SCENARIOS: payload["scenario"] = s
        if dev and dev in site_map:
            for k,v in site_map[dev].items():
                if not payload.get(k): payload[k] = v
        payload["_topic"] = msg.topic
        broadcast(payload, quiet=quiet)

    c.on_connect = on_connect
    c.on_message = on_message
    c.on_disconnect = on_disconnect
    c.connect(args.endpoint, args.port)
    c.loop_start()
    return c

# ---------- main ----------
async def main():
    global GLOBAL_LOOP
    args = parse_args()

    # Basic path checks
    for k in ("cert","key","ca"):
        path = getattr(args, k)
        if not os.path.exists(path):
            print(f"[WARN] File not found for --{k}: {path}")

    site_map = load_site_lookup(args.site_lookup)
    if site_map: print(f"[SITE] Loaded {len(site_map)} device → site mappings")

    print("[CFG] Endpoint:", args.endpoint)
    print("[CFG] Topics:", ", ".join(args.topics))
    print(f"[WS]  Host: {args.ws_host}  Port: {args.ws_port}")

    # Capture the running loop for thread-safe scheduling from MQTT thread
    GLOBAL_LOOP = asyncio.get_running_loop()

    client = build_mqtt(args, site_map, quiet=args.quiet)

    async with websockets.serve(ws_handler, args.ws_host, args.ws_port,
                                ping_interval=20, ping_timeout=20):
        print(f"[WS] listening ws://{args.ws_host}:{args.ws_port}")
        try:
            while True:
                await asyncio.sleep(3600)
        except KeyboardInterrupt:
            pass
        finally:
            client.loop_stop(); client.disconnect()

if __name__ == "__main__":
    asyncio.run(main())