import datetime
import json
import logging
import os
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

import requests
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("tb-device-report")

WIB = datetime.timezone(datetime.timedelta(hours=7))

STATUS_KEYS = {"statusAP", "statusGW", "statusStarlink", "statusRepeater"}

DEFAULT_KEY_RULES: List[Tuple[str, str]] = [
    ("2500-PIT-", "PressureValue"),
    ("YKGW-AP", "statusAP"),
    ("YKGW-GATEWAY", "statusGW"),
    ("STARLINK", "statusStarlink"),
    ("YKGW-REPEATER", "statusRepeater"),
    ("GX", "BatteryVoltage"),
]

ALLOWED_KEYS = {key for _, key in DEFAULT_KEY_RULES}


@dataclass
class Config:
    tb_url: str
    tb_user: str
    tb_pass: str
    profile_ids: List[str]
    key_overrides: Dict[str, str]
    status_value_triggers_down: bool
    offline_threshold_seconds: int
    poll_interval: int
    check_interval: int
    max_workers: int
    state_file: str
    site_cache_ttl_seconds: int

    telegram_bot_token: str
    telegram_chat_id: str

    wa_api_url: str
    wa_api_key: str
    wa_sender: str
    wa_recipient: str

    @classmethod
    def from_env(cls) -> "Config":
        profiles: List[str] = []
        for env_key in ("DEVICE_PROFILE_1", "DEVICE_PROFILE_2"):
            v = os.getenv(env_key, "").strip()
            if v and v not in profiles:
                profiles.append(v)

        for key, val in sorted(os.environ.items()):
            if key.startswith("DEVICE_PROFILE_") and key not in ("DEVICE_PROFILE_1", "DEVICE_PROFILE_2"):
                v = val.strip()
                if v and v not in profiles:
                    profiles.append(v)

        if not profiles:
            raise ValueError("DEVICE_PROFILE_1 / DEVICE_PROFILE_2 belum diisi di .env")

        raw_overrides = os.getenv("DEVICE_KEY_OVERRIDES_JSON", "").strip()
        key_overrides: Dict[str, str] = {}
        if raw_overrides:
            parsed = json.loads(raw_overrides)
            if isinstance(parsed, dict):
                key_overrides = {str(k).strip(): str(v).strip() for k, v in parsed.items() if str(v).strip()}

        threshold = int(
            os.getenv(
                "OFFLINE_THRESHOLD_SECONDS",
                os.getenv("COOLDOWN_SECONDS", os.getenv("REPORT_INTERVAL_SECONDS", "600")),
            )
        )
        check_interval = int(
            os.getenv(
                "CHECK_INTERVAL_SECONDS",
                os.getenv("POLL_INTERVAL_SECONDS", "30"),
            )
        )
        status_triggers = os.getenv("STATUS_VALUE_TRIGGERS_DOWN", "true").strip().lower() in (
            "1",
            "true",
            "yes",
            "on",
        )

        return cls(
            tb_url=os.environ["TB_URL"].strip().rstrip("/"),
            tb_user=os.environ["TB_USER"].strip(),
            tb_pass=os.environ["TB_PASS"],
            profile_ids=profiles,
            key_overrides=key_overrides,
            status_value_triggers_down=status_triggers,
            offline_threshold_seconds=threshold,
            poll_interval=int(os.getenv("POLL_INTERVAL_SECONDS", "3")),
            check_interval=max(1, check_interval),
            max_workers=int(os.getenv("MAX_WORKERS", "10")),
            state_file=os.getenv("STATE_FILE", "device_last_telemetry.json").strip(),
            site_cache_ttl_seconds=int(os.getenv("SITE_CACHE_TTL_SECONDS", "900")),
            telegram_bot_token=os.getenv("TELEGRAM_BOT_TOKEN", "").strip(),
            telegram_chat_id=os.getenv("TELEGRAM_CHAT_ID", "").strip(),
            wa_api_url=os.getenv("WA_API_URL", "").strip(),
            wa_api_key=os.getenv("WA_API_KEY", "").strip(),
            wa_sender=os.getenv("WA_SENDER", "").strip(),
            wa_recipient=os.getenv("WA_RECIPIENT", "").strip(),
        )


def resolve_telemetry_key(device_id: str, device_name: str, cfg: Config) -> Optional[str]:
    if device_id in cfg.key_overrides and cfg.key_overrides[device_id] in ALLOWED_KEYS:
        return cfg.key_overrides[device_id]
    if device_name in cfg.key_overrides and cfg.key_overrides[device_name] in ALLOWED_KEYS:
        return cfg.key_overrides[device_name]

    upper_name = device_name.upper()
    for prefix, key in DEFAULT_KEY_RULES:
        if upper_name.startswith(prefix.upper()):
            return key
    return None


class ThingsBoardClient:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.session = requests.Session()
        self.token: Optional[str] = None
        self.token_acquired_at: float = 0.0
        self.token_ttl: float = 7200.0

    def login(self) -> None:
        url = f"{self.cfg.tb_url}/api/auth/login"
        resp = self.session.post(
            url,
            json={"username": self.cfg.tb_user, "password": self.cfg.tb_pass},
            timeout=15,
        )
        resp.raise_for_status()
        self.token = resp.json()["token"]
        self.token_acquired_at = time.monotonic()
        logger.info("Authenticated with ThingsBoard successfully.")

    def _headers(self) -> Dict[str, str]:
        if not self.token or (time.monotonic() - self.token_acquired_at) >= self.token_ttl:
            self.login()
        return {
            "Authorization": f"Bearer {self.token}",
            "Accept": "application/json",
        }

    def _request_with_reauth(self, method: str, path: str, **kwargs: Any) -> requests.Response:
        url = f"{self.cfg.tb_url}{path}"
        resp = self.session.request(method, url, headers=self._headers(), timeout=20, **kwargs)
        if resp.status_code in (401, 403):
            logger.warning("Token expired/rejected (%s), logging in again...", resp.status_code)
            self.login()
            resp = self.session.request(method, url, headers=self._headers(), timeout=20, **kwargs)
        resp.raise_for_status()
        return resp

    def get_devices_by_profile(self, profile_id: str) -> List[Dict[str, str]]:
        allowed_profiles = set(self.cfg.profile_ids)
        devices: List[Dict[str, str]] = []
        page = 0
        page_size = 100
        use_device_infos = True

        while True:
            params = {
                "pageSize": page_size,
                "page": page,
                "deviceProfileId": profile_id,
                "sortProperty": "name",
                "sortOrder": "ASC",
            }
            path = "/api/tenant/deviceInfos" if use_device_infos else "/api/tenant/devices"
            try:
                resp = self._request_with_reauth("GET", path, params=params)
            except requests.HTTPError as exc:
                if use_device_infos and exc.response is not None and exc.response.status_code in (400, 404):
                    use_device_infos = False
                    continue
                raise

            payload = resp.json()
            data = payload.get("data", [])
            for item in data:
                item_profile_id = (item.get("deviceProfileId") or {}).get("id")
                if item_profile_id and item_profile_id != profile_id:
                    continue
                if item_profile_id and item_profile_id not in allowed_profiles:
                    continue

                dev_id = (item.get("id") or {}).get("id")
                name = item.get("name") or dev_id
                if dev_id:
                    devices.append({"id": dev_id, "name": str(name), "profile_id": profile_id})

            if not payload.get("hasNext"):
                break
            page += 1

        return devices

    def get_site_name(self, device_id: str) -> str:
        params = {"keys": "siteName"}
        items: Any = []
        try:
            resp = self._request_with_reauth(
                "GET",
                f"/api/plugins/telemetry/DEVICE/{device_id}/values/attributes/SERVER_SCOPE",
                params=params,
            )
            items = resp.json()
        except requests.HTTPError:
            try:
                resp = self._request_with_reauth(
                    "GET",
                    f"/api/plugins/telemetry/DEVICE/{device_id}/values/attributes",
                    params=params,
                )
                items = resp.json()
            except requests.HTTPError:
                return "-"

        if isinstance(items, list):
            for row in items:
                if row.get("key") == "siteName":
                    val = row.get("value")
                    if val is not None and str(val).strip():
                        return str(val).strip()
        return "-"

    def get_latest_telemetry(self, device_id: str, key: str) -> Tuple[Optional[int], Optional[str]]:
        params = {"keys": key, "limit": 1}
        resp = self._request_with_reauth(
            "GET",
            f"/api/plugins/telemetry/DEVICE/{device_id}/values/timeseries",
            params=params,
        )
        data = resp.json()
        points = data.get(key) or []
        if not points:
            return None, None

        latest = points[0]
        ts = latest.get("ts")
        val = latest.get("value")
        if ts is None or val is None or str(val).strip() == "":
            return None, None
        return int(ts), str(val).strip()


def format_down_time_wib(ts_ms: int) -> str:
    dt = datetime.datetime.fromtimestamp(ts_ms / 1000.0, tz=WIB)
    return dt.strftime("%a %b %d %Y %H:%M:%S WIB")


def format_iso_wib(dt: datetime.datetime) -> str:
    return dt.astimezone(WIB).strftime("%Y-%m-%d %H:%M:%S WIB")


def build_groups_index(devices_state: Dict[str, Dict[str, Any]]) -> Dict[str, List[str]]:
    groups: Dict[str, List[str]] = {}
    for dev_id, entry in devices_state.items():
        key = entry.get("key_used")
        if key not in ALLOWED_KEYS:
            continue
        groups.setdefault(key, []).append(dev_id)
    for key in groups:
        groups[key].sort(key=lambda did: (devices_state[did].get("name") or did).lower())
    return dict(sorted(groups.items()))


def load_state(state_file: str) -> Dict[str, Dict[str, Any]]:
    if not os.path.exists(state_file):
        return {}
    try:
        with open(state_file, "r", encoding="utf-8") as f:
            raw = json.load(f)
        if isinstance(raw, dict):
            devices = raw.get("devices", raw)
            if isinstance(devices, dict):
                return devices
    except Exception as exc:
        logger.warning("Failed to load state file %s: %s", state_file, exc)
    return {}


def save_state_atomic(state_file: str, devices_state: Dict[str, Dict[str, Any]]) -> None:
    folder = os.path.dirname(os.path.abspath(state_file))
    os.makedirs(folder, exist_ok=True)
    payload = {
        "updated_at_wib": format_iso_wib(datetime.datetime.now(WIB)),
        "groups": build_groups_index(devices_state),
        "devices": devices_state,
    }
    fd, tmp_path = tempfile.mkstemp(prefix=".tb_state_", suffix=".json", dir=folder)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2, ensure_ascii=False)
        os.replace(tmp_path, state_file)
    finally:
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass


def build_down_message(
    name: str,
    site_name: str,
    key_used: str,
    last_val: Optional[str],
    last_ts_ms: Optional[int],
    threshold_sec: int,
    reason: str,
) -> str:
    minutes = max(1, threshold_sec // 60)
    down_at = format_down_time_wib(last_ts_ms) if last_ts_ms is not None else "Belum pernah ada data"
    val_line = f"Value ({key_used}): {last_val}\n" if last_val is not None else ""
    detail = (
        f"Status telemetri {key_used} bernilai {last_val}."
        if reason == "STATUS_OFFLINE"
        else f"Data {key_used} tidak update lebih dari {minutes} menit."
    )
    return (
        "🚨 YOKOGAWA DEVICE DOWN 🚨 \n\n"
        f"Device: {name}\n"
        "Alarm: DEVICE OFFLINE\n"
        f"{val_line}"
        f"Down At: {down_at}\n\n"
        f"{detail}"
    )


def build_up_message(name: str, site_name: str, key_used: str, last_val: Optional[str], back_at_dt: datetime.datetime) -> str:
    val_line = f"Value ({key_used}): {last_val}\n" if last_val is not None else ""
    return (
        "✅ YOKOGAWA DEVICE UP ✅\n\n"
        f"Device: {name}\n"
        "Status: UP\n"
        f"{val_line}"
        f"Back At: {format_iso_wib(back_at_dt)}"
    )


def normalize_phone(phone: str) -> str:
    digits = "".join(ch for ch in phone if ch.isdigit())
    if digits.startswith("0"):
        return "62" + digits[1:]
    return digits


def send_telegram(cfg: Config, text: str) -> None:
    if not cfg.telegram_bot_token or not cfg.telegram_chat_id:
        return
    url = f"https://api.telegram.org/bot{cfg.telegram_bot_token}/sendMessage"
    for i in range(0, len(text), 4000):
        chunk = text[i : i + 4000]
        resp = requests.post(
            url,
            json={"chat_id": cfg.telegram_chat_id, "text": chunk},
            timeout=15,
        )
        resp.raise_for_status()
    logger.info("Sent Telegram alert to chat_id=%s", cfg.telegram_chat_id)


def send_whatsapp_fonnte(cfg: Config, text: str) -> None:
    if not cfg.wa_api_url or not cfg.wa_recipient:
        return
    target = cfg.wa_recipient if "@g.us" in cfg.wa_recipient else normalize_phone(cfg.wa_recipient)
    headers = {"Authorization": cfg.wa_api_key}
    payload = {
        "target": target,
        "message": text,
        "countryCode": "62",
    }
    resp = requests.post(cfg.wa_api_url, headers=headers, data=payload, timeout=15)
    resp.raise_for_status()
    res = resp.json()
    logger.info("Fonnte response: %s", res)
    if isinstance(res, dict) and res.get("status") is False:
        raise RuntimeError(f"Fonnte failed: {res}")


def dispatch_alert(cfg: Config, message: str) -> None:
    try:
        send_telegram(cfg, message)
    except Exception as exc:
        logger.error("Failed sending Telegram alert: %s", exc)

    try:
        send_whatsapp_fonnte(cfg, message)
    except Exception as exc:
        logger.error("Failed sending WhatsApp alert: %s", exc)


def collect_device_snapshot(
    client: ThingsBoardClient,
    dev: Dict[str, str],
    key_used: str,
    need_site_refresh: bool,
    cached_site: str,
) -> Dict[str, Any]:
    site_name = client.get_site_name(dev["id"]) if need_site_refresh else cached_site
    last_ts_ms, last_val = client.get_latest_telemetry(dev["id"], key_used)
    return {
        "id": dev["id"],
        "name": dev["name"],
        "profile_id": dev["profile_id"],
        "key_used": key_used,
        "site_name": site_name,
        "site_refreshed": need_site_refresh,
        "last_ts_ms": last_ts_ms,
        "last_value": last_val,
    }


def evaluate_and_notify(cfg: Config, client: ThingsBoardClient, state: Dict[str, Dict[str, Any]]) -> None:
    seen_ids = set()
    devices: List[Dict[str, str]] = []
    for profile_id in cfg.profile_ids:
        for d in client.get_devices_by_profile(profile_id):
            if d["id"] not in seen_ids:
                seen_ids.add(d["id"])
                devices.append(d)

    now_dt = datetime.datetime.now(WIB)
    now_ms = int(now_dt.timestamp() * 1000)
    threshold_ms = cfg.offline_threshold_seconds * 1000

    state_changed = False
    tasks: List[Tuple[Dict[str, str], str, bool, str]] = []

    for dev in devices:
        dev_id = dev["id"]
        key_used = resolve_telemetry_key(dev_id, dev["name"], cfg)
        if key_used is None:
            if dev_id in state:
                del state[dev_id]
                state_changed = True
            logger.debug("Skipping unmapped device %s (%s)", dev["name"], dev_id)
            continue

        prev = state.get(dev_id, {})
        prev_site = prev.get("site_name", "-")
        prev_site_ts = int(prev.get("site_checked_at_ms", 0) or 0)
        need_site_refresh = (prev_site == "-") or ((now_ms - prev_site_ts) >= cfg.site_cache_ttl_seconds * 1000)
        tasks.append((dev, key_used, need_site_refresh, prev_site))

    snapshots: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=cfg.max_workers) as pool:
        futures = {
            pool.submit(collect_device_snapshot, client, dev, key_used, need_site, prev_site): dev
            for dev, key_used, need_site, prev_site in tasks
        }
        for future in as_completed(futures):
            dev = futures[future]
            try:
                snapshots.append(future.result())
            except Exception as exc:
                logger.error("Failed fetching telemetry for %s (%s): %s", dev["name"], dev["id"], exc)

    snapshots.sort(key=lambda x: x["name"].lower())

    for snap in snapshots:
        dev_id = snap["id"]
        name = snap["name"]
        key_used = snap["key_used"]
        metric_kind = "status" if key_used in STATUS_KEYS else "numeric"

        prev = state.get(dev_id, {})
        is_first_seen = not bool(prev)
        site_name = snap["site_name"] if snap["site_name"] != "-" else prev.get("site_name", "-")
        site_checked_at_ms = now_ms if snap["site_refreshed"] else int(prev.get("site_checked_at_ms", 0) or 0)

        prev_last_ts_ms = prev.get("last_ts_ms")
        prev_last_val = prev.get("last_value")
        prev_alerted_down = bool(prev.get("alerted_down", False))
        prev_alerted_ts_ms = prev.get("last_alerted_ts_ms")

        fetched_ts_ms = snap["last_ts_ms"]
        fetched_val = snap["last_value"]

        effective_ts_ms = fetched_ts_ms if fetched_ts_ms is not None else prev_last_ts_ms
        effective_val = fetched_val if fetched_val is not None else prev_last_val

        ts_changed = (fetched_ts_ms is not None) and (fetched_ts_ms != prev_last_ts_ms)
        ts_advanced = (fetched_ts_ms is not None) and (prev_last_ts_ms is None or fetched_ts_ms > prev_last_ts_ms)

        is_stale = True if effective_ts_ms is None else ((now_ms - effective_ts_ms) > threshold_ms)
        val_is_offline = (
            metric_kind == "status"
            and cfg.status_value_triggers_down
            and effective_val is not None
            and effective_val.strip().lower() in ("offline", "down", "false", "0")
        )
        is_down = is_stale or val_is_offline
        reason = "STATUS_OFFLINE" if val_is_offline else "STALE_TELEMETRY"

        alerted_down = prev_alerted_down
        last_alerted_ts_ms = prev_alerted_ts_ms
        down_alerted_at_wib = prev.get("down_alerted_at_wib")
        up_alerted_at_wib = prev.get("up_alerted_at_wib")

        if is_first_seen:
            alerted_down = is_down
            if is_down and effective_ts_ms is not None:
                last_alerted_ts_ms = effective_ts_ms
                down_alerted_at_wib = format_iso_wib(now_dt)
            state_changed = True
        else:
            if is_down and (ts_changed or not prev_alerted_down) and (effective_ts_ms != prev_alerted_ts_ms):
                msg = build_down_message(
                    name, site_name, key_used, effective_val, effective_ts_ms, cfg.offline_threshold_seconds, reason
                )
                logger.warning(
                    "DEVICE DOWN: %s (%s) key=%s val=%s last_ts=%s",
                    name,
                    site_name,
                    key_used,
                    effective_val,
                    format_down_time_wib(effective_ts_ms) if effective_ts_ms is not None else None,
                )
                dispatch_alert(cfg, msg)
                alerted_down = True
                last_alerted_ts_ms = effective_ts_ms
                down_alerted_at_wib = format_iso_wib(now_dt)
                state_changed = True

            elif not is_down and prev_alerted_down and ts_advanced:
                msg = build_up_message(name, site_name, key_used, effective_val, now_dt)
                logger.info("DEVICE UP: %s (%s) key=%s back_at=%s", name, site_name, key_used, format_iso_wib(now_dt))
                dispatch_alert(cfg, msg)
                alerted_down = False
                up_alerted_at_wib = format_iso_wib(now_dt)
                state_changed = True

        new_entry: Dict[str, Any] = {
            "name": name,
            "profile_id": snap["profile_id"],
            "site_name": site_name,
            "site_checked_at_ms": site_checked_at_ms,
            "key_used": key_used,
            "metric_kind": metric_kind,
            "last_value": effective_val,
            "last_ts_ms": effective_ts_ms,
            "last_telemetry_wib": format_down_time_wib(effective_ts_ms) if effective_ts_ms is not None else None,
            "status": "OFFLINE" if is_down else "ONLINE",
            "alerted_down": alerted_down,
            "last_alerted_ts_ms": last_alerted_ts_ms,
        }
        if down_alerted_at_wib:
            new_entry["down_alerted_at_wib"] = down_alerted_at_wib
        if up_alerted_at_wib:
            new_entry["up_alerted_at_wib"] = up_alerted_at_wib

        if prev != new_entry:
            state[dev_id] = new_entry
            state_changed = True

    if state_changed:
        save_state_atomic(cfg.state_file, state)


def run_service(cfg: Config) -> None:
    client = ThingsBoardClient(cfg)
    client.login()

    state = load_state(cfg.state_file)
    last_check_at: float = 0.0

    logger.info(
        "Starting telemetry monitor (profiles=%s, rules=%s, threshold=%ss, check_interval=%ss, state=%s)...",
        cfg.profile_ids,
        DEFAULT_KEY_RULES,
        cfg.offline_threshold_seconds,
        cfg.check_interval,
        cfg.state_file,
    )

    while True:
        now = time.monotonic()
        if last_check_at == 0.0 or (now - last_check_at) >= cfg.check_interval:
            try:
                evaluate_and_notify(cfg, client, state)
                last_check_at = time.monotonic()
            except Exception as exc:
                logger.exception("Error evaluating device telemetry: %s", exc)

        time.sleep(cfg.poll_interval)


if __name__ == "__main__":
    config = Config.from_env()
    run_service(config)