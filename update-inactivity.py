from typing import Any, Dict, List, Optional, Set
import requests

BASE_URL = "https://telkomsel.solu.co.id"
USERNAME = "admin.pdu@gmail.com"
PASSWORD = "6sYzfuqHdmsrZqpfsa7P"

TARGET_TENANT_NAME: Optional[str] = "TTC"

TARGET_PROFILE_IDS: Set[str] = {
    "3ece1520-96bb-11f1-bf07-8f54da64c4d6",
    "ae7a7010-9aaf-11f1-b63f-8f54da64c4d6",
    # "24a7d040-96e9-11f1-b63f-8f54da64c4d6",
    # "59fac8b0-96e9-11f1-b63f-8f54da64c4d6",
    # "195298a0-745d-11f1-944e-5565d73ed207",
}


def get_jwt_token(base_url: str, username: str, password: str, verify_ssl: bool = True) -> str:
    url = f"{base_url.rstrip('/')}/api/auth/login"
    response = requests.post(
        url,
        json={"username": username, "password": password},
        timeout=15,
        verify=verify_ssl,
    )
    response.raise_for_status()
    data = response.json()
    token = data.get("token")
    if not token:
        raise RuntimeError("Token tidak ditemukan pada respons login.")
    return token


def get_tenant_id_by_name(
    base_url: str,
    token: str,
    tenant_name: str,
    verify_ssl: bool = True,
) -> Optional[str]:
    """Mencari tenantId berdasarkan nama tenant (untuk akun SysAdmin)."""
    headers = {"X-Authorization": f"Bearer {token}"}
    url = f"{base_url.rstrip('/')}/api/tenants"
    page = 0

    while True:
        params = {"pageSize": 100, "page": page, "textSearch": tenant_name}
        response = requests.get(
            url,
            headers=headers,
            params=params,
            timeout=15,
            verify=verify_ssl,
        )
        if response.status_code == 403:
            # Bukan akun SysAdmin; kembalikan None dan lanjutkan
            return None
        response.raise_for_status()
        body = response.json()

        for t in body.get("data", []):
            if t.get("title", "").strip().lower() == tenant_name.strip().lower():
                return t.get("id", {}).get("id")

        if not body.get("hasNext", False):
            break
        page += 1

    return None


def get_all_tenant_devices(
    base_url: str,
    token: str,
    tenant_id: Optional[str] = None,
    page_size: int = 100,
    verify_ssl: bool = True,
) -> List[Dict[str, Any]]:
    """Mengambil seluruh device menggunakan pagination."""
    headers = {"X-Authorization": f"Bearer {token}"}
    if tenant_id:
        url = f"{base_url.rstrip('/')}/api/tenant/{tenant_id}/devices"
    else:
        url = f"{base_url.rstrip('/')}/api/tenant/devices"

    devices: List[Dict[str, Any]] = []
    page = 0

    while True:
        params = {"pageSize": page_size, "page": page}
        response = requests.get(
            url,
            headers=headers,
            params=params,
            timeout=15,
            verify=verify_ssl,
        )
        response.raise_for_status()
        body = response.json()
        devices.extend(body.get("data", []))
        if not body.get("hasNext", False):
            break
        page += 1

    return devices


def update_server_attribute_inactivity_timeout(
    base_url: str,
    token: str,
    device_id: str,
    inactivity_timeout_ms: int,
    verify_ssl: bool = True,
) -> None:
    """Mengirim/mengupdate server attribute 'inactivityTimeout' (dalam ms) ke device."""
    headers = {
        "X-Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }
    url = f"{base_url.rstrip('/')}/api/plugins/telemetry/DEVICE/{device_id}/SERVER_SCOPE"
    payload = {"inactivityTimeout": inactivity_timeout_ms}

    response = requests.post(
        url,
        headers=headers,
        json=payload,
        timeout=15,
        verify=verify_ssl,
    )
    response.raise_for_status()


def main() -> None:
    print("=== ThingsBoard Bulk Update Server Attribute: inactivityTimeout ===")

    raw_timeout = input("Masukkan nilai inactivityTimeout (satuan ms, contoh 180000 untuk 3 menit): ").strip()
    try:
        inactivity_timeout_ms = int(raw_timeout)
        if inactivity_timeout_ms <= 0:
            raise ValueError("Nilai harus lebih besar dari 0.")
    except ValueError as exc:
        print(f"Input tidak valid: {exc}")
        return

    verify_ssl = True  # Ubah ke False jika memakai self-signed certificate di lingkungan lokal/uji

    try:
        print("\n[1/3] Mengambil token autentikasi...")
        token = get_jwt_token(BASE_URL, USERNAME, PASSWORD, verify_ssl=verify_ssl)
        print("Token berhasil didapatkan.")

        tenant_id: Optional[str] = None
        if TARGET_TENANT_NAME:
            tenant_id = get_tenant_id_by_name(BASE_URL, token, TARGET_TENANT_NAME, verify_ssl=verify_ssl)
            if tenant_id:
                print(f"Tenant '{TARGET_TENANT_NAME}' ditemukan (ID: {tenant_id}).")
            else:
                print(
                    f"Info: Tenant '{TARGET_TENANT_NAME}' tidak ditemukan via /api/tenants "
                    "(normal bila login memakai akun Tenant Admin)."
                )

        print("\n[2/3] Mengambil dan memfilter daftar device dari 5 profile ID...")
        all_devices = get_all_tenant_devices(
            BASE_URL,
            token,
            tenant_id=tenant_id,
            page_size=100,
            verify_ssl=verify_ssl,
        )
        print(f"Total device awal terambil: {len(all_devices)}")

        unique_devices: Dict[str, Dict[str, Any]] = {}
        seen_ids: Set[str] = set()
        per_profile_counts: Dict[str, int] = {pid: 0 for pid in TARGET_PROFILE_IDS}

        for dev in all_devices:
            profile_id = dev.get("deviceProfileId", {}).get("id")
            dev_id = dev.get("id", {}).get("id")
            if profile_id in TARGET_PROFILE_IDS and dev_id and dev_id not in seen_ids:
                seen_ids.add(dev_id)
                unique_devices[dev_id] = dev
                per_profile_counts[profile_id] += 1

        for pid, count in per_profile_counts.items():
            print(f"  - Profile ID '{pid}': ditemukan {count} device")

        total_devices = len(unique_devices)
        print(f"Total device unik cocok: {total_devices}")

        if total_devices == 0:
            found_pids = sorted({d.get("deviceProfileId", {}).get("id", "") for d in all_devices})
            found_types = sorted({d.get("type", "") for d in all_devices})
            print("Tidak ada device yang cocok dengan TARGET_PROFILE_IDS.")
            print(f"  deviceProfileId yang ada pada data: {found_pids}")
            print(f"  type yang ada pada data           : {found_types}")
            return

        confirm = input(
            f"\nUpdate 'inactivityTimeout = {inactivity_timeout_ms} ms' ke {total_devices} device? (y/n): "
        ).strip().lower()
        if confirm != "y":
            print("Update dibatalkan.")
            return

        print("\n[3/3] Mengirim update server attribute...")
        success_count = 0
        failed_items: List[str] = []

        for idx, (dev_id, dev) in enumerate(unique_devices.items(), start=1):
            dev_name = dev.get("name", dev_id)
            try:
                update_server_attribute_inactivity_timeout(
                    base_url=BASE_URL,
                    token=token,
                    device_id=dev_id,
                    inactivity_timeout_ms=inactivity_timeout_ms,
                    verify_ssl=verify_ssl,
                )
                success_count += 1
                print(f"  [{idx}/{total_devices}] OK  - {dev_name} ({dev_id})")
            except requests.RequestException as exc:
                failed_items.append(f"{dev_name} ({dev_id}): {exc}")
                print(f"  [{idx}/{total_devices}] GAGAL - {dev_name} ({dev_id}): {exc}")

        print("\n=== Ringkasan ===")
        print(f"Berhasil : {success_count}/{total_devices}")
        print(f"Gagal    : {len(failed_items)}/{total_devices}")
        if failed_items:
            for item in failed_items:
                print(f"  - {item}")

    except requests.HTTPError as exc:
        status = exc.response.status_code if exc.response is not None else "unknown"
        body = exc.response.text if exc.response is not None else ""
        print(f"HTTP Error ({status}): {exc}\nDetail: {body}")
    except requests.RequestException as exc:
        print(f"Kesalahan koneksi/request: {exc}")


if __name__ == "__main__":
    main()