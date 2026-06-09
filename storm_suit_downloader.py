#!/usr/bin/env python3
"""Storm Suit Azure Blob downloader.

Polls an Azure Blob container for root prefixes that contain a READY marker,
checks local disk capacity with spare space, downloads new prefixes atomically
into a temporary directory, and records completed prefixes in a local state file.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import sys
import tempfile
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

import yaml
from azure.core.exceptions import AzureError
from azure.identity import ClientSecretCredential
from azure.storage.blob import BlobProperties, ContainerClient

BYTES_IN_GB = 1024 ** 3


@dataclass(frozen=True)
class AzureConfig:
    tenant_id: str
    client_id: str
    client_secret_env: str
    storage_account: str
    container: str


@dataclass(frozen=True)
class DownloaderConfig:
    destination_dir: Path
    state_file: Path
    temp_dir: Path
    ready_marker: str
    spare_disk_gb: float
    log_file: Path
    skip_ready_marker_download: bool
    fail_fast: bool
    ignored_prefixes: Set[str]


@dataclass(frozen=True)
class Config:
    azure: AzureConfig
    downloader: DownloaderConfig


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def load_config(path: Path) -> Config:
    with path.open("r", encoding="utf-8") as f:
        raw = yaml.safe_load(f)

    if not isinstance(raw, dict):
        raise ValueError("Config file must contain a YAML mapping")

    azure = raw.get("azure", {})
    downloader = raw.get("downloader", {})

    required_azure = ["tenant_id", "client_id", "client_secret_env", "storage_account", "container"]
    for key in required_azure:
        if not azure.get(key):
            raise ValueError(f"Missing required azure.{key}")

    required_downloader = ["destination_dir", "state_file", "temp_dir", "ready_marker", "spare_disk_gb", "log_file"]
    for key in required_downloader:
        if downloader.get(key) is None:
            raise ValueError(f"Missing required downloader.{key}")

    return Config(
        azure=AzureConfig(
            tenant_id=str(azure["tenant_id"]),
            client_id=str(azure["client_id"]),
            client_secret_env=str(azure["client_secret_env"]),
            storage_account=str(azure["storage_account"]),
            container=str(azure["container"]),
        ),
        downloader=DownloaderConfig(
            destination_dir=Path(str(downloader["destination_dir"])),
            state_file=Path(str(downloader["state_file"])),
            temp_dir=Path(str(downloader["temp_dir"])),
            ready_marker=str(downloader["ready_marker"]).strip("/"),
            spare_disk_gb=float(downloader["spare_disk_gb"]),
            log_file=Path(str(downloader["log_file"])),
            skip_ready_marker_download=bool(downloader.get("skip_ready_marker_download", True)),
            fail_fast=bool(downloader.get("fail_fast", True)),
            ignored_prefixes=set(str(x).strip("/") for x in downloader.get("ignored_prefixes", [])),
        ),
    )


def setup_logging(log_file: Path) -> None:
    log_file.parent.mkdir(parents=True, exist_ok=True)
    handlers: List[logging.Handler] = [logging.StreamHandler(sys.stdout)]
    handlers.append(logging.FileHandler(log_file, encoding="utf-8"))
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
        handlers=handlers,
    )
    logging.getLogger("azure").setLevel(logging.WARNING)
    logging.getLogger("azure.core.pipeline.policies.http_logging_policy").setLevel(logging.WARNING)
    logging.getLogger("azure.identity").setLevel(logging.WARNING)
    logging.getLogger("azure.storage").setLevel(logging.WARNING)


def load_state(state_file: Path) -> Dict[str, Any]:
    if not state_file.exists():
        return {"downloaded": {}}
    with state_file.open("r", encoding="utf-8") as f:
        state = json.load(f)
    if "downloaded" not in state or not isinstance(state["downloaded"], dict):
        state["downloaded"] = {}
    return state


def save_state_atomic(state_file: Path, state: Dict[str, Any]) -> None:
    state_file.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix="state.", suffix=".json", dir=str(state_file.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(state, f, indent=2, sort_keys=True, ensure_ascii=False)
            f.write("\n")
        os.replace(tmp_name, state_file)
    finally:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)


def create_container_client(cfg: AzureConfig) -> ContainerClient:
    secret = os.environ.get(cfg.client_secret_env)
    if not secret:
        raise ValueError(f"Environment variable {cfg.client_secret_env} is not set")

    credential = ClientSecretCredential(
        tenant_id=cfg.tenant_id,
        client_id=cfg.client_id,
        client_secret=secret,
    )
    account_url = f"https://{cfg.storage_account}.blob.core.windows.net"
    return ContainerClient(account_url=account_url, container_name=cfg.container, credential=credential)


def root_prefix(blob_name: str) -> Optional[str]:
    name = blob_name.strip("/")
    if not name or "/" not in name:
        return None
    return name.split("/", 1)[0]


def list_ready_prefixes(container: ContainerClient, marker: str, ignored_prefixes: Set[str]) -> List[str]:
    ready_suffix = f"/{marker}"
    prefixes: List[str] = []
    for blob in container.list_blobs():
        name = str(blob.name)
        if name.endswith(ready_suffix):
            prefix = name[: -len(ready_suffix)]
            prefix = prefix.strip("/")
            if prefix and prefix not in ignored_prefixes:
                prefixes.append(prefix)
    return sorted(set(prefixes))


def list_prefix_blobs(container: ContainerClient, prefix: str, marker: str, skip_marker: bool) -> List[BlobProperties]:
    result: List[BlobProperties] = []
    marker_name = f"{prefix.strip('/')}/{marker}"
    for blob in container.list_blobs(name_starts_with=f"{prefix.strip('/')}/"):
        if skip_marker and str(blob.name) == marker_name:
            continue
        result.append(blob)
    return result


def total_size_bytes(blobs: Iterable[BlobProperties]) -> int:
    total = 0
    for blob in blobs:
        size = getattr(blob, "size", None)
        if size is None:
            size = getattr(blob, "content_length", 0)
        total += int(size or 0)
    return total


def free_bytes_for_path(path: Path) -> int:
    path.mkdir(parents=True, exist_ok=True)
    usage = shutil.disk_usage(path)
    return int(usage.free)


def ensure_capacity(destination_dir: Path, required_bytes: int, spare_gb: float, prefix: str) -> None:
    free = free_bytes_for_path(destination_dir)
    required_with_spare = required_bytes + int(spare_gb * BYTES_IN_GB)
    logging.info(
        "capacity_check prefix=%s required_gb=%.3f spare_gb=%.3f free_gb=%.3f",
        prefix,
        required_bytes / BYTES_IN_GB,
        spare_gb,
        free / BYTES_IN_GB,
    )
    if free < required_with_spare:
        raise RuntimeError(
            "insufficient_disk "
            f"prefix={prefix} required_gb={required_with_spare / BYTES_IN_GB:.3f} "
            f"free_gb={free / BYTES_IN_GB:.3f} spare_gb={spare_gb:.3f}"
        )


def safe_relative_path(blob_name: str, prefix: str) -> Path:
    normalized_prefix = prefix.strip("/") + "/"
    if not blob_name.startswith(normalized_prefix):
        raise ValueError(f"Blob {blob_name!r} is not under prefix {prefix!r}")
    rel = blob_name[len(normalized_prefix) :]
    if not rel or rel.startswith("/") or ".." in Path(rel).parts:
        raise ValueError(f"Unsafe relative blob path: {blob_name!r}")
    return Path(rel)


def download_prefix(container: ContainerClient, prefix: str, blobs: List[BlobProperties], cfg: DownloaderConfig) -> Tuple[int, int]:
    final_dir = cfg.destination_dir / prefix
    tmp_parent = cfg.temp_dir
    tmp_dir = tmp_parent / f"{prefix}.partial"

    if final_dir.exists():
        raise RuntimeError(f"destination_exists prefix={prefix} path={final_dir}")

    if tmp_dir.exists():
        logging.warning("removing_stale_temp_dir prefix=%s path=%s", prefix, tmp_dir)
        shutil.rmtree(tmp_dir)

    tmp_dir.mkdir(parents=True, exist_ok=False)
    downloaded_count = 0
    downloaded_bytes = 0

    try:
        for blob in blobs:
            blob_name = str(blob.name)
            rel_path = safe_relative_path(blob_name, prefix)
            local_path = tmp_dir / rel_path
            local_path.parent.mkdir(parents=True, exist_ok=True)
            size = int(getattr(blob, "size", 0) or 0)
            logging.info("download_start prefix=%s blob=%s size_bytes=%s", prefix, blob_name, size)
            try:
                stream = container.download_blob(blob_name)
                with local_path.open("wb") as f:
                    stream.readinto(f)
                downloaded_count += 1
                downloaded_bytes += local_path.stat().st_size
                logging.info("download_done prefix=%s blob=%s bytes=%s", prefix, blob_name, local_path.stat().st_size)
            except Exception as exc:  # noqa: BLE001 - log and optionally continue
                logging.exception("download_failed prefix=%s blob=%s error=%s", prefix, blob_name, exc)
                if cfg.fail_fast:
                    raise

        final_dir.parent.mkdir(parents=True, exist_ok=True)
        os.replace(tmp_dir, final_dir)
        return downloaded_count, downloaded_bytes
    except Exception:
        if tmp_dir.exists():
            shutil.rmtree(tmp_dir)
        raise


def run_once(cfg: Config) -> int:
    dcfg = cfg.downloader
    dcfg.destination_dir.mkdir(parents=True, exist_ok=True)
    dcfg.temp_dir.mkdir(parents=True, exist_ok=True)

    state = load_state(dcfg.state_file)
    downloaded_state: Dict[str, Any] = state.setdefault("downloaded", {})

    container = create_container_client(cfg.azure)
    ready_prefixes = list_ready_prefixes(container, dcfg.ready_marker, dcfg.ignored_prefixes)
    logging.info("ready_prefixes count=%d prefixes=%s", len(ready_prefixes), ",".join(ready_prefixes))

    new_prefixes = [p for p in ready_prefixes if p not in downloaded_state]
    logging.info("new_ready_prefixes count=%d prefixes=%s", len(new_prefixes), ",".join(new_prefixes))

    failures = 0
    for prefix in new_prefixes:
        try:
            blobs = list_prefix_blobs(container, prefix, dcfg.ready_marker, dcfg.skip_ready_marker_download)
            if not blobs:
                logging.warning("prefix_has_no_payload_blobs prefix=%s", prefix)
                continue

            size_bytes = total_size_bytes(blobs)
            logging.info("prefix_detected prefix=%s blob_count=%d size_bytes=%d size_gb=%.3f", prefix, len(blobs), size_bytes, size_bytes / BYTES_IN_GB)
            ensure_capacity(dcfg.destination_dir, size_bytes, dcfg.spare_disk_gb, prefix)
            count, bytes_written = download_prefix(container, prefix, blobs, dcfg)

            downloaded_state[prefix] = {
                "downloaded_at": utc_now_iso(),
                "blob_count": count,
                "bytes": bytes_written,
            }
            save_state_atomic(dcfg.state_file, state)
            logging.info("prefix_completed prefix=%s blob_count=%d bytes=%d", prefix, count, bytes_written)
        except Exception as exc:  # noqa: BLE001 - continue to next prefix
            failures += 1
            logging.exception("prefix_failed prefix=%s error=%s", prefix, exc)

    if failures:
        logging.error("run_completed_with_failures failures=%d", failures)
        return 2

    logging.info("run_completed_successfully")
    return 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Download READY Azure Blob root prefixes safely")
    parser.add_argument("--config", required=True, type=Path, help="Path to config YAML")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    cfg = load_config(args.config)
    setup_logging(cfg.downloader.log_file)
    logging.info("storm_suit_downloader_start account=%s container=%s", cfg.azure.storage_account, cfg.azure.container)
    try:
        return run_once(cfg)
    except (AzureError, ValueError, RuntimeError) as exc:
        logging.exception("fatal_error error=%s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
