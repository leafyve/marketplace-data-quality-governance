"""Daily full-file source revisions and deterministic snapshot preparation."""
import csv
import io
import json
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from hashlib import sha256
from pathlib import Path

SOURCES = {
    "orders": ("order_id", "order_status", "order_purchase_timestamp"),
    "items": ("order_id", "order_item_id", "price", "freight_value"),
    "payments": (
        "order_id", "payment_sequential", "payment_type",
        "payment_installments", "payment_value",
    ),
}
OLIST = {
    "orders": "olist_orders_dataset.csv",
    "items": "olist_order_items_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
}


def utc(value):
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() is None:
        raise ValueError("Arrival and run timestamps require a UTC offset")
    return parsed.astimezone(timezone.utc)


@dataclass(frozen=True)
class Input:
    event_date: date
    dataset: str
    sequence: int
    arrived_at: datetime
    origin: str
    filename: str
    payload: bytes

    @property
    def checksum(self):
        return sha256(self.payload).hexdigest()

    @property
    def batch(self):
        return f"{self.event_date}/{self.dataset}/v{self.sequence}"


def read_delivery(path):
    path = Path(path)
    manifest = json.loads(path.read_text(encoding="utf-8-sig"))
    event_date = date.fromisoformat(manifest["event_date"])
    arrived_at = utc(manifest["arrived_at"])
    if manifest["origin"] not in {"synthetic", "olist"} or not manifest["files"]:
        raise ValueError(f"Invalid origin or empty delivery in {path}")
    for dataset, spec in manifest["files"].items():
        filename, version = spec["file"], spec["version"]
        if (dataset not in SOURCES or Path(filename).name != filename
                or type(version) is not int or version < 1):
            raise ValueError(f"Invalid file declaration for {dataset} in {path}")
        yield Input(
            event_date, dataset, version, arrived_at, manifest["origin"],
            filename, (path.parent / filename).read_bytes(),
        )


def delivery_paths(root, start=None, end=None):
    paths = []
    for path in Path(root).rglob("delivery.json"):
        spec = json.loads(path.read_text(encoding="utf-8-sig"))
        event_date = date.fromisoformat(spec["event_date"])
        if (start is None or event_date >= start) and (end is None or event_date <= end):
            paths.append((utc(spec["arrived_at"]), event_date, path))
    return [path for _, _, path in sorted(paths)]


def csv_bytes(fields, rows):
    stream = io.StringIO(newline="")
    writer = csv.writer(stream, lineterminator="\n")
    writer.writerow(fields)
    writer.writerows(rows)
    return stream.getvalue().encode("utf-8")


def write_delivery(root, event_date, version, arrived_at, origin, data):
    folder = Path(root) / event_date.isoformat() / f"v{version}"
    folder.mkdir(parents=True, exist_ok=True)
    manifest = {
        "event_date": str(event_date), "arrived_at": arrived_at.isoformat(),
        "origin": origin, "files": {},
    }
    for dataset, (fields, rows) in data.items():
        filename = f"{dataset}.csv"
        (folder / filename).write_bytes(csv_bytes(fields, rows))
        manifest["files"][dataset] = {"file": filename, "version": version}
    path = folder / "delivery.json"
    path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return path


def prepare_olist(source, destination):
    """Partition by the order purchase date because child feeds lack an event date."""
    from collections import defaultdict

    source, destination = Path(source), Path(destination)
    if destination.exists():
        raise ValueError(f"Choose a new delivery directory: {destination}")
    dates_by_id = {}
    partitions = defaultdict(lambda: defaultdict(list))
    headers = {}
    source_hashes = {}
    originals = {}
    for dataset, filename in OLIST.items():
        path = source / filename
        payload = path.read_bytes()
        originals[filename] = payload
        source_hashes[filename] = sha256(payload).hexdigest()
        with io.StringIO(payload.decode("utf-8-sig"), newline="") as handle:
            reader = csv.DictReader(handle, strict=True)
            if not reader.fieldnames or not set(SOURCES[dataset]) <= set(reader.fieldnames):
                raise ValueError(f"Missing required Olist columns in {filename}")
            headers[dataset] = reader.fieldnames
            for line, row in enumerate(reader, 2):
                if None in row or any(value is None for value in row.values()):
                    raise ValueError(f"Wrong number of fields in {filename}:{line}")
                order_id = row["order_id"]
                if dataset == "orders":
                    try:
                        event_date = datetime.fromisoformat(row["order_purchase_timestamp"]).date()
                    except ValueError as exc:
                        raise ValueError(f"Cannot route malformed order date in {filename}:{line}") from exc
                    dates_by_id.setdefault(order_id, event_date)
                else:
                    event_date = dates_by_id.get(order_id)
                # Unmatched children enter a dedicated diagnostic delivery.
                partitions[event_date][dataset].append([row[column] for column in reader.fieldnames])

    order_dates = sorted(key for key in partitions if key is not None)
    if not order_dates:
        raise ValueError("Olist orders file is empty")
    unassigned = partitions.pop(None, None)
    if unassigned:
        partitions[order_dates[-1] + timedelta(days=1)] = unassigned
    archive = destination / "_snapshot"
    archive.mkdir(parents=True)
    for filename, payload in originals.items():
        (archive / filename).write_bytes(payload)
    (archive / "sha256.json").write_text(json.dumps(source_hashes, indent=2), encoding="utf-8")
    for event_date, datasets in sorted(partitions.items()):
        arrived_at = datetime.combine(event_date + timedelta(days=1), time(8), timezone.utc)
        write_delivery(destination, event_date, 1, arrived_at, "olist", {
            dataset: (headers[dataset], datasets[dataset]) for dataset in SOURCES
        })
    return len(partitions)

