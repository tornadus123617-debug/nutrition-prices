#!/usr/bin/env python3
"""Объединить свежий частичный снимок с опубликованным prices.json.

GitHub-hosted runners могут получить цены только Магнита: Пятёрочка и Ашан
отвечают анти-ботом на зарубежные IP. Поэтому CI-прогон обновляет только
Магнит, а цены остальных магазинов сохраняются из последнего полного снимка.
Какой магазин когда обновлялся, видно в storeUpdatedAt.
"""
from __future__ import annotations

import argparse
import copy
import json
import sys
from pathlib import Path
from typing import Any

import update_prices as pipeline


class MergeError(ValueError):
    """Частичный или существующий снимок не подходит для объединения."""


def read_json(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise MergeError(f"не удалось прочитать {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise MergeError(f"{path}: ожидался JSON-объект")
    errors = pipeline.validate_snapshot(data, pipeline.PRODUCTS)
    if errors:
        raise MergeError(f"{path}: " + "; ".join(errors))
    return data


def merge_snapshots(existing: dict[str, Any], fresh: dict[str, Any]) -> dict[str, Any]:
    """Обновить только магазины из fresh; остальные магазины не трогать."""
    fresh_errors = pipeline.validate_snapshot(fresh, pipeline.PRODUCTS)
    if fresh_errors:
        raise MergeError("fresh: " + "; ".join(fresh_errors))

    merged = copy.deepcopy(existing)
    fresh_store_ids = [store["id"] for store in fresh["stores"]]
    if not fresh_store_ids:
        raise MergeError("fresh не содержит магазинов с ценами")

    # Порядок существующих магазинов сохраняем; новые дописываем в конец.
    existing_store_ids = [store["id"] for store in merged.get("stores", [])]
    for store in fresh["stores"]:
        store_copy = copy.deepcopy(store)
        if store_copy["id"] in existing_store_ids:
            index = existing_store_ids.index(store_copy["id"])
            merged["stores"][index] = store_copy
        else:
            merged["stores"].append(store_copy)
            existing_store_ids.append(store_copy["id"])

    store_times = dict(merged.get("storeUpdatedAt") or {})
    old_time = merged["updatedAt"]
    for store_id in existing_store_ids:
        store_times.setdefault(store_id, old_time)
    fresh_time = fresh["updatedAt"]
    for store_id in fresh_store_ids:
        store_times[store_id] = fresh_time

    by_id = {product["id"]: product for product in merged["products"]}
    for fresh_product in fresh["products"]:
        product = by_id.get(fresh_product["id"])
        if product is None:
            raise MergeError(f"fresh содержит неизвестный товар {fresh_product['id']!r}")
        product.setdefault("prices", {})
        product.setdefault("offers", {})
        for store_id in fresh_store_ids:
            offer = fresh_product["offers"].get(store_id)
            if offer is None:
                # Магазин обновлён и сейчас не нашёл подходящей цены: старую
                # цену этого магазина нельзя показывать как актуальную.
                product["prices"].pop(store_id, None)
                product["offers"].pop(store_id, None)
            else:
                product["offers"][store_id] = copy.deepcopy(offer)
                product["prices"][store_id] = fresh_product["prices"][store_id]

    active_store_ids = {
        store_id
        for product in merged["products"]
        for store_id in product.get("offers", {})
    }
    merged["stores"] = [store for store in merged["stores"] if store["id"] in active_store_ids]
    merged["storeUpdatedAt"] = {
        store["id"]: store_times[store["id"]]
        for store in merged["stores"]
        if store["id"] in store_times
    }
    merged["updatedAt"] = fresh_time
    merged["coverage"] = {
        "productsTotal": len(merged["products"]),
        "productsWithPrices": sum(1 for product in merged["products"] if product.get("prices")),
        "offersTotal": sum(len(product.get("offers", {})) for product in merged["products"]),
        "storesTotal": len(merged["stores"]),
    }

    errors = pipeline.validate_snapshot(merged, pipeline.PRODUCTS)
    if errors:
        raise MergeError("после объединения: " + "; ".join(errors))
    return merged


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    parser = argparse.ArgumentParser(description="Объединить частичный снимок с prices.json")
    parser.add_argument("--existing", type=Path, required=True, help="действующий prices.json")
    parser.add_argument("--fresh", type=Path, required=True, help="свежий снимок из update_prices.py")
    parser.add_argument("--output", type=Path, required=True, help="куда записать объединённый снимок")
    args = parser.parse_args(argv)
    try:
        merged = merge_snapshots(read_json(args.existing), read_json(args.fresh))
    except MergeError as exc:
        print(f"ОШИБКА ОБЪЕДИНЕНИЯ: {exc}", file=sys.stderr)
        return 2
    text = json.dumps(merged, ensure_ascii=False, indent=2) + "\n"
    pipeline.write_atomic(args.output, text)
    coverage = merged["coverage"]
    print(
        "OK: объединено; "
        f"товаров с ценами {coverage['productsWithPrices']}/{coverage['productsTotal']}, "
        f"предложений {coverage['offersTotal']}, магазинов {coverage['storesTotal']}; "
        f"записан {args.output}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
