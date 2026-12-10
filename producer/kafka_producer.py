#!/usr/bin/env python3
"""
Producteur Kafka d'événements de commande ("order_validated").

Un événement = une commande Olist (granularité commande) au moment de sa VALIDATION
(order_approved_at, ou à défaut order_purchase_timestamp). Il ne contient QUE des informations
disponibles à cet instant : aucune date de livraison réelle, aucun statut ultérieur, aucun avis.
Le label is_delayed n'est donc jamais publié dans Kafka.

Sources (--source) :
  historical : vraies commandes Olist rejouées (source="historical")
  synthetic  : commandes simulées cohérentes, construites à partir de composants réels
               (source="synthetic", order_id préfixé "SYN-"). Elles ne sont JAMAIS des observations
               indépendantes : elles ne doivent pas servir à l'évaluation du modèle.
  mixed      : mélange des deux (--synthetic-ratio)

Clé Kafka = order_id (même commande => même partition => ordre et déduplication cohérents).

Exemples :
  python kafka_producer.py --dry-run --count 3
  python kafka_producer.py --source historical --count 2000 --rate 500
  python kafka_producer.py --source mixed --count 1000 --synthetic-ratio 0.3 --rate 100
  python kafka_producer.py --source historical --count 2000 --skip 2000          # reprise du rejeu
  python kafka_producer.py --count 500 --inject-invalid 5 --inject-duplicates 5   # tests qualité
"""
import argparse
import json
import os
import random
import sys
import time
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone

import pandas as pd

SCHEMA_VERSION = 1
EVENT_TYPE = "order_validated"
NAMESPACE = uuid.UUID("6f1d3c52-8c1b-4a6e-9b52-0d7c6a1f2e10")
IN_FLIGHT = ["created", "approved", "invoiced", "processing", "shipped"]


# ----------------------------------------------------------------------------- utilitaires
def iso(ts):
    """Timestamp pandas/datetime -> 'YYYY-MM-DDTHH:MM:SSZ' (UTC) ou None."""
    if ts is None or (not isinstance(ts, str) and pd.isna(ts)):
        return None
    if isinstance(ts, str):
        return ts
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


def py(v):
    """numpy/NaN -> types Python natifs sérialisables en JSON."""
    if v is None:
        return None
    if hasattr(v, "item"):
        v = v.item()
    if isinstance(v, float) and v != v:
        return None
    return v


def utcnow():
    return datetime.now(timezone.utc)


# ----------------------------------------------------------------------------- données de référence
def load_reference(data_dir):
    """Charge les CSV Olist et construit, par commande, items et paiements (sans aucune info future)."""
    def path(name):
        p = os.path.join(data_dir, name)
        if not os.path.exists(p):
            sys.exit(f"[ERREUR] Fichier introuvable : {p}\n"
                     f"         Placez les CSV Olist dans data/olist/ (voir README).")
        return p

    orders = pd.read_csv(
        path("olist_orders_dataset.csv"),
        usecols=["order_id", "customer_id", "order_status", "order_purchase_timestamp",
                 "order_approved_at", "order_delivered_customer_date", "order_estimated_delivery_date"],
        parse_dates=["order_purchase_timestamp", "order_approved_at", "order_estimated_delivery_date"],
    )
    customers = pd.read_csv(path("olist_customers_dataset.csv"),
                            usecols=["customer_id", "customer_zip_code_prefix", "customer_city", "customer_state"])
    sellers = pd.read_csv(path("olist_sellers_dataset.csv"),
                          usecols=["seller_id", "seller_zip_code_prefix", "seller_state"])
    products = pd.read_csv(path("olist_products_dataset.csv"),
                           usecols=["product_id", "product_category_name", "product_weight_g",
                                    "product_length_cm", "product_height_cm", "product_width_cm"])
    translation = pd.read_csv(path("product_category_name_translation.csv"))
    items = pd.read_csv(path("olist_order_items_dataset.csv"), parse_dates=["shipping_limit_date"])
    payments = pd.read_csv(path("olist_order_payments_dataset.csv"))

    products = products.merge(translation, on="product_category_name", how="left")
    products["product_category_name"] = products["product_category_name_english"].fillna(
        products["product_category_name"])
    products["product_volume_cm3"] = (products["product_length_cm"] * products["product_height_cm"]
                                      * products["product_width_cm"])
    products = products[["product_id", "product_category_name", "product_weight_g", "product_volume_cm3"]]

    items = (items.merge(products, on="product_id", how="left")
                  .merge(sellers, on="seller_id", how="left"))
    items["shipping_limit_date"] = items["shipping_limit_date"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    item_cols = ["order_item_id", "product_id", "seller_id", "seller_state", "seller_zip_code_prefix",
                 "product_category_name", "price", "freight_value", "shipping_limit_date",
                 "product_weight_g", "product_volume_cm3"]
    items_by_order = {}
    for rec in items[["order_id"] + item_cols].to_dict("records"):
        oid = rec.pop("order_id")
        items_by_order.setdefault(oid, []).append({k: py(v) for k, v in rec.items()})

    pay_by_order = {}
    for rec in payments.to_dict("records"):
        pay_by_order.setdefault(rec["order_id"], []).append({
            "payment_type": py(rec["payment_type"]),
            "payment_installments": py(rec["payment_installments"]),
            "payment_value": py(rec["payment_value"]),
        })

    orders = orders.merge(customers, on="customer_id", how="left")
    return orders, items_by_order, pay_by_order, customers


def select_population(orders, items_by_order, population):
    """Filtre les commandes à rejouer. Le statut sert UNIQUEMENT à sélectionner, jamais publié."""
    df = orders[orders["order_id"].isin(items_by_order.keys())]
    if population == "labelled":
        df = df[(df["order_status"] == "delivered") & df["order_delivered_customer_date"].notna()]
    elif population == "in_flight":
        df = df[df["order_status"].isin(IN_FLIGHT)]
    return df


# ----------------------------------------------------------------------------- construction d'événements
def historical_event(row, items_by_order, pay_by_order):
    approved = row["order_approved_at"]
    event_time = approved if not pd.isna(approved) else row["order_purchase_timestamp"]
    oid = row["order_id"]
    return {
        "schema_version": SCHEMA_VERSION,
        "event_id": str(uuid.uuid5(NAMESPACE, f"historical:{oid}")),   # déterministe => rejeu détectable
        "event_type": EVENT_TYPE,
        "event_time": iso(event_time),
        "produced_at": None,                                           # renseigné à l'émission
        "source": "historical",
        "order_id": oid,
        "customer_id": row["customer_id"],
        "customer_state": py(row["customer_state"]),
        "customer_city": py(row["customer_city"]),
        "customer_zip_code_prefix": py(row["customer_zip_code_prefix"]),
        "purchase_timestamp": iso(row["order_purchase_timestamp"]),
        "approved_at": iso(approved),
        "estimated_delivery_date": iso(row["order_estimated_delivery_date"]),
        "items": items_by_order[oid],
        "payments": pay_by_order.get(oid, []),
    }


class SyntheticFactory:
    """Commandes synthétiques cohérentes, assemblées à partir de composants RÉELS (clients, articles,
    paiements). Les dates sont ancrées sur l'heure courante : jamais de chevauchement avec l'historique."""

    def __init__(self, orders, items_by_order, pay_by_order, rng):
        self.rng = rng
        self.customers = orders[["customer_id", "customer_state", "customer_city",
                                 "customer_zip_code_prefix"]].drop_duplicates("customer_id").to_dict("records")
        self.item_pool = [it for lst in list(items_by_order.values())[:30000] for it in lst]
        self.pay_pool = [p for lst in list(pay_by_order.values())[:30000] for p in lst]
        lead = ((orders["order_estimated_delivery_date"] - orders["order_purchase_timestamp"]).dt.days)
        self.lead_mean, self.lead_std = float(lead.mean()), float(lead.std())

    def make(self):
        r = self.rng
        now = utcnow().replace(microsecond=0)
        purchase = now - timedelta(seconds=r.randint(30, 900))
        approved = purchase + timedelta(seconds=int(r.expovariate(1 / 1200)))
        lead_days = max(5, min(60, int(r.gauss(self.lead_mean, self.lead_std))))
        estimated = (purchase + timedelta(days=lead_days)).replace(hour=0, minute=0, second=0)
        cust = r.choice(self.customers)
        items = []
        for i in range(r.choice([1, 1, 1, 1, 2, 2, 3])):
            it = dict(r.choice(self.item_pool))
            it["order_item_id"] = i + 1
            it["price"] = round(it["price"] * r.uniform(0.9, 1.1), 2)
            it["shipping_limit_date"] = iso(approved + timedelta(days=r.randint(2, 5)))
            items.append(it)
        pay = dict(r.choice(self.pay_pool))
        pay["payment_value"] = round(sum(i["price"] + i["freight_value"] for i in items), 2)
        oid = "SYN-" + uuid.UUID(int=r.getrandbits(128)).hex
        return {
            "schema_version": SCHEMA_VERSION,
            "event_id": str(uuid.UUID(int=r.getrandbits(128))),
            "event_type": EVENT_TYPE,
            "event_time": iso(approved),
            "produced_at": None,
            "source": "synthetic",
            "order_id": oid,
            "customer_id": cust["customer_id"],
            "customer_state": py(cust["customer_state"]),
            "customer_city": py(cust["customer_city"]),
            "customer_zip_code_prefix": py(cust["customer_zip_code_prefix"]),
            "purchase_timestamp": iso(purchase),
            "approved_at": iso(approved),
            "estimated_delivery_date": iso(estimated),
            "items": items,
            "payments": [pay],
        }


def make_invalid(i, base_event):
    """Messages volontairement invalides, pour DÉMONTRER la détection (kind='invalid')."""
    kinds = ["not_json", "missing_order_id", "negative_price", "estimated_before_purchase", "bad_event_type"]
    kind = kinds[i % len(kinds)]
    if kind == "not_json":
        return f"invalid-{i}", '{"order_id": "broken-json", "items": [', kind
    e = json.loads(json.dumps(base_event))
    e["event_id"] = str(uuid.uuid4())
    e["order_id"] = f"INVALID-{i}"
    e["source"] = "synthetic"
    if kind == "missing_order_id":
        e["order_id"] = None
    elif kind == "negative_price":
        e["items"][0]["price"] = -10.0
    elif kind == "estimated_before_purchase":
        e["estimated_delivery_date"] = "2000-01-01T00:00:00Z"
    elif kind == "bad_event_type":
        e["event_type"] = "something_else"
    e["produced_at"] = iso(utcnow())
    return e["order_id"] or f"invalid-{i}", json.dumps(e, separators=(",", ":")), kind


# ----------------------------------------------------------------------------- plan d'émission
def build_plan(args, orders, items_by_order, pay_by_order, rng):
    """Retourne la liste ordonnée de dicts {'kind': ..., 'event': dict | 'raw': (key, str)}."""
    n_total = args.count
    n_syn = 0
    if args.source == "synthetic":
        n_syn = n_total
    elif args.source == "mixed":
        n_syn = int(round(n_total * args.synthetic_ratio))
    n_hist = n_total - n_syn

    plan = []
    hist_events = []
    if n_hist != 0 or (args.source != "synthetic" and args.count == 0):
        pop = select_population(orders, items_by_order, args.population)
        if args.mode == "chronological":
            pop = pop.sort_values("order_purchase_timestamp", kind="stable")
        else:
            pop = pop.sample(frac=1.0, random_state=args.seed)
        pop = pop.iloc[args.skip:]
        if args.count != 0:
            pop = pop.iloc[:n_hist]
        hist_events = [historical_event(r, items_by_order, pay_by_order) for r in pop.to_dict("records")]
        if args.count == 0:
            n_hist = len(hist_events)
        if len(hist_events) < n_hist:
            print(f"[WARN] Seulement {len(hist_events)} événements historiques disponibles "
                  f"(demandé {n_hist}).", file=sys.stderr)
            n_hist = len(hist_events)

    syn_events = []
    if n_syn:
        factory = SyntheticFactory(orders, items_by_order, pay_by_order, rng)
        syn_events = [factory.make() for _ in range(n_syn)]

    total = len(hist_events) + len(syn_events)
    syn_positions = set(rng.sample(range(total), len(syn_events))) if syn_events else set()
    hi = si = 0
    for pos in range(total):
        if pos in syn_positions:
            plan.append({"kind": "synthetic", "event": syn_events[si]}); si += 1
        else:
            plan.append({"kind": "historical", "event": hist_events[hi]}); hi += 1

    base = (hist_events or syn_events or [None])[0]
    # Doublons : ré-émission d'événements déjà planifiés (même event_id / même order_id)
    if args.inject_duplicates and plan:
        picks = rng.sample(range(len(plan)), min(args.inject_duplicates, len(plan)))
        for p in sorted(picks):
            dup = {"kind": "duplicate", "event": plan[p]["event"]}
            at = min(len(plan), p + rng.randint(1, 20))
            plan.insert(at, dup)
    # Invalides
    if args.inject_invalid and base:
        for i in range(args.inject_invalid):
            key, raw, kind = make_invalid(i, base)
            plan.insert(rng.randint(0, len(plan)), {"kind": f"invalid:{kind}", "raw": (key, raw)})
    return plan


# ----------------------------------------------------------------------------- émission
def main():
    ap = argparse.ArgumentParser(description="Producteur Kafka d'événements de commande Olist",
                                 formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:29092"))
    ap.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "orders.events"))
    ap.add_argument("--data-dir", default=os.getenv("OLIST_DATA_DIR", "data/olist"))
    ap.add_argument("--source", choices=["historical", "synthetic", "mixed"], default="historical")
    ap.add_argument("--population", choices=["all", "labelled", "in_flight"], default="all",
                    help="historique : toutes les commandes / livrées avec dates / en cours (sans issue connue)")
    ap.add_argument("--mode", choices=["chronological", "random"], default="chronological",
                    help="ordre de rejeu de l'historique")
    ap.add_argument("--count", type=int, default=1000, help="nombre d'événements (0 = tout l'historique restant)")
    ap.add_argument("--skip", type=int, default=0, help="ignorer les N premières commandes (reprise d'un rejeu)")
    ap.add_argument("--rate", type=float, default=200.0, help="événements/seconde (0 = au maximum)")
    ap.add_argument("--synthetic-ratio", type=float, default=0.3, help="part de synthétiques si --source mixed")
    ap.add_argument("--inject-invalid", type=int, default=0, help="N messages invalides (test qualité)")
    ap.add_argument("--inject-duplicates", type=int, default=0, help="N doublons (test déduplication)")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--dry-run", action="store_true", help="n'envoie rien : affiche les événements")
    ap.add_argument("--print", dest="n_print", type=int, default=2, help="nb d'événements affichés en dry-run")
    args = ap.parse_args()

    rng = random.Random(args.seed)
    t0 = time.time()
    print(f"[INFO] Chargement des données Olist depuis {args.data_dir} ...", flush=True)
    orders, items_by_order, pay_by_order, _ = load_reference(args.data_dir)
    plan = build_plan(args, orders, items_by_order, pay_by_order, rng)
    kinds = Counter(p["kind"] for p in plan)
    print(f"[INFO] Plan prêt : {len(plan)} messages en {time.time() - t0:.1f}s -> {dict(kinds)}", flush=True)

    if args.dry_run:
        for p in plan[: args.n_print]:
            ev = dict(p["event"]) if "event" in p else None
            if ev is not None:
                ev["produced_at"] = iso(utcnow())
                print(json.dumps(ev, indent=2, ensure_ascii=False))
            else:
                print("RAW:", p["raw"])
        return 0

    from confluent_kafka import Producer  # import tardif : le dry-run n'en a pas besoin

    stats = {"delivered": 0, "failed": 0}
    per_partition = Counter()

    def on_delivery(err, msg):
        if err is not None:
            stats["failed"] += 1
            print(f"[ERREUR] livraison : {err}", file=sys.stderr)
        else:
            stats["delivered"] += 1
            per_partition[msg.partition()] += 1

    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "enable.idempotence": True,          # pas de doublon dû aux retries du producteur
        "acks": "all",
        "compression.type": "lz4",
        "linger.ms": 20,
        "client.id": "olist-producer",
    })

    interval = 1.0 / args.rate if args.rate > 0 else 0.0
    start = time.time()
    for i, p in enumerate(plan):
        if interval:
            delay = start + i * interval - time.time()
            if delay > 0:
                time.sleep(delay)
        if "event" in p:
            ev = dict(p["event"])
            ev["produced_at"] = iso(utcnow())
            key, value = ev["order_id"], json.dumps(ev, separators=(",", ":"), ensure_ascii=False)
        else:
            key, value = p["raw"]
        while True:
            try:
                producer.produce(args.topic, key=key.encode(), value=value.encode(), on_delivery=on_delivery)
                break
            except BufferError:
                producer.poll(0.2)
        producer.poll(0)
        if (i + 1) % 1000 == 0:
            print(f"[INFO] {i + 1}/{len(plan)} envoyés", flush=True)

    remaining = producer.flush(60)
    elapsed = time.time() - start
    summary = {
        "topic": args.topic, "bootstrap": args.bootstrap, "messages": len(plan),
        "by_kind": dict(kinds), "delivered": stats["delivered"], "failed": stats["failed"],
        "not_flushed": remaining, "elapsed_s": round(elapsed, 2),
        "effective_rate_per_s": round(len(plan) / elapsed, 1) if elapsed else None,
        "messages_per_partition": dict(sorted(per_partition.items())),
    }
    print("[RÉSUMÉ] " + json.dumps(summary, ensure_ascii=False))
    return 0 if stats["failed"] == 0 and remaining == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
