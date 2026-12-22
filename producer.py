#!/usr/bin/env python3
"""
Générateur d'événements de transactions SahlPay.ma.

Modes supportés :
  1) Batch (fichier JSONL) :
     python producer.py --mode file --n 50000 --output data/transactions_history.jsonl
  2) Temps réel (Apache Kafka) :
     python producer.py --mode kafka --rate 20 --bootstrap-servers localhost:9094 --topic transactions

Cas réels simulés volontairement (conformément au cahier des charges) :
  - ~5 % d'événements en retard (jusqu'à 15 minutes, téléphone hors réseau)
  - ~2 % de doublons (même tx_id et même status)
  - Scénarios de fraude injectés (enregistrés dans data/fraud_ground_truth.json) :
      * appareils partagés par de nombreux comptes (shared_device)
      * transferts circulaires A -> B -> C -> A (cycle)
      * comptes collecteurs recevant de nombreux petits virements (collector)
"""
from __future__ import annotations

import argparse
import json
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

CITIES = [
    "Casablanca", "Rabat", "Marrakech", "Fès", "Tanger",
    "Agadir", "Meknès", "Oujda", "Kénitra", "Tétouan",
]
CITY_WEIGHTS = [0.28, 0.16, 0.13, 0.10, 0.10, 0.08, 0.05, 0.04, 0.03, 0.03]

CHANNELS = ["APP", "QR", "USSD"]
CHANNEL_WEIGHTS_P2M = [0.25, 0.65, 0.10]
CHANNEL_WEIGHTS_P2P = [0.75, 0.10, 0.15]

STATUSES = ["INITIATED", "AUTHORIZED", "COMPLETED", "REJECTED", "REVERSED"]
STATUS_WEIGHTS = [0.10, 0.10, 0.67, 0.09, 0.04]

LATE_EVENT_PROB = 0.05        # ~5 % d'événements en retard (jusqu'à 15 min)
DUPLICATE_EVENT_PROB = 0.02   # ~2 % de doublons (même tx_id et même status)


def load_merchants(merchants_path: Path) -> list[dict]:
    if not merchants_path.exists():
        raise FileNotFoundError(
            f"Référentiel introuvable : {merchants_path}. "
            "Lancez d'abord scripts/generate_merchants.py."
        )
    merchants = []
    with merchants_path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                merchants.append(json.loads(line))
    return merchants


def format_iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def build_fraud_scenarios(rng: random.Random) -> dict:
    """Construit des scénarios de fraude reproductibles et documentés."""
    shared_devices = [
        {
            "device_id": "D-FRAUD01",
            "wallets": [f"W-900{i:02d}" for i in range(1, 11)],  # 10 comptes
            "city": "Casablanca",
        },
        {
            "device_id": "D-FRAUD02",
            "wallets": [f"W-901{i:02d}" for i in range(1, 9)],   # 8 comptes
            "city": "Rabat",
        },
        {
            "device_id": "D-FRAUD03",
            "wallets": [f"W-902{i:02d}" for i in range(1, 8)],   # 7 comptes
            "city": "Tanger",
        },
    ]

    circular_rings = [
        {"wallets": ["W-91001", "W-91002", "W-91003"], "city": "Casablanca"},
        {"wallets": ["W-91011", "W-91012", "W-91013"], "city": "Marrakech"},
        {"wallets": ["W-91021", "W-91022", "W-91023"], "city": "Fès"},
        {"wallets": ["W-91031", "W-91032", "W-91033"], "city": "Rabat"},
    ]

    collectors = [
        {
            "wallet_id": "W-92001",
            "senders": [f"W-93{i:03d}" for i in range(1, 31)],   # 30 petits virements
            "city": "Casablanca",
        },
        {
            "wallet_id": "W-92002",
            "senders": [f"W-94{i:03d}" for i in range(1, 26)],   # 25 petits virements
            "city": "Agadir",
        },
        {
            "wallet_id": "W-92003",
            "senders": [f"W-95{i:03d}" for i in range(1, 23)],   # 22 petits virements
            "city": "Oujda",
        },
    ]

    return {
        "shared_devices": shared_devices,
        "circular_rings": circular_rings,
        "collectors": collectors,
        "generated_at": format_iso(datetime.now(timezone.utc)),
        "seed": rng.getstate()[1][0],
    }


def generate_normal_event(
    rng: random.Random,
    tx_counter: int,
    base_time: datetime,
    merchants: list[dict],
    wallet_pool: list[str],
    wallet_device: dict[str, str],
) -> dict:
    is_p2m = rng.random() < 0.62
    payer = rng.choice(wallet_pool)
    device = wallet_device[payer]

    if is_p2m:
        merchant = rng.choice(merchants)
        payee = merchant["merchant_id"]
        city = merchant["city"]
        tx_type = "P2M"
        channel = rng.choices(CHANNELS, weights=CHANNEL_WEIGHTS_P2M, k=1)[0]
    else:
        payee = rng.choice(wallet_pool)
        while payee == payer:
            payee = rng.choice(wallet_pool)
        city = rng.choices(CITIES, weights=CITY_WEIGHTS, k=1)[0]
        tx_type = "P2P"
        channel = rng.choices(CHANNELS, weights=CHANNEL_WEIGHTS_P2P, k=1)[0]

    # Distribution réaliste des montants (micro, standard, élevé)
    bucket = rng.random()
    if bucket < 0.25:
        amount = round(rng.uniform(5.0, 49.5), 2)
    elif bucket < 0.90:
        amount = round(rng.uniform(50.0, 1990.0), 2)
    else:
        amount = round(rng.uniform(2005.0, 8500.0), 2)

    status = rng.choices(STATUSES, weights=STATUS_WEIGHTS, k=1)[0]

    # Simulation de retard (~5 % jusqu'à 15 minutes)
    if rng.random() < LATE_EVENT_PROB:
        delay_seconds = rng.randint(60, 900)  # 1 à 15 min (certains > 10 min pour tester le watermark)
        if rng.random() < 0.4:
            delay_seconds = rng.randint(660, 900)  # 11 à 15 min garantis
        event_dt = base_time - timedelta(seconds=delay_seconds)
    else:
        event_dt = base_time - timedelta(seconds=rng.randint(0, 5))

    return {
        "tx_id": f"TX-{tx_counter:08d}",
        "type": tx_type,
        "payer_wallet": payer,
        "payee_id": payee,
        "device_id": device,
        "city": city,
        "channel": channel,
        "status": status,
        "amount_mad": amount,
        "event_time": format_iso(event_dt),
    }


def generate_fraud_events(
    rng: random.Random,
    scenarios: dict,
    start_counter: int,
    base_time: datetime,
    merchants: list[dict],
) -> tuple[list[dict], int]:
    """Génère les événements correspondant aux scénarios de fraude injectés."""
    events: list[dict] = []
    counter = start_counter

    # 1) Appareils partagés : plusieurs comptes distincts utilisent le même device_id
    for sd in scenarios["shared_devices"]:
        dev = sd["device_id"]
        city = sd["city"]
        for w in sd["wallets"]:
            for _ in range(rng.randint(2, 4)):
                counter += 1
                merchant = rng.choice(merchants)
                events.append({
                    "tx_id": f"TX-{counter:08d}",
                    "type": "P2M",
                    "payer_wallet": w,
                    "payee_id": merchant["merchant_id"],
                    "device_id": dev,
                    "city": city,
                    "channel": "APP",
                    "status": "COMPLETED",
                    "amount_mad": round(rng.uniform(80.0, 950.0), 2),
                    "event_time": format_iso(base_time - timedelta(seconds=rng.randint(10, 1800))),
                })

    # 2) Transferts circulaires A -> B -> C -> A
    for ring in scenarios["circular_rings"]:
        a, b, c = ring["wallets"]
        city = ring["city"]
        ring_base = base_time - timedelta(minutes=rng.randint(5, 40))
        amount = round(rng.uniform(1200.0, 3500.0), 2)
        for hop_idx, (src, dst) in enumerate([(a, b), (b, c), (c, a)]):
            counter += 1
            events.append({
                "tx_id": f"TX-{counter:08d}",
                "type": "P2P",
                "payer_wallet": src,
                "payee_id": dst,
                "device_id": f"D-RING{src[-3:]}",
                "city": city,
                "channel": "APP",
                "status": "COMPLETED",
                "amount_mad": round(amount - hop_idx * 15.0, 2),
                "event_time": format_iso(ring_base + timedelta(seconds=hop_idx * 45)),
            })

    # 3) Comptes collecteurs recevant de nombreux petits virements (smurfing / mules)
    for col in scenarios["collectors"]:
        target = col["wallet_id"]
        city = col["city"]
        for sender in col["senders"]:
            counter += 1
            events.append({
                "tx_id": f"TX-{counter:08d}",
                "type": "P2P",
                "payer_wallet": sender,
                "payee_id": target,
                "device_id": f"D-COL{sender[-4:]}",
                "city": city,
                "channel": rng.choice(["APP", "USSD"]),
                "status": "COMPLETED",
                "amount_mad": round(rng.uniform(15.0, 48.0), 2),
                "event_time": format_iso(base_time - timedelta(seconds=rng.randint(5, 2400))),
            })

    return events, counter


def run_file_mode(args: argparse.Namespace) -> None:
    rng = random.Random(args.seed)
    merchants = load_merchants(args.merchants)

    num_wallets = max(500, args.n // 25)
    wallet_pool = [f"W-{10000 + i}" for i in range(num_wallets)]
    wallet_device = {w: f"D-{rng.randint(0x100000, 0xFFFFFF):06x}" for w in wallet_pool}

    scenarios = build_fraud_scenarios(rng)
    end_time = datetime(2026, 11, 15, 18, 0, 0, tzinfo=timezone.utc)
    start_time = end_time - timedelta(hours=6)
    total_seconds = int((end_time - start_time).total_seconds())

    fraud_events, _ = generate_fraud_events(rng, scenarios, args.n + 1000, end_time, merchants)
    target_normal = max(1, args.n - len(fraud_events))

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.ground_truth.parent.mkdir(parents=True, exist_ok=True)

    recent_events: list[dict] = []
    late_count = 0
    dup_count = 0
    written = 0

    with args.output.open("w", encoding="utf-8") as f:
        for i in range(1, target_normal + 1):
            offset = int((i / target_normal) * total_seconds)
            base_dt = start_time + timedelta(seconds=offset)
            ev = generate_normal_event(rng, i, base_dt, merchants, wallet_pool, wallet_device)
            ev_dt = datetime.fromisoformat(ev["event_time"].replace("Z", "+00:00"))
            if (base_dt - ev_dt).total_seconds() >= 60:
                late_count += 1

            f.write(json.dumps(ev, ensure_ascii=False) + "\n")
            written += 1

            if len(recent_events) < 200:
                recent_events.append(ev)
            else:
                recent_events[rng.randrange(len(recent_events))] = ev

            # Injection de ~2 % de doublons (même tx_id et même status)
            if rng.random() < DUPLICATE_EVENT_PROB and recent_events:
                dup = dict(rng.choice(recent_events))
                f.write(json.dumps(dup, ensure_ascii=False) + "\n")
                dup_count += 1
                written += 1

        # Injection des scénarios de fraude
        for ev in fraud_events:
            f.write(json.dumps(ev, ensure_ascii=False) + "\n")
            written += 1

    with args.ground_truth.open("w", encoding="utf-8") as f:
        json.dump(scenarios, f, ensure_ascii=False, indent=2)

    print(
        f"OK : {written} événements écrits dans {args.output}\n"
        f"  - Normaux         : {target_normal}\n"
        f"  - En retard       : {late_count} ({100.0 * late_count / target_normal:.2f} %)\n"
        f"  - Doublons        : {dup_count} ({100.0 * dup_count / target_normal:.2f} %)\n"
        f"  - Fraude injectée : {len(fraud_events)} événements\n"
        f"  - Vérité terrain  : {args.ground_truth}"
    )


def run_kafka_mode(args: argparse.Namespace) -> None:
    try:
        from kafka import KafkaProducer
    except ImportError as exc:
        print(
            "Erreur : 'kafka-python-ng' (ou 'kafka-python') est requis pour --mode kafka.\n"
            "Installez-le avec : pip install kafka-python-ng",
            file=sys.stderr,
        )
        raise SystemExit(1) from exc

    rng = random.Random(args.seed)
    merchants = load_merchants(args.merchants)

    wallet_pool = [f"W-{10000 + i}" for i in range(800)]
    wallet_device = {w: f"D-{rng.randint(0x100000, 0xFFFFFF):06x}" for w in wallet_pool}
    scenarios = build_fraud_scenarios(rng)

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers.split(","),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
    )

    interval = 1.0 / max(args.rate, 0.1)
    tx_counter = int(time.time()) % 1_000_000 * 10
    recent_events: list[dict] = []
    sent = 0
    fraud_injected = False
    start_ts = time.monotonic()

    print(
        f"Publication vers Kafka ({args.bootstrap_servers}) topic='{args.topic}' "
        f"à ~{args.rate} événements/s (Ctrl+C pour arrêter)..."
    )

    try:
        while True:
            if args.duration > 0 and (time.monotonic() - start_ts) >= args.duration:
                break

            now = datetime.now(timezone.utc)
            tx_counter += 1
            ev = generate_normal_event(rng, tx_counter, now, merchants, wallet_pool, wallet_device)
            producer.send(args.topic, key=ev["city"], value=ev)
            sent += 1

            if len(recent_events) < 200:
                recent_events.append(ev)
            else:
                recent_events[rng.randrange(len(recent_events))] = ev

            if rng.random() < DUPLICATE_EVENT_PROB and recent_events:
                dup = dict(rng.choice(recent_events))
                producer.send(args.topic, key=dup["city"], value=dup)
                sent += 1

            # Injecter les scénarios de fraude une première fois après 50 événements
            if not fraud_injected and sent >= 50:
                fraud_events, tx_counter = generate_fraud_events(rng, scenarios, tx_counter + 1, now, merchants)
                for fev in fraud_events:
                    producer.send(args.topic, key=fev["city"], value=fev)
                    sent += 1
                fraud_injected = True
                print(f"[INFO] {len(fraud_events)} événements de scénarios suspects injectés.")

            if sent % max(1, int(args.rate * 5)) == 0:
                producer.flush()
                print(f"[INFO] {sent} événements envoyés (dernier: {ev['tx_id']} {ev['city']} {ev['status']} {ev['event_time']})")

            time.sleep(interval)
    except KeyboardInterrupt:
        print("\nArrêt demandé par l'utilisateur.")
    finally:
        producer.flush()
        producer.close()
        print(f"Producteur fermé. Total envoyé : {sent} événements.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Générateur de transactions SahlPay.ma")
    parser.add_argument("--mode", choices=["file", "kafka"], required=True, help="Mode d'exécution.")
    parser.add_argument("--merchants", type=Path, default=Path("data/merchants.json"), help="Chemin vers merchants.json.")
    parser.add_argument("--seed", type=int, default=42, help="Graine aléatoire.")

    # Options mode file
    parser.add_argument("--n", type=int, default=50000, help="Nombre cible d'événements (mode file).")
    parser.add_argument("--output", type=Path, default=Path("data/transactions_history.jsonl"), help="Fichier JSONL de sortie.")
    parser.add_argument("--ground-truth", type=Path, default=Path("data/fraud_ground_truth.json"), help="Fichier vérité terrain fraude.")

    # Options mode kafka
    parser.add_argument("--bootstrap-servers", default="localhost:9094", help="Adresse broker Kafka.")
    parser.add_argument("--topic", default="transactions", help="Nom du topic Kafka.")
    parser.add_argument("--rate", type=float, default=20.0, help="Événements par seconde (mode kafka).")
    parser.add_argument("--duration", type=int, default=0, help="Durée en secondes (0 = infini).")

    args = parser.parse_args()
    if args.mode == "file":
        run_file_mode(args)
    else:
        run_kafka_mode(args)


if __name__ == "__main__":
    main()
