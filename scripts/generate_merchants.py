#!/usr/bin/env python3
"""
Générateur du référentiel statique merchants.json (300 commerçants marocains).
Chaque ligne est un objet JSON (format JSONL) prêt pour Spark.
"""
import argparse
import json
import random
from pathlib import Path

CITIES = {
    "Casablanca": (33.5731, -7.5898),
    "Rabat": (34.0209, -6.8416),
    "Marrakech": (31.6295, -7.9811),
    "Fès": (34.0181, -5.0078),
    "Tanger": (35.7595, -5.8340),
    "Agadir": (30.4278, -9.5981),
    "Meknès": (33.8935, -5.5473),
    "Oujda": (34.6814, -1.9086),
    "Kénitra": (34.2610, -6.5802),
    "Tétouan": (35.5889, -5.3626),
}

CATEGORIES = {
    "épicerie": ["Hanout Al Baraka", "Épicerie Atlas", "Mini Market Nour", "Marché Central", "Boulangerie Amine"],
    "carburant": ["Station Afriquia", "Station TotalEnergies", "Station Shell", "Station Winxo", "Station Ola"],
    "télécom": ["Boutique Maroc Telecom", "Agence Orange", "Espace Inwi", "Point Recharge Pro", "Télécom Express"],
    "restauration": ["Café Maure", "Snack Medina", "Restaurant Darna", "Pizzeria Bella", "Grillades Rif"],
    "pharmacie": ["Pharmacie Pasteur", "Pharmacie Centrale", "Pharmacie Al Amal", "Pharmacie Ibn Sina", "Pharmacie Atlas"],
    "e-commerce": ["SoukDigital.ma", "MarocShop", "LivraisonExpress", "TechStore.ma", "ModaCasa.ma"],
    "transport": ["Navette Express", "TaxiPay", "Gare CTM", "ONCF Billetterie", "VTC Atlas"],
    "habillement": ["Boutique Caftan", "Mode Tanger", "Chaussures Amal", "Prêt-à-Porter Oasis", "Textile Fès"],
}


def generate_merchants(count: int = 300, seed: int = 42) -> list[dict]:
    rng = random.Random(seed)
    city_names = list(CITIES.keys())
    cat_names = list(CATEGORIES.keys())
    merchants = []

    for i in range(1, count + 1):
        city = rng.choice(city_names)
        base_lat, base_lon = CITIES[city]
        category = rng.choice(cat_names)
        brand = rng.choice(CATEGORIES[category])
        merchants.append({
            "merchant_id": f"M-{i:03d}",
            "name": f"{brand} {city} #{i:03d}",
            "city": city,
            "category": category,
            "latitude": round(base_lat + rng.uniform(-0.08, 0.08), 6),
            "longitude": round(base_lon + rng.uniform(-0.08, 0.08), 6),
        })
    return merchants


def main() -> None:
    parser = argparse.ArgumentParser(description="Génère le fichier merchants.json (300 lignes).")
    parser.add_argument("--count", type=int, default=300, help="Nombre de commerçants à générer.")
    parser.add_argument("--seed", type=int, default=42, help="Graine aléatoire pour reproductibilité.")
    parser.add_argument("--output", type=Path, default=Path("data/merchants.json"), help="Chemin du fichier de sortie.")
    args = parser.parse_args()

    args.output.parent.mkdir(parents=True, exist_ok=True)
    merchants = generate_merchants(args.count, args.seed)
    with args.output.open("w", encoding="utf-8") as f:
        for m in merchants:
            f.write(json.dumps(m, ensure_ascii=False) + "\n")

    print(f"OK : {len(merchants)} commerçants écrits dans {args.output}")


if __name__ == "__main__":
    main()
