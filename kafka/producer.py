#!/usr/bin/env python3

import argparse
import csv
import json
import sys
import time

from datetime import datetime
from pathlib import Path
from kafka import KafkaProducer
from kafka.errors import KafkaError


def charger_commandes(source):
    """Charge et trie les commandes selon leur date de création."""

    chemin = Path(source)

    if not chemin.is_file():
        raise FileNotFoundError(f"Fichier introuvable : {chemin}")

    commandes = []

    with chemin.open("r", encoding="utf-8-sig", newline="") as fichier:
        lecteur = csv.DictReader(fichier)

        colonnes = {
            "order_id",
            "customer_id",
            "order_purchase_timestamp"
        }

        if not colonnes.issubset(set(lecteur.fieldnames or [])):
            raise ValueError("Le CSV ne contient pas toutes les colonnes requises.")

        for ligne in lecteur:
            if not all(ligne.get(c) for c in colonnes):
                continue

            try:
                date = datetime.fromisoformat(
                    ligne["order_purchase_timestamp"].strip()
                )
            except ValueError:
                continue

            commandes.append((date, ligne))

    commandes.sort(key=lambda element: element[0])

    return commandes


def construire_evenement(date, commande):
    """Transforme une commande Olist en événement JSON."""

    order_id = commande["order_id"].strip()

    return {
        "event_id": f"evt-{order_id}",
        "order_id": order_id,
        "customer_id": commande["customer_id"].strip(),
        "event_type": "order_created",
        "order_purchase_timestamp": date.isoformat(),
        "event_timestamp": date.isoformat(),
        "source": "olist_simulator"
    }


def produire(args):
    commandes = charger_commandes(args.source)

    if args.limit is not None:
        commandes = commandes[:args.limit]

    if not commandes:
        print("Aucune commande valide à envoyer.")
        return

    print("===== PRODUCTEUR KAFKA OLIST =====")
    print(f"Broker       : {args.bootstrap}")
    print(f"Topic        : {args.topic}")
    print(f"Source       : {args.source}")
    print(f"Événements   : {len(commandes)}")
    print(f"Vitesse      : {args.speed} événement(s)/seconde")
    print("Clé Kafka    : order_id")
    print("----------------------------------")

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(
            value, ensure_ascii=False
        ).encode("utf-8")
    )

    envoyes = 0
    erreurs = 0
    debut = time.monotonic()
    intervalle = 1.0 / args.speed

    try:
        for index, (date, commande) in enumerate(commandes):
            evenement = construire_evenement(date, commande)

            try:
                resultat = producer.send(
                    args.topic,
                    key=evenement["order_id"],
                    value=evenement
                ).get(timeout=30)

                envoyes += 1

                if envoyes <= 3 or envoyes % 50 == 0:
                    print(
                        f"[OK] {envoyes} | "
                        f"order_id={evenement['order_id']} | "
                        f"partition={resultat.partition} | "
                        f"offset={resultat.offset}"
                    )

            except (KafkaError, Exception) as erreur:
                erreurs += 1
                print(
                    f"[ERREUR] {evenement['order_id']} : {erreur}",
                    file=sys.stderr
                )

            prochaine_emission = debut + (index + 1) * intervalle
            attente = prochaine_emission - time.monotonic()

            if attente > 0:
                time.sleep(attente)

    finally:
        producer.flush()
        producer.close()

    duree = time.monotonic() - debut

    print("\n===== BILAN DE PRODUCTION =====")
    print(f"Événements envoyés : {envoyes}")
    print(f"Échecs             : {erreurs}")
    print(f"Durée              : {duree:.2f} secondes")
    print(f"Débit moyen        : {envoyes / duree:.2f} événement(s)/s")


def main():
    parser = argparse.ArgumentParser(
        description="Producteur Python des événements historiques Olist vers Kafka."
    )

    parser.add_argument(
        "--source",
        default="data/raw/olist_orders_dataset.csv",
        help="Chemin du fichier CSV Olist."
    )

    parser.add_argument(
        "--bootstrap",
        default="localhost:9094",
        help="Adresse du broker Kafka."
    )

    parser.add_argument(
        "--topic",
        default="olist-orders",
        help="Topic Kafka cible."
    )

    parser.add_argument(
        "--speed",
        type=float,
        default=2,
        help="Nombre d'événements par seconde."
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Nombre maximal d'événements à envoyer."
    )

    args = parser.parse_args()

    if args.speed <= 0:
        parser.error("--speed doit être supérieur à zéro.")

    if args.limit is not None and args.limit <= 0:
        parser.error("--limit doit être supérieur à zéro.")

    try:
        produire(args)
    except Exception as erreur:
        print(f"Échec du producteur : {erreur}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
