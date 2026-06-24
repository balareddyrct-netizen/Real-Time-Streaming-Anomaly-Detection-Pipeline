"""
Transaction Event Generator
=============================
Simulates realistic financial transactions with configurable
anomaly injection for fraud detection testing.
"""

import random
import uuid
from datetime import datetime, timezone
from faker import Faker

fake = Faker()

# Realistic merchant data
MERCHANTS = {
    "Electronics": [
        ("MERCH-E001", "TechZone Electronics"),
        ("MERCH-E002", "Digital World"),
        ("MERCH-E003", "GadgetPro Store"),
        ("MERCH-E004", "ByteShop Online"),
    ],
    "Groceries": [
        ("MERCH-G001", "FreshMart"),
        ("MERCH-G002", "GreenGrocer"),
        ("MERCH-G003", "DailyEssentials"),
    ],
    "Restaurants": [
        ("MERCH-R001", "Urban Kitchen"),
        ("MERCH-R002", "Pasta Palace"),
        ("MERCH-R003", "Sushi Express"),
        ("MERCH-R004", "Coffee Corner"),
    ],
    "Travel": [
        ("MERCH-T001", "SkyHigh Airlines"),
        ("MERCH-T002", "StayWell Hotels"),
        ("MERCH-T003", "RideShare Global"),
    ],
    "Entertainment": [
        ("MERCH-N001", "StreamFlix"),
        ("MERCH-N002", "GameVault"),
        ("MERCH-N003", "BookWorm Digital"),
    ],
    "Healthcare": [
        ("MERCH-H001", "QuickPharmacy"),
        ("MERCH-H002", "HealthFirst Clinic"),
    ],
    "Fuel": [
        ("MERCH-F001", "PetroStation"),
        ("MERCH-F002", "GreenFuel"),
    ],
}

ALL_MERCHANTS = []
MERCHANT_CATEGORIES = []
for category, merchants in MERCHANTS.items():
    for merchant in merchants:
        ALL_MERCHANTS.append((*merchant, category))
    MERCHANT_CATEGORIES.append(category)

# Transaction amount distributions per category (mean, std_dev)
AMOUNT_DISTRIBUTIONS = {
    "Electronics": (150.0, 120.0),
    "Groceries": (45.0, 25.0),
    "Restaurants": (35.0, 20.0),
    "Travel": (350.0, 250.0),
    "Entertainment": (15.0, 10.0),
    "Healthcare": (75.0, 50.0),
    "Fuel": (55.0, 20.0),
}

CURRENCIES = ["USD", "EUR", "GBP", "CAD", "AUD", "JPY", "INR"]
CURRENCY_WEIGHTS = [0.40, 0.20, 0.10, 0.08, 0.07, 0.08, 0.07]

CARD_TYPES = ["VISA", "MASTERCARD", "AMEX", "DISCOVER"]
CARD_WEIGHTS = [0.40, 0.35, 0.15, 0.10]

TRANSACTION_TYPES = ["PURCHASE", "REFUND", "TRANSFER", "WITHDRAWAL"]
TRANSACTION_TYPE_WEIGHTS = [0.80, 0.05, 0.10, 0.05]

COUNTRIES = ["US", "GB", "DE", "FR", "CA", "AU", "JP", "IN", "BR", "MX",
             "ES", "IT", "NL", "SE", "KR", "SG", "AE", "CH", "NO", "DK"]


class UserProfile:
    """Persistent profile for a simulated user with spending patterns."""

    def __init__(self, user_id: str):
        self.user_id = user_id
        self.home_country = random.choice(COUNTRIES[:10])
        self.card_type = random.choices(CARD_TYPES, weights=CARD_WEIGHTS, k=1)[0]
        self.card_last_four = f"{random.randint(1000, 9999)}"
        self.preferred_currency = random.choices(CURRENCIES, weights=CURRENCY_WEIGHTS, k=1)[0]
        self.avg_transaction = random.gauss(80, 40)
        self.preferred_merchants = random.sample(
            ALL_MERCHANTS, k=min(5, len(ALL_MERCHANTS))
        )


class TransactionGenerator:
    """Generates realistic financial transactions with configurable anomaly injection."""

    def __init__(self, num_users: int = 100, anomaly_rate: float = 0.05):
        self.num_users = num_users
        self.anomaly_rate = anomaly_rate
        self.user_profiles: dict[str, UserProfile] = {}
        self._total_events = 0
        self._anomaly_events = 0

        # Pre-create user profiles
        for i in range(num_users):
            uid = f"USER-{i:04d}"
            self.user_profiles[uid] = UserProfile(uid)

    def _get_profile(self, user_id: str) -> UserProfile:
        if user_id not in self.user_profiles:
            self.user_profiles[user_id] = UserProfile(user_id)
        return self.user_profiles[user_id]

    def generate_event(self) -> dict:
        """Generate a single transaction event, occasionally injecting anomalies."""
        self._total_events += 1

        if random.random() < self.anomaly_rate:
            return self._generate_anomalous_event()

        return self._generate_normal_event()

    def _generate_normal_event(self) -> dict:
        """Generate a normal-looking transaction."""
        user_id = f"USER-{random.randint(0, self.num_users - 1):04d}"
        profile = self._get_profile(user_id)

        merchant = random.choice(profile.preferred_merchants)
        merchant_id, merchant_name, category = merchant[0], merchant[1], merchant[2]

        # Amount based on category distribution
        mean, std = AMOUNT_DISTRIBUTIONS.get(category, (50.0, 30.0))
        amount = max(0.01, round(random.gauss(mean, std), 2))

        txn_type = random.choices(
            TRANSACTION_TYPES, weights=TRANSACTION_TYPE_WEIGHTS, k=1
        )[0]

        is_international = random.random() < 0.15
        geo_country = (
            random.choice([c for c in COUNTRIES if c != profile.home_country])
            if is_international
            else profile.home_country
        )

        return {
            "transaction_id": str(uuid.uuid4()),
            "user_id": user_id,
            "amount": amount,
            "currency": profile.preferred_currency,
            "merchant_id": merchant_id,
            "merchant_name": merchant_name,
            "merchant_category": category,
            "card_type": profile.card_type,
            "card_last_four": profile.card_last_four,
            "timestamp": int(datetime.now(timezone.utc).timestamp() * 1000),
            "ip_address": fake.ipv4_public(),
            "geo_country": geo_country,
            "geo_city": fake.city(),
            "is_international": is_international,
            "transaction_type": txn_type,
            "status": "COMPLETED",
        }

    def _generate_anomalous_event(self) -> dict:
        """Generate a fraudulent/anomalous transaction."""
        self._anomaly_events += 1
        anomaly_type = random.choices(
            ["velocity", "high_value", "geo_velocity", "unusual_hours"],
            weights=[0.30, 0.30, 0.25, 0.15],
            k=1,
        )[0]

        if anomaly_type == "velocity":
            return self._generate_velocity_fraud()
        elif anomaly_type == "high_value":
            return self._generate_high_value()
        elif anomaly_type == "geo_velocity":
            return self._generate_geo_velocity()
        else:
            return self._generate_unusual_hours()

    def _generate_velocity_fraud(self) -> dict:
        """Velocity fraud: rapid repeated transactions from same user."""
        fraud_user = f"USER-{random.randint(0, 20):04d}"
        profile = self._get_profile(fraud_user)
        event = self._build_base_event(fraud_user, profile)
        event["amount"] = round(random.uniform(10, 200), 2)
        return event

    def _generate_high_value(self) -> dict:
        """High-value: suspiciously large single transaction."""
        user_id = f"USER-{random.randint(0, self.num_users - 1):04d}"
        profile = self._get_profile(user_id)
        event = self._build_base_event(user_id, profile)
        event["amount"] = round(random.uniform(10000, 50000), 2)
        event["merchant_category"] = random.choice(["Electronics", "Travel"])
        return event

    def _generate_geo_velocity(self) -> dict:
        """Geo-velocity: same user transacting from distant countries rapidly."""
        geo_user = f"USER-{random.randint(0, 15):04d}"
        profile = self._get_profile(geo_user)
        event = self._build_base_event(geo_user, profile)
        # Force a country far from user's home
        distant = [c for c in COUNTRIES if c != profile.home_country]
        event["geo_country"] = random.choice(distant)
        event["is_international"] = True
        return event

    def _generate_unusual_hours(self) -> dict:
        """Unusual hours: transaction during 2-5 AM user local time."""
        user_id = f"USER-{random.randint(0, self.num_users - 1):04d}"
        profile = self._get_profile(user_id)
        event = self._build_base_event(user_id, profile)
        # Just flag by using current timestamp — the processor detects
        # based on configured hour range
        return event

    def _build_base_event(self, user_id: str, profile: UserProfile) -> dict:
        """Build a base transaction event for a user."""
        merchant = random.choice(ALL_MERCHANTS)

        return {
            "transaction_id": str(uuid.uuid4()),
            "user_id": user_id,
            "amount": round(random.gauss(80, 40), 2),
            "currency": profile.preferred_currency,
            "merchant_id": merchant[0],
            "merchant_name": merchant[1],
            "merchant_category": merchant[2],
            "card_type": profile.card_type,
            "card_last_four": profile.card_last_four,
            "timestamp": int(datetime.now(timezone.utc).timestamp() * 1000),
            "ip_address": fake.ipv4_public(),
            "geo_country": profile.home_country,
            "geo_city": fake.city(),
            "is_international": False,
            "transaction_type": "PURCHASE",
            "status": "COMPLETED",
        }

    @property
    def stats(self) -> dict:
        return {
            "total_events": self._total_events,
            "anomaly_events": self._anomaly_events,
            "active_users": len(self.user_profiles),
        }
