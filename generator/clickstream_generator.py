"""
Clickstream Event Generator
============================
Simulates realistic e-commerce user browsing sessions with configurable
anomaly injection for bot detection testing.
"""

import random
import uuid
import time
from datetime import datetime, timezone
from faker import Faker

fake = Faker()

# Realistic e-commerce pages and products
PAGES = [
    "/", "/products", "/products/electronics", "/products/clothing",
    "/products/home-garden", "/products/books", "/products/sports",
    "/cart", "/checkout", "/account", "/search", "/deals", "/wishlist",
]

PRODUCT_CATEGORIES = {
    "electronics": [
        ("PROD-E001", "Wireless Headphones", 79.99),
        ("PROD-E002", "Smart Watch", 249.99),
        ("PROD-E003", "Laptop Stand", 34.99),
        ("PROD-E004", "USB-C Hub", 45.99),
        ("PROD-E005", "Mechanical Keyboard", 129.99),
        ("PROD-E006", "4K Monitor", 399.99),
        ("PROD-E007", "Bluetooth Speaker", 59.99),
        ("PROD-E008", "Webcam HD", 89.99),
    ],
    "clothing": [
        ("PROD-C001", "Cotton T-Shirt", 24.99),
        ("PROD-C002", "Running Shoes", 119.99),
        ("PROD-C003", "Denim Jacket", 79.99),
        ("PROD-C004", "Wool Sweater", 64.99),
        ("PROD-C005", "Casual Pants", 49.99),
    ],
    "home": [
        ("PROD-H001", "Coffee Maker", 149.99),
        ("PROD-H002", "Throw Blanket", 39.99),
        ("PROD-H003", "LED Desk Lamp", 29.99),
        ("PROD-H004", "Plant Pot Set", 22.99),
    ],
}

ALL_PRODUCTS = []
for cat_products in PRODUCT_CATEGORIES.values():
    ALL_PRODUCTS.extend(cat_products)

SEARCH_QUERIES = [
    "wireless headphones", "running shoes", "laptop bag", "coffee maker",
    "smart watch", "winter jacket", "desk lamp", "bluetooth speaker",
    "yoga mat", "water bottle", "backpack", "phone case",
    "gift ideas", "sale items", "new arrivals", "best sellers",
]

COUNTRIES = ["US", "GB", "DE", "FR", "CA", "AU", "JP", "IN", "BR", "MX",
             "ES", "IT", "NL", "SE", "KR", "SG"]

DEVICE_TYPES = ["DESKTOP", "MOBILE", "TABLET"]
DEVICE_WEIGHTS = [0.45, 0.45, 0.10]

USER_AGENTS = {
    "DESKTOP": [
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/125.0.0.0",
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_5) AppleWebKit/605.1.15 Safari/17.5",
        "Mozilla/5.0 (X11; Linux x86_64) Gecko/20100101 Firefox/126.0",
    ],
    "MOBILE": [
        "Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X) AppleWebKit/605.1.15 Mobile/15E148",
        "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 Chrome/125.0.0.0 Mobile",
        "Mozilla/5.0 (Linux; Android 14; Samsung Galaxy S24) AppleWebKit/537.36 Mobile",
    ],
    "TABLET": [
        "Mozilla/5.0 (iPad; CPU OS 17_5 like Mac OS X) AppleWebKit/605.1.15 Mobile/15E148",
        "Mozilla/5.0 (Linux; Android 14; Pixel Tablet) AppleWebKit/537.36 Chrome/125.0.0.0",
    ],
}

REFERRERS = [
    None, "https://www.google.com/search", "https://www.bing.com/search",
    "https://www.facebook.com/", "https://twitter.com/",
    "https://www.instagram.com/", "https://www.youtube.com/",
    "https://email.campaign.example.com/click",
]


class UserSession:
    """Simulates a single user's browsing session with realistic behavior."""

    def __init__(self, user_id: str):
        self.user_id = user_id
        self.session_id = str(uuid.uuid4())
        self.device_type = random.choices(DEVICE_TYPES, weights=DEVICE_WEIGHTS, k=1)[0]
        self.user_agent = random.choice(USER_AGENTS[self.device_type])
        self.ip_address = fake.ipv4_public()
        self.geo_country = random.choice(COUNTRIES)
        self.referrer = random.choice(REFERRERS)
        self.cart_items = []
        self.pages_viewed = 0
        self.max_pages = random.randint(5, 20)
        self.state = "browsing"  # browsing, shopping, checkout, done

    def generate_event(self) -> dict:
        """Generate the next event in this user's session based on realistic flow."""
        event_type, page_url, product_id, product_price, search_query = (
            self._next_action()
        )

        event = {
            "event_id": str(uuid.uuid4()),
            "user_id": self.user_id,
            "session_id": self.session_id,
            "event_type": event_type,
            "page_url": f"https://shop.example.com{page_url}",
            "product_id": product_id,
            "product_price": product_price,
            "search_query": search_query,
            "timestamp": int(datetime.now(timezone.utc).timestamp() * 1000),
            "user_agent": self.user_agent,
            "ip_address": self.ip_address,
            "geo_country": self.geo_country,
            "device_type": self.device_type,
            "referrer": self.referrer,
        }
        self.pages_viewed += 1
        return event

    def _next_action(self):
        """Determine the next action based on current session state."""
        product_id = None
        product_price = None
        search_query = None

        if self.state == "browsing":
            action = random.choices(
                ["PAGE_VIEW", "SEARCH", "ADD_TO_CART", "LOGIN"],
                weights=[0.50, 0.20, 0.20, 0.10],
                k=1,
            )[0]

            if action == "PAGE_VIEW":
                page_url = random.choice(PAGES)
                if "/products/" in page_url:
                    product = random.choice(ALL_PRODUCTS)
                    product_id = product[0]
                    product_price = product[2]
                    page_url = f"/products/{product_id}"
            elif action == "SEARCH":
                search_query = random.choice(SEARCH_QUERIES)
                page_url = f"/search?q={search_query.replace(' ', '+')}"
            elif action == "ADD_TO_CART":
                product = random.choice(ALL_PRODUCTS)
                product_id = product[0]
                product_price = product[2]
                self.cart_items.append(product)
                page_url = f"/products/{product_id}"
                self.state = "shopping"
            else:  # LOGIN
                page_url = "/account/login"

            return action, page_url, product_id, product_price, search_query

        elif self.state == "shopping":
            action = random.choices(
                ["PAGE_VIEW", "ADD_TO_CART", "REMOVE_FROM_CART", "CHECKOUT"],
                weights=[0.30, 0.30, 0.10, 0.30],
                k=1,
            )[0]

            if action == "ADD_TO_CART":
                product = random.choice(ALL_PRODUCTS)
                product_id = product[0]
                product_price = product[2]
                self.cart_items.append(product)
                page_url = f"/products/{product_id}"
            elif action == "REMOVE_FROM_CART":
                if self.cart_items:
                    removed = self.cart_items.pop()
                    product_id = removed[0]
                    product_price = removed[2]
                page_url = "/cart"
            elif action == "CHECKOUT":
                page_url = "/checkout"
                self.state = "checkout"
            else:
                page_url = random.choice(PAGES)

            return action, page_url, product_id, product_price, search_query

        elif self.state == "checkout":
            action = "PURCHASE"
            page_url = "/checkout/confirmation"
            self.state = "done"
            return action, page_url, product_id, product_price, search_query

        # Default fallback
        return "PAGE_VIEW", "/", None, None, None

    @property
    def is_done(self) -> bool:
        return self.state == "done" or self.pages_viewed > self.max_pages


class ClickstreamGenerator:
    """Generates realistic clickstream events with configurable anomaly injection."""

    def __init__(self, num_users: int = 100, anomaly_rate: float = 0.05):
        self.num_users = num_users
        self.anomaly_rate = anomaly_rate
        self.user_ids = [f"USER-{i:04d}" for i in range(num_users)]
        self.active_sessions: dict[str, UserSession] = {}
        self._total_events = 0
        self._anomaly_events = 0

    def generate_event(self) -> dict:
        """Generate a single clickstream event, occasionally injecting anomalies."""
        self._total_events += 1

        # Decide whether to inject an anomaly
        if random.random() < self.anomaly_rate:
            return self._generate_anomalous_event()

        return self._generate_normal_event()

    def _generate_normal_event(self) -> dict:
        """Generate a normal user browsing event."""
        user_id = random.choice(self.user_ids)

        # Get or create session
        if user_id not in self.active_sessions or self.active_sessions[user_id].is_done:
            self.active_sessions[user_id] = UserSession(user_id)

        session = self.active_sessions[user_id]
        return session.generate_event()

    def _generate_anomalous_event(self) -> dict:
        """Generate an anomalous event pattern (bot-like rapid page views)."""
        self._anomaly_events += 1
        anomaly_type = random.choice(["bot", "geo_impossible", "session_anomaly"])

        if anomaly_type == "bot":
            return self._generate_bot_event()
        elif anomaly_type == "geo_impossible":
            return self._generate_geo_anomaly()
        else:
            return self._generate_session_anomaly()

    def _generate_bot_event(self) -> dict:
        """Bot: rapid-fire PAGE_VIEW from a single user."""
        bot_user = "USER-BOT-" + str(random.randint(1, 5)).zfill(3)

        return {
            "event_id": str(uuid.uuid4()),
            "user_id": bot_user,
            "session_id": f"BOT-SESSION-{bot_user}",
            "event_type": "PAGE_VIEW",
            "page_url": f"https://shop.example.com{random.choice(PAGES)}",
            "product_id": random.choice(ALL_PRODUCTS)[0],
            "product_price": random.choice(ALL_PRODUCTS)[2],
            "search_query": None,
            "timestamp": int(datetime.now(timezone.utc).timestamp() * 1000),
            "user_agent": "Mozilla/5.0 (compatible; bot/1.0; +http://scraper.example.com)",
            "ip_address": fake.ipv4_public(),
            "geo_country": random.choice(COUNTRIES),
            "device_type": "DESKTOP",
            "referrer": None,
        }

    def _generate_geo_anomaly(self) -> dict:
        """Geo-impossible: same user from wildly different countries in rapid succession."""
        geo_user = f"USER-{random.randint(0, 10):04d}"
        impossible_countries = random.sample(["US", "RU", "CN", "BR", "AU", "ZA"], 1)

        event = self._generate_normal_event()
        event["user_id"] = geo_user
        event["geo_country"] = impossible_countries[0]
        event["ip_address"] = fake.ipv4_public()
        return event

    def _generate_session_anomaly(self) -> dict:
        """Session anomaly: PURCHASE event without any prior cart/checkout activity."""
        user_id = f"USER-{random.randint(50, 99):04d}"

        return {
            "event_id": str(uuid.uuid4()),
            "user_id": user_id,
            "session_id": str(uuid.uuid4()),
            "event_type": "PURCHASE",
            "page_url": "https://shop.example.com/checkout/confirmation",
            "product_id": random.choice(ALL_PRODUCTS)[0],
            "product_price": random.choice(ALL_PRODUCTS)[2],
            "search_query": None,
            "timestamp": int(datetime.now(timezone.utc).timestamp() * 1000),
            "user_agent": random.choice(USER_AGENTS["DESKTOP"]),
            "ip_address": fake.ipv4_public(),
            "geo_country": random.choice(COUNTRIES),
            "device_type": "DESKTOP",
            "referrer": None,
        }

    @property
    def stats(self) -> dict:
        return {
            "total_events": self._total_events,
            "anomaly_events": self._anomaly_events,
            "active_sessions": len(self.active_sessions),
        }
