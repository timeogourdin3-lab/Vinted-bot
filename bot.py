"""
Bot Discord Vinted - détecteur d'erreurs de prix (revente x2)

Principe :
- Pour chaque recherche surveillée, le bot calcule un prix "marché" (médiane
  des annonces actives, rafraîchie toutes les 15 min).
- Toutes les ~30 s il scanne les NOUVELLES annonces.
- Si prix * ratio <= prix marché (ratio=2 -> annonce 2x moins chère), alerte Discord.
"""
import asyncio
import json
import os
import statistics
import time
from pathlib import Path

import aiohttp
import discord
from discord import app_commands
from discord.ext import tasks
from dotenv import load_dotenv

load_dotenv()
TOKEN = os.getenv("DISCORD_TOKEN")
ALERT_CHANNEL_ID = int(os.getenv("ALERT_CHANNEL_ID", "0"))
VINTED_DOMAIN = os.getenv("VINTED_DOMAIN", "www.vinted.fr")
SCAN_INTERVAL = int(os.getenv("SCAN_INTERVAL", "30"))        # secondes
MARKET_REFRESH = int(os.getenv("MARKET_REFRESH", "900"))     # secondes
MIN_MARKET_PRICE = float(os.getenv("MIN_MARKET_PRICE", "15"))  # ignore les articles à faible valeur

BASE = f"https://{VINTED_DOMAIN}"
API = f"{BASE}/api/v2/catalog/items"
DATA_FILE = Path("watches.json")
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "fr-FR,fr;q=0.9",
}


# ---------- Stockage ----------
def load_watches() -> list[dict]:
    if DATA_FILE.exists():
        return json.loads(DATA_FILE.read_text(encoding="utf-8"))
    return []


def save_watches(watches: list[dict]) -> None:
    DATA_FILE.write_text(json.dumps(watches, ensure_ascii=False, indent=2), encoding="utf-8")


# ---------- Client Vinted ----------
class Vinted:
    def __init__(self):
        self.session: aiohttp.ClientSession | None = None
        self.lock = asyncio.Lock()

    async def start(self):
        self.session = aiohttp.ClientSession(headers=HEADERS)
        await self.refresh_cookies()

    async def refresh_cookies(self):
        # Vinted exige un cookie de session obtenu en visitant la page d'accueil
        self.session.cookie_jar.clear()
        async with self.session.get(BASE) as r:
            await r.read()

    async def search(self, query: str, per_page=30, order="newest_first",
                     price_to: float | None = None) -> list[dict]:
        params = {"search_text": query, "order": order, "per_page": per_page, "page": 1}
        if price_to:
            params["price_to"] = price_to
        for attempt in range(2):
            async with self.session.get(API, params=params) as r:
                if r.status in (401, 403):
                    async with self.lock:
                        await self.refresh_cookies()
                    continue
                if r.status == 429:
                    await asyncio.sleep(30)
                    return []
                if r.status != 200:
                    return []
                data = await r.json(content_type=None)
                return data.get("items", [])
        return []


def get_price(item: dict) -> float:
    p = item.get("price")
    if isinstance(p, dict):
        return float(p.get("amount", 0))
    return float(p or 0)


vinted = Vinted()
market_cache: dict[str, tuple[float, float]] = {}  # query -> (médiane, timestamp)
seen: set[int] = set()


async def get_market_price(query: str) -> float | None:
    cached = market_cache.get(query)
    if cached and time.time() - cached[1] < MARKET_REFRESH:
        return cached[0]
    items = await vinted.search(query, per_page=96, order="relevance")
    prices = [get_price(i) for i in items if get_price(i) > 0]
    if len(prices) < 10:  # pas assez de données pour un prix fiable
        return None
    median = statistics.median(prices)
    market_cache[query] = (median, time.time())
    return median


# ---------- Bot Discord ----------
class VintedBot(discord.Client):
    def __init__(self):
        super().__init__(intents=discord.Intents.default())
        self.tree = app_commands.CommandTree(self)

    async def setup_hook(self):
        await vinted.start()
        await self.tree.sync()
        scanner.start()


bot = VintedBot()


@bot.tree.command(name="watch", description="Surveiller une recherche Vinted")
@app_commands.describe(
    recherche="Ex: nike tech fleece, iphone 13, jordan 1",
    ratio="Revente x? (défaut 2 = annonce 2x moins chère que le marché)",
    prix_max="Prix max de l'annonce en € (optionnel)",
)
async def watch(i: discord.Interaction, recherche: str, ratio: float = 2.0, prix_max: float = 0.0):
    watches = load_watches()
    watches.append({"query": recherche.lower(), "ratio": ratio, "max_price": prix_max})
    save_watches(watches)
    await i.response.send_message(
        f"✅ Surveillance ajoutée : **{recherche}** (x{ratio}"
        + (f", max {prix_max}€" if prix_max else "") + ")"
    )


@bot.tree.command(name="unwatch", description="Arrêter une surveillance")
async def unwatch(i: discord.Interaction, recherche: str):
    watches = [w for w in load_watches() if w["query"] != recherche.lower()]
    save_watches(watches)
    await i.response.send_message(f"🗑️ Surveillance supprimée : **{recherche}**")


@bot.tree.command(name="list", description="Voir les surveillances actives")
async def list_watches(i: discord.Interaction):
    watches = load_watches()
    if not watches:
        return await i.response.send_message("Aucune surveillance. Utilise /watch.")
    txt = "\n".join(f"• **{w['query']}** — x{w['ratio']}" +
                    (f" — max {w['max_price']}€" if w["max_price"] else "") for w in watches)
    await i.response.send_message(txt)


@tasks.loop(seconds=SCAN_INTERVAL)
async def scanner():
    channel = bot.get_channel(ALERT_CHANNEL_ID)
    if channel is None:
        return
    for w in load_watches():
        try:
            market = await get_market_price(w["query"])
            if not market or market < MIN_MARKET_PRICE:
                continue
            items = await vinted.search(w["query"], per_page=30, order="newest_first")
            first_run = not any(it["id"] in seen for it in items)
            for it in items:
                iid = it["id"]
                if iid in seen:
                    continue
                seen.add(iid)
                if first_run:  # au premier scan on ne spamme pas l'historique
                    continue
                price = get_price(it)
                if price <= 0 or (w["max_price"] and price > w["max_price"]):
                    continue
                if price * w["ratio"] <= market:
                    await send_alert(channel, it, price, market, w["query"])
            await asyncio.sleep(2)  # évite de se faire bloquer
        except Exception as e:
            print(f"[scan] erreur sur '{w['query']}': {e}")
    if len(seen) > 20000:
        seen.clear()


async def send_alert(channel, it: dict, price: float, market: float, query: str):
    url = it.get("url") or f"{BASE}/items/{it['id']}"
    photo = (it.get("photo") or {}).get("url")
    profit = market - price
    embed = discord.Embed(
        title=f"🔥 {it.get('title', 'Article')}"[:256],
        url=url,
        color=0x09B1BA,
        description=f"Recherche : `{query}`",
    )
    embed.add_field(name="💰 Prix", value=f"{price:.2f} €")
    embed.add_field(name="📊 Marché (médiane)", value=f"{market:.2f} €")
    embed.add_field(name="📈 Marge potentielle", value=f"~{profit:.2f} € (x{market / price:.1f})")
    if it.get("brand_title"):
        embed.add_field(name="Marque", value=it["brand_title"])
    if it.get("size_title"):
        embed.add_field(name="Taille", value=it["size_title"])
    if it.get("status"):
        embed.add_field(name="État", value=str(it["status"]))
    if photo:
        embed.set_image(url=photo)
    await channel.send(embed=embed)


if __name__ == "__main__":
    if not TOKEN or not ALERT_CHANNEL_ID:
        raise SystemExit("Renseigne DISCORD_TOKEN et ALERT_CHANNEL_ID dans le fichier .env")
    bot.run(TOKEN)
