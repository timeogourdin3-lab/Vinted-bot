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
ALERT_CHANNEL_ID = int((os.getenv("ALERT_CHANNEL_ID", "0") or "0").strip().strip('"'))
VINTED_DOMAIN = os.getenv("VINTED_DOMAIN", "www.vinted.fr")
SCAN_INTERVAL = int(os.getenv("SCAN_INTERVAL", "30"))        # secondes
MARKET_REFRESH = int(os.getenv("MARKET_REFRESH", "900"))     # secondes
PROXY_URL = os.getenv("PROXY_URL") or None  # optionnel: http://user:pass@host:port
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
def norm(t: str) -> str:
    return t.replace("\u2019", "'").strip().lower()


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
        self.last_status = "aucune requête"

    async def start(self):
        self.session = aiohttp.ClientSession(headers=HEADERS)
        await self.refresh_cookies()

    async def refresh_cookies(self):
        # Vinted exige un cookie de session obtenu en visitant la page d'accueil
        self.session.cookie_jar.clear()
        async with self.session.get(BASE, proxy=PROXY_URL) as r:
            await r.read()
            self.last_status = f"accueil HTTP {r.status}"
            print(f"[vinted] cookies: {self.last_status}")

    async def search(self, query: str, per_page=30, order="newest_first",
                     price_to: float | None = None) -> list[dict]:
        params = {"search_text": query, "order": order, "per_page": per_page, "page": 1}
        if price_to:
            params["price_to"] = price_to
        for attempt in range(2):
            async with self.session.get(API, params=params, proxy=PROXY_URL) as r:
                self.last_status = f"recherche HTTP {r.status}"
                if r.status in (401, 403):
                    print(f"[vinted] {self.last_status} -> nouveaux cookies")
                    async with self.lock:
                        await self.refresh_cookies()
                    continue
                if r.status == 429:
                    print("[vinted] 429 trop de requêtes")
                    await asyncio.sleep(30)
                    return []
                if r.status != 200:
                    print(f"[vinted] {self.last_status}")
                    return []
                data = await r.json(content_type=None)
                items = data.get("items", [])
                self.last_status = f"recherche HTTP 200, {len(items)} annonces"
                return items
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
    recherche="Ex: arc'teryx beta, game boy color",
    ratio="Revente x? (défaut 2 = annonce 2x moins chère que la revente)",
    prix_max="Prix max de l'annonce en € (optionnel)",
    prix_revente="Ton prix de revente réel en € (sinon médiane Vinted)",
    mots_cles="Le titre doit contenir un de ces mots, séparés par une virgule (ex: beta,alpha)",
    exclure="Ignorer si le titre contient (ex: bonnet,gants,enfant)",
)
async def watch(i: discord.Interaction, recherche: str, ratio: float = 2.0,
                prix_max: float = 0.0, prix_revente: float = 0.0,
                mots_cles: str = "", exclure: str = ""):
    watches = load_watches()
    watches.append({
        "query": norm(recherche),
        "ratio": ratio,
        "max_price": prix_max,
        "resale": prix_revente,
        "keywords": [k.strip().lower() for k in mots_cles.split(",") if k.strip()],
        "exclude": [k.strip().lower() for k in exclure.split(",") if k.strip()],
    })
    save_watches(watches)
    txt = f"✅ Surveillance ajoutée : **{recherche}** (x{ratio}"
    if prix_max:
        txt += f", max {prix_max}€"
    if prix_revente:
        txt += f", revente {prix_revente}€"
    txt += ")"
    if mots_cles:
        txt += f"\n🔎 Mots-clés : {mots_cles}"
    if exclure:
        txt += f"\n🚫 Exclus : {exclure}"
    await i.response.send_message(txt)


@bot.tree.command(name="unwatch", description="Arrêter une surveillance")
async def unwatch(i: discord.Interaction, recherche: str):
    q = norm(recherche)
    watches = load_watches()
    kept = [w for w in watches if w["query"] != q]
    if len(kept) == len(watches):
        return await i.response.send_message(f"❌ Aucune surveillance nommée **{recherche}**. Tape /list.")
    save_watches(kept)
    await i.response.send_message(f"🗑️ Surveillance supprimée : **{recherche}**")


@bot.tree.command(name="list", description="Voir les surveillances actives")
async def list_watches(i: discord.Interaction):
    watches = load_watches()
    if not watches:
        return await i.response.send_message("Aucune surveillance. Utilise /watch.")
    lines = []
    for w in watches:
        l = f"• **{w['query']}** — x{w['ratio']}"
        if w.get("max_price"):
            l += f" — max {w['max_price']}€"
        if w.get("resale"):
            l += f" — revente {w['resale']}€"
        if w.get("keywords"):
            l += f" — mots: {','.join(w['keywords'])}"
        lines.append(l)
    await i.response.send_message("\n".join(lines))


async def get_alert_channel():
    """Retourne (salon, erreur)."""
    ch = bot.get_channel(ALERT_CHANNEL_ID)
    if ch:
        return ch, None
    try:
        return await bot.fetch_channel(ALERT_CHANNEL_ID), None
    except discord.NotFound:
        guilds = ", ".join(g.name for g in bot.guilds) or "aucun"
        return None, (f"❌ L'ID `{ALERT_CHANNEL_ID}` ne correspond à aucun salon visible par le bot.\n"
                      f"Serveurs du bot : {guilds}\n"
                      "👉 Tape /salon dans le salon voulu pour obtenir le bon ID.")
    except discord.Forbidden:
        return None, ("❌ Le bot n'a pas la permission de voir ce salon. "
                      "Ajoute-le dans les permissions du salon (Voir le salon, Envoyer des messages, Intégrer des liens).")
    except Exception as e:
        return None, f"❌ Erreur : {e}"


@bot.tree.command(name="salon", description="Utiliser ce salon pour les alertes et afficher son ID")
async def salon(i: discord.Interaction):
    global ALERT_CHANNEL_ID
    ALERT_CHANNEL_ID = i.channel_id
    await i.response.send_message(
        f"✅ Ce salon est maintenant utilisé pour les alertes.\n"
        f"ID de ce salon : `{i.channel_id}`\n"
        "Mets cet ID dans la variable ALERT_CHANNEL_ID sur Railway pour le garder après un redémarrage.",
        ephemeral=True)


@bot.tree.command(name="test", description="Envoie une alerte de test avec photo")
async def test(i: discord.Interaction, recherche: str = "nike"):
    await i.response.defer(ephemeral=True)
    channel, err = await get_alert_channel()
    if err:
        return await i.followup.send(err)
    items = await vinted.search(norm(recherche), per_page=5, order="newest_first")
    if not items:
        return await i.followup.send(
            f"❌ Vinted n'a rien renvoyé.\nDétail : **{vinted.last_status}**")
    it = items[0]
    price = get_price(it)
    await send_alert(channel, it, price, price * 2, norm(recherche) + " (TEST)")
    await i.followup.send("✅ Alerte de test envoyée dans le salon d'alertes.")


@tasks.loop(seconds=SCAN_INTERVAL)
async def scanner():
    channel, err = await get_alert_channel()
    if err:
        print(f"[scan] {err}")
        return
    for w in load_watches():
        try:
            manual = w.get("resale", 0)
            if manual:
                market = manual
            else:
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
                title = (it.get("title") or "").lower()
                if w.get("keywords") and not any(k in title for k in w["keywords"]):
                    continue
                if any(x in title for x in w.get("exclude", [])):
                    continue
                price = get_price(it)
                if price <= 0 or (w["max_price"] and price > w["max_price"]):
                    continue
                if price * w["ratio"] <= market:
                    await send_alert(channel, it, price, market, w["query"], bool(manual))
            await asyncio.sleep(2)  # évite de se faire bloquer
        except Exception as e:
            print(f"[scan] erreur sur '{w['query']}': {e}")
    if len(seen) > 20000:
        seen.clear()


async def send_alert(channel, it: dict, price: float, market: float, query: str, manual: bool = False):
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
    embed.add_field(name="📊 Revente (ton prix)" if manual else "📊 Marché (médiane)", value=f"{market:.2f} €")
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
    if not TOKEN:
        raise SystemExit("Renseigne DISCORD_TOKEN")
    bot.run(TOKEN)
