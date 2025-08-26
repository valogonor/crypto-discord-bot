# TODO: Add .env to gitignore
import discord
from discord.ext import commands, tasks
import aiohttp
import asyncio
import json
import sqlite3
import websockets
from dotenv import load_dotenv
import os

load_dotenv('.env')
TOKEN = os.getenv('api_key')  # Bot token from .env
PREFIX = "!"
INTENTS = discord.Intents.default()

bot = commands.Bot(command_prefix=PREFIX, intents=INTENTS)

# --- Database setup ---
conn = sqlite3.connect("alerts.db")
cursor = conn.cursor()
cursor.execute("""
CREATE TABLE IF NOT EXISTS alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER,
    symbol TEXT,
    condition TEXT,
    target REAL
)
""")
conn.commit()

# --- Utility: fetch price from API ---
async def fetch_price(symbol="bitcoin"):
    url = f"https://api.coingecko.com/api/v3/simple/price?ids={symbol}&vs_currencies=usd"
    async with aiohttp.ClientSession() as session:
        async with session.get(url) as resp:
            data = await resp.json()
            return data.get(symbol, {}).get("usd")

# --- Commands ---
@bot.command(name="price")
async def price(ctx, symbol: str = "bitcoin"):
    """Get current price of a coin (default: bitcoin)"""
    try:
        usd_price = await fetch_price(symbol.lower())
        if usd_price:
            await ctx.send(f"💰 {symbol.capitalize()} price: ${usd_price}")
        else:
            await ctx.send("Symbol not found.")
    except Exception as e:
        await ctx.send(f"Error fetching price: {e}")

@bot.command(name="alert")
async def alert(ctx, symbol: str, condition: str, target: float):
    """Set a price alert. Example: !alert bitcoin > 30000"""
    if condition not in [">", "<"]:
        await ctx.send("Condition must be `>` or `<`")
        return
    cursor.execute("INSERT INTO alerts (user_id, symbol, condition, target) VALUES (?, ?, ?, ?)",
                   (ctx.author.id, symbol.lower(), condition, target))
    conn.commit()
    await ctx.send(f"✅ Alert set for {symbol.upper()} when price {condition} {target}")

# --- Background task: check alerts ---
@tasks.loop(seconds=30)
async def check_alerts():
    cursor.execute("SELECT id, user_id, symbol, condition, target FROM alerts")
    alerts = cursor.fetchall()
    for alert_id, user_id, symbol, condition, target in alerts:
        price = await fetch_price(symbol)
        if not price:
            continue
        if (condition == ">" and price > target) or (condition == "<" and price < target):
            user = await bot.fetch_user(user_id)
            await user.send(f"🔔 {symbol.upper()} is now {price} (condition: {condition} {target})")
            cursor.execute("DELETE FROM alerts WHERE id = ?", (alert_id,))
            conn.commit()

@check_alerts.before_loop
async def before_alerts():
    await bot.wait_until_ready()

# --- WebSocket listener (Coinbase) ---
ws_task = None
current_pair = "BTC-USD"

async def coinbase_ws(pair):
    uri = "wss://ws-feed.exchange.coinbase.com"
    async with websockets.connect(uri) as ws:
        await ws.send(json.dumps({
            "type": "subscribe",
            "channels": [{"name": "ticker", "product_ids": [pair]}]
        }))
        async for msg in ws:
            data = json.loads(msg)
            if data.get("type") == "ticker":
                price = data["price"]
                print(f"{pair} (Coinbase): {price}")

async def run_ws(pair):
    await bot.wait_until_ready()
    while True:
        try:
            await coinbase_ws(pair)
        except asyncio.CancelledError:
            print("🛑 WebSocket task stopped.")
            break
        except Exception as e:
            print("WebSocket error:", e)
            await asyncio.sleep(5)

# --- Commands to control the WebSocket ---
@bot.command(name="stream")
async def stream(ctx, pair: str = "BTC-USD"):
    """Start streaming a pair, e.g. !stream ETH-USD"""
    global ws_task, current_pair
    # Stop old task if running
    if ws_task and not ws_task.done():
        ws_task.cancel()
        await ctx.send(f"🛑 Stopped old stream ({current_pair}).")
    current_pair = pair.upper()
    ws_task = bot.loop.create_task(run_ws(current_pair))
    await ctx.send(f"▶️ Started WebSocket stream for **{current_pair}**.")

@bot.command(name="stopstream")
async def stopstream(ctx):
    """Stop the WebSocket price stream."""
    global ws_task, current_pair
    if ws_task and not ws_task.done():
        ws_task.cancel()
        ws_task = None
        await ctx.send(f"🛑 Stopped WebSocket stream for **{current_pair}**.")
    else:
        await ctx.send("ℹ️ No WebSocket stream is running.")

# --- Command to shutdown the bot ---
@bot.command(name="shutdown")
async def shutdown(ctx):
    """Shutdown the bot (owner only)."""
    if ctx.author.id != int(os.getenv("owner_id", "0")):
        await ctx.send("⛔ You are not authorized to do that.")
        return
    await ctx.send("Shutting down... 🛑")
    await bot.close()

# --- Events ---
@bot.event
async def on_ready():
    print(f"✅ Logged in as {bot.user}")
    check_alerts.start()
    # Auto-start default stream
    global ws_task
    ws_task = bot.loop.create_task(run_ws(current_pair))

bot.run(TOKEN)
