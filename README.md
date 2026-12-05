# Discord security bot

Moderation, anti-nuke, anti-raid, anti-spam, verification, welcome/goodbye, levels, economy and games in one file (`main.py`).

## Run

```
pip install -r requirements.txt
cp .env.example .env      # then put your bot token in .env
python main.py
```

On the first run the bot creates `config.json`, `settings.json`, `economy.json` and `moderation.json` next to `main.py`. Edit `config.json` by hand or use `/dashboard`.

In the Discord Developer Portal, turn on the **Server Members** and **Message Content** intents.

## Token safety

The token only lives in `.env`, which is git-ignored. If a token is ever pasted anywhere public, reset it in the Developer Portal (Bot, then Reset Token).
