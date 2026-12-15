# Trakt Rich Presence (Sunbird Plugin)

This plugin connects your Trakt account to Discord through Sunbird, showing what you're currently watching as a Rich Presence activity (movie or TV episode title, season/episode, streaming provider, clickable URLs, and artwork via TMDB).

## Requirements

- Sunbird on Desktop Phoenix
- A Trakt account: https://trakt.tv
- (Recommended) A Trakt API application for OAuth
- (Optional, but recommended for posters & watch providers) A TMDB API key: https://www.themoviedb.org

## Basic configuration

1. **Enable the plugin**
   - Open Sunbird settings -> Plugins -> `trakt-rich-presence`.

2. **Create a Trakt API application** (recommended for OAuth)
   - Go to https://trakt.tv/oauth/applications and create a new application.
   - Set **Redirect URI** to `urn:ietf:wg:oauth:2.0:oob` (exactly this string).
   - Copy the **Client ID** and **Client Secret**.

3. **Fill in Trakt settings**
   - `Trakt client ID`: paste the Client ID from the Trakt application.
   - `Trakt client secret`: paste the Client Secret (stored locally and scrubbed from logs).
   - `Trakt username`: your Trakt username (not email).

4. **(Optional but recommended) Enable OAuth**
   - Toggle `Use OAuth to access your Trakt account`.
   - Click **Open Trakt auth page** and approve access in your browser.
   - Copy the code Trakt shows you.
   - Click **Exchange Trakt OAuth code**, paste the code, and click **Exchange code**.
   - The plugin saves your access and refresh tokens locally and automatically refreshes them when needed.

5. **(Optional) Configure TMDB for artwork & watch provider**
   - Create a free account at https://www.themoviedb.org and generate an API key.
   - Set `TMDB API key for posters` to your TMDB key.
   - Set `Watch provider country` (ISO 3166-1, e.g. `US`, `BR`) and toggle `Show streaming provider as presence header` if desired.

6. **History fallback (for players that only scrobble)**
   - Enable `Use history fallback` to treat your latest `/sync/history` scrobble as currently watching when `/watching` is empty.
   - Adjust `History max age (minutes)` (5, 10, 15, 30, 60, 120) to control how long after a scrobble the presence remains active.

7. **Polling interval**
   - `Polling interval (seconds)` (15, 20, 30, 45, 60) controls how often the plugin queries Trakt.
