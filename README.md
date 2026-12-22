<h1 align="center">Portuguese Radio Analysis</h1>

<p align="center">
  <a href="https://portuguese-radio-analysis.streamlit.app/">
    <img src="https://static.streamlit.io/badges/streamlit_badge_black_white.svg" alt="Open in Streamlit">
  </a>
</p>

Are Portuguese radio stations always playing the same songs?

I was curious about how much truth there was to this, so I spent a few months collecting data on every song played by four of the biggest radio stations in Portugal - Cidade FM, RFM, Rádio Comercial and Mega Hits.

What started as a fairly simple question eventually turned into a much larger project, involving web scraping, multiple APIs, sentiment analysis and an interactive dashboard.

You can explore the results yourself [here on the Streamlit app](https://portuguese-radio-analysis.streamlit.app/).

![Dashboard preview](documentation/images/streamlit_app.png)

## What I found

A few things I found particularly interesting during the original analysis:

- **Cidade FM** played the most mainstream hits and had the highest total music playtime - Sabrina Carpenter alone had over 2000+ plays, accounting for almost 5% of all their songs played.
- **Rádio Comercial** had the most diverse playlist, with the highest number of unique songs and artists. It also played the smallest proportion of music released in the 2020s (62%).
- **RFM** really likes Pop. Its three most played genres were Pop, Portuguese Pop and Dance Pop.
- **Mega Hits** had a preference for shorter songs, with 44% of its song plays lasting less than 3 minutes.
- Between 8 and 9 AM, all four stations played less music than at any other hour of the day.

There's quite a bit more to explore in the dashboard.

## The dashboard

The dashboard is split into three pages:

- **Overview Comparison** - Compare the four radio stations side by side, from how much music they play throughout the day to the languages, nationalities and decades they favour.
- **Radio Deep Dive** - Take a closer look at an individual station. Explore its most played songs and artists, how its music selection changes over time and how it compares to the other stations.
- **Self Service** - Create your own visualizations using [PyGWalker](https://github.com/Kanaries/pygwalker) or download the entire dataset as a CSV and do your own analysis.

The dashboard was built with [Streamlit](https://streamlit.io/), [Plotly](https://plotly.com/python/) and [Polars](https://pola.rs/).

## How it works

### Collecting the data

Each radio station has a website where you can check which songs have recently been played.

I built a few web scrapers using Selenium to collect this information, keeping track of the song, artist, radio station, date and time of each play.

Each time the pipeline ran, it picked up where it had left off, collecting new plays and avoiding duplicates.

### Getting more information

Song titles and artist names alone can only tell you so much, so I used a few additional sources to learn more about the music being played.

| Source | Information |
| --- | --- |
| [Spotify](https://developer.spotify.com/) | Track duration, release date, popularity and artist genres |
| [MusicBrainz](https://musicbrainz.org/) | Artist nationality, genres and career start date |
| [Wikipedia](https://www.wikipedia.org/) | Additional artist information and nationality |
| [Genius](https://genius.com/) | Song lyrics |

To avoid making unnecessary API requests, the pipeline only looked up newly discovered songs and artists.

The data was then cleaned, combined and stored in CSV files using Polars.

### Analysing lyrics

I also wanted to see whether there were any noticeable differences in the emotions behind the music each station played.

For this, I used two different approaches:

- [TextBlob](https://textblob.readthedocs.io/) to estimate the polarity and subjectivity of the lyrics.
- A [pre-trained RoBERTa model](https://huggingface.co/cardiffnlp/twitter-roberta-base-emotion) to classify lyrics into four emotions - joy, sadness, anger and optimism.

For lyrics exceeding the model's token limit, I split them into smaller chunks and averaged the predictions.

These results should be taken with a grain of salt. The model was originally trained on tweets, and the sentiment of a song's lyrics doesn't necessarily reflect how the song sounds.

## Project structure

```text
├── dashboard/              # Streamlit application
│   ├── app.py              # Application entry point
│   ├── pages/              # Individual dashboard pages
│   └── utils/              # Calculations, filters and visualizations
├── data_extract/           # Web scraping, API integrations and data processing
│   ├── radio_music_etl.py  # Main data pipeline
│   ├── radio_scraper.py    # Radio station scrapers
│   └── lyrics.py           # Lyrics and sentiment analysis
├── documentation/          # Additional documentation
├── extract_folder/         # Raw data
├── transform_folder/       # Processed data used by the dashboard
├── config.json             # File paths and scraper configurations
└── schema.json             # Data schemas
```

## Running locally

You'll need Python 3.11.5 or later and [uv](https://docs.astral.sh/uv/getting-started/installation/).

Clone the repository and install the dependencies:

```bash
git clone https://github.com/Tyainss/portuguese-radio-analysis.git
cd portuguese-radio-analysis

uv sync --locked
```

### Dashboard

To run the dashboard locally:

```bash
uv run streamlit run dashboard/app.py
```

The dashboard reads the processed CSV files from `transform_folder/`.

### Data collection

If you'd like to run the data collection pipeline yourself:

1. Install Google Chrome and a compatible [ChromeDriver](https://developer.chrome.com/docs/chromedriver/).
2. Update `CHROME_DRIVER_PATH` in `config.json`.
3. Copy `.env.example` to `.env` and fill in the required API credentials.

Then run:

```bash
uv run python -m data_extract.radio_music_etl
```

## A few notes

- I am no longer actively collecting new radio plays, so the dashboard reflects a historical period.
- Some songs and artists couldn't be matched across the different data sources, so certain attributes are missing.
- Spotify popularity is a snapshot of when the information was collected and may have changed since then.