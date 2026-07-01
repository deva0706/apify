# Unified Social Media Scraper & Downloader

An Apify Actor that extracts captions and downloads media from various social media platforms with optional AI-powered video transcription.

## Features

🎯 **Multi-Platform Support**
- Instagram (posts, reels, carousels)
- LinkedIn (posts with images/documents)
- Twitter/X (tweets)
- YouTube and many other platforms via yt-dlp

📝 **Advanced Caption Extraction**
- **3-Tier Fallback System**:
  1. Fast extraction (Requests/yt-dlp)
  2. Headless Browser (Playwright with Selenium fallback)
  3. OG Metadata fallback
- Confidence scoring for extraction quality

🛡️ **Resiliency & Reliability**
- **Circuit Breaker**: Automatically detects and skips failing domains to prevent bans
- **Smart Retries**: Jittered exponential backoff for all network operations
- **Proxy Support**: Optional Apify Proxy integration
- **Browser Fallback**: Automatically switches between Playwright and Selenium based on availability

📥 **Media Download**
- Platform-specific downloaders for Instagram and LinkedIn
- Universal fallback using yt-dlp
- Support for images, videos, and documents
- **Streamed Uploads**: Efficiently uploads large files to Apify Key-Value store

🎬 **Video Transcription**
- Optional AI transcription using Google Gemini 2.0
- Automatic audio extraction from videos
- Clean temporary file management

## Input

The Actor accepts the following input parameters:

```json
{
  "url": "https://instagram.com/p/example/",
  "geminiApiKey": "your-gemini-api-key-here"
}
```

### Parameters

- **url** (required): URL of the social media post to scrape
- **geminiApiKey** (optional): Google Gemini API key for video transcription. If not provided, transcription will be skipped.

## Output

The Actor saves the following data to the Apify dataset:

```json
{
  "url": "https://instagram.com/p/example/",
  "caption_data": {
    "url": "https://instagram.com/p/example/",
    "caption": "Extracted caption text",
    "method": "yt_dlp:Instagram",
    "confidence": 0.85
  },
  "transcriptions": [
    {
      "file": "video_filename.mp4",
      "transcript": "Transcribed text from the video"
    }
  ],
  "downloaded_files_count": 3
}
```

## How it Works

1. **Caption Extraction**:
   - Attempts fast extraction via yt-dlp/Requests.
   - If that fails, switches to **Playwright** (headless browser).
   - If Playwright is unavailable, falls back to **Selenium**.
   - Final fallback to Open Graph (OG) metadata.

2. **Media Download**:
   - Uses platform-specific scrapers (Instaloader for Instagram, custom for LinkedIn).
   - Falls back to **yt-dlp** for any failures or unsupported platforms.
   - Respects domain cooldowns to avoid hammering failing sites.

3. **Transcription**:
   - If a Gemini API key is provided, extracts audio from downloaded videos.
   - Sends audio to Google Gemini for transcription.

4. **Data Output**:
   - Combines all extracted data and saves to Apify dataset.
   - Thumbnails are extracted from video files if not available via metadata.

## Development

### Local Setup

1. Clone the repository
2. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

3. Set up input in `.actor/INPUT.json`:
   ```json
   {
     "url": "https://instagram.com/p/example/",
     "geminiApiKey": "your-api-key"
   }
   ```

4. Run locally:
   ```bash
   python -m src
   ```

### Deployment

Push to Apify platform:
```bash
apify push
```

## Resources

- [Apify SDK for Python](https://docs.apify.com/sdk/python)
- [Apify Platform documentation](https://docs.apify.com/platform)
- [Python tutorials in Academy](https://docs.apify.com/academy/python)

## License

This project is licensed under the Apache License 2.0.
