import asyncio
import os
import json
from unittest.mock import MagicMock, patch

# Mock Apify Actor
import apify
from apify import Actor

# Set env vars for local testing
os.environ["APIFY_LOCAL_STORAGE_DIR"] = "./apify_storage"
os.environ["APIFY_HEADLESS"] = "1"

async def main():
    print("🚀 Starting Local Test...")
    
    # Mock input
    test_input = {
        "url": "https://www.instagram.com/p/DC8-M6Tz9yW/", # Example URL
        "geminiApiKey": "dummy_key" # We won't actually call Gemini if we don't want to, or we can let it fail gracefully
    }
    
    # Patch Actor.get_input to return our test input
    with patch('apify.Actor.get_input', return_value=test_input):
        # Patch Actor.push_data to just print
        with patch('apify.Actor.push_data') as mock_push:
            # Patch Actor.set_value to just print
            with patch('apify.Actor.set_value') as mock_set_value:
                
                # Import the main module here to ensure patches are active if it does import-time stuff (it doesn't)
                from src.main import main as actor_main
                
                try:
                    await actor_main()
                    print("✅ Actor finished successfully!")
                    
                    # Verify outputs
                    if mock_push.called:
                        print("📦 Data pushed:")
                        print(json.dumps(mock_push.call_args[0][0], indent=2))
                    else:
                        print("⚠️ No data pushed.")
                        
                except Exception as e:
                    print(f"❌ Actor failed: {e}")

if __name__ == "__main__":
    asyncio.run(main())
