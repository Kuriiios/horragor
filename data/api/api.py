import requests
import os 
from dotenv import load_dotenv
load_dotenv()

# Define the API endpoint URL
url = "https://api.themoviedb.org/3/movie/now_playing"

# Send a GET request to the URL
response = requests.get(url, headers={'Authorization': f'Bearer {os.getenv("API_TOKEN")}'})

# Print the HTTP status code
print(f"Status Code: {response.status_code}")

# Print the raw response text (JSON)
print("Response Text:")
print(response.text)