from selenium import webdriver
from selenium.webdriver.firefox.options import Options
from selenium.webdriver.firefox.service import Service
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from webdriver_manager.firefox import GeckoDriverManager

zen_path = r"C:\Program Files\Zen Browser\zen.exe"

options = Options()
options.binary_location = zen_path

# CRITICAL: Headless mode ignores almost all "First Run" UI issues
options.add_argument("-headless")

try:
    print("🤖 Launching Zen in the background...")
    svc = Service(GeckoDriverManager().install())
    driver = webdriver.Firefox(service=svc, options=options)

    driver.get("https://www.rottentomatoes.com/browse/movies_in_theaters/sort:popular")

    movie_cards = WebDriverWait(driver, 10).until(
        EC.visibility_of_any_elements_located((By.CSS_SELECTOR, 'a[data-qa="discovery-media-list-item-caption"]'))
    )
    for card in movie_cards:
        filmTitle = card.find_element(By.CSS_SELECTOR, '[data-qa="discovery-media-list-item-title"]').text
        
        # Find all rt-text elements inside this specific card
        scores = card.find_elements(By.TAG_NAME, "rt-text")
        
        # Check if we actually found scores to avoid IndexError
        if len(scores) >= 2:
            # Use .text to get the string inside the element
            criticsScore = scores[0].text
            audienceScore = scores[1].text
            print(f"{filmTitle} — Critics: {criticsScore} — Audience: {audienceScore}")
        else:
            print(f"{filmTitle} — Scores not found")
except Exception as e:
    print(f"❌ Error: {e}")
finally:
    driver.quit()