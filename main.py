import asyncio
import json
from bs4 import BeautifulSoup
from openai import OpenAI
from playwright.async_api import async_playwright
from kafka import KafkaProducer

# Địa chỉ websocket proxy dùng để điều khiển trình duyệt từ xa (Scraping Browser)
SBR_WS_CDP = 'wss://brd-customer-hl_c239db2e-zone-real_estate_browser:ggyx70ibnffc@brd.superproxy.io:9222'

# Website cần crawl
BASE_URL = "https://zoopla.co.uk"

# API Key OpenAI dùng để extract thông tin từ HTML bằng GPT
client = OpenAI(api_key="sk-...")

# Vị trí cần tìm kiếm bất động sản
LOCATION = "Manchester"


# ----------- HÀM TRÍCH XUẤT ẢNH ----------------
def extract_picture(picture_section):
    """
    Trích xuất các link ảnh (1024px, định dạng webp) từ phần picture_section trong trang chi tiết bất động sản.
    """
    picture_sources = []
    for picture in picture_section.find_all("picture"):
        for source in picture.find_all("source"):
            source_type = source.get("type", "").split("/")[-1]
            pic_url = source.get("srcset", "").split(",")[0].split(" ")[0]

            if source_type == "webp" and '1024' in pic_url:
                picture_sources.append(pic_url)

    return picture_sources


# ----------- HÀM TRÍCH XUẤT CHI TIẾT BẤT ĐỘNG SẢN ----------------
def extract_property_details(input):
    """
    Gửi HTML phần chi tiết bất động sản vào GPT để phân tích và trích xuất JSON thông tin chuẩn hóa.
    """
    print("Extracting property details...")

    # Câu lệnh gửi vào GPT
    command = f"""
        You are a data extractor model and you have been tasked with extracting information about the apartment for me into json.
        Here is the div for the property details:

        {input}

        this is the final json structure expected:
        {{
            "price": "",
            "address": "",
            "bedrooms": "",
            "bathrooms": "",
            "receptions": "",
            "EPC Rating": "",
            "tenure": "",
            "time_remaining_on_lease": "",
            "service_charge": "",
            "council_tax_band": "",
            "ground_rent": ""
        }}
    """

    # Gọi GPT để trả về thông tin
    response = client.chat.completions.create(
        model="gpt-3.5-turbo",
        messages=[{"role": "user", "content": command}]
    )

    res = response.choices[0].message.content
    json_data = json.loads(res)

    return json_data


# ----------- HÀM TRÍCH XUẤT SƠ ĐỒ SÀN ----------------
def extract_floor_plan(soup):
    """
    Trích xuất hình ảnh sơ đồ sàn nếu có.
    """
    print("Extracting floor plan")
    plan = {}

    floor_plan = soup.find('div', {"data-testid": "floorplan-thumbnail-0"})
    if floor_plan:
        floor_plan_src = floor_plan.find("picture").find("source")['srcset']
        plan["floor_plan"] = floor_plan_src.split(' ')[0]

    return plan


# ----------- LOGIC CHÍNH CHẠY SCRAPING ----------------
async def run(pw, producer):
    print('Connecting to Scraping Browser...')
    browser = await pw.chromium.connect_over_cdp(SBR_WS_CDP)

    try:
        page = await browser.new_page()
        print(f'Connected! Navigating to {BASE_URL}')
        await page.goto(BASE_URL)

        # Nhập địa điểm vào ô tìm kiếm
        await page.fill('input[name="autosuggest-input"]', LOCATION)
        await page.keyboard.press("Enter")
        print("Waiting for search results...")
        await page.wait_for_load_state("load")

        # Lấy HTML kết quả tìm kiếm
        content = await page.inner_html('div[data-testid="regular-listings"]')
        soup = BeautifulSoup(content, "html.parser")

        # Duyệt qua từng kết quả bất động sản
        for idx, div in enumerate(soup.find_all("div", class_="dkr2t82")):
            link = div.find('a')['href']
            data = {
                "address": div.find('address').text,
                "title": div.find("h2").text,
                "link": BASE_URL + link
            }

            # Mở trang chi tiết bất động sản
            print("Navigating to the listing page", link)
            await page.goto(data['link'])
            await page.wait_for_load_state("load")

            content = await page.inner_html('div[data-testid="listing-details-page"]')
            soup = BeautifulSoup(content, "html.parser")

            # Trích xuất ảnh
            picture_section = soup.find("section", {"aria-labelledby": "listing-gallery-heading"})
            pictures = extract_picture(picture_section)
            data['pictures'] = pictures

            # Trích xuất chi tiết bất động sản bằng GPT
            property_details = soup.select_one('div[class="_14bi3x33z _14bi3x32f"]')
            property_details = extract_property_details(property_details)

            # Trích xuất sơ đồ sàn
            floor_plan = extract_floor_plan(soup)

            # Tổng hợp dữ liệu
            data.update(floor_plan)
            data.update(property_details)

            # Gửi dữ liệu vào Kafka topic 'properties'
            print("Sending data to Kafka")
            producer.send("properties", value=json.dumps(data).encode('utf-8'))
            print("Data sent to Kafka")

            # Nếu muốn chỉ lấy 1 item để test thì có thể `break` ở đây
            # break

    finally:
        await browser.close()


# ----------- HÀM MAIN ----------------
async def main():
    # Khởi tạo Kafka Producer
    producer = KafkaProducer(bootstrap_servers=["localhost:9092"], max_block_ms=5000)

    # Khởi chạy playwright
    async with async_playwright() as playwright:
        await run(playwright, producer)


# ----------- ĐIỂM BẮT ĐẦU CHƯƠNG TRÌNH ----------------
if __name__ == '__main__':
    asyncio.run(main())
