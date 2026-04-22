import requests
import bs4
import json


base_url = 'https://engineering.careers360.com/colleges/list-of-engineering-colleges-in-tamil-nadu?page={number}'

def get_colleges(base_url):
    response = requests.get(base_url)
    soup = bs4.BeautifulSoup(response.content, 'html.parser')


    colleges = []

    for i in soup.find_all('div', class_='tupple'):
        heading = i.find('h3', class_='college_name').find('a')
        colleges.append(
            {
                'name': heading.text.strip(),
                'url': heading['href']
            }
        )

    return colleges

def get_college_details(base_url):
    # get the overview
    output = {
    }


    sub_urls = [
        "/courses",
        "/admission"
    ]

    raw_page = requests.get(base_url)
    soup = bs4.BeautifulSoup(raw_page.content, 'html.parser')


    try:
        news_element = soup.find('div', class_='news-story')
        output['news'] = [i.text.strip() for i in news_element.find_all('p')]
    except Exception as e:
        pass

    # for the courses page
    course_page = requests.get(base_url + sub_urls[0])
    soup = bs4.BeautifulSoup(course_page.content, 'html.parser')

    try:
        for card in soup.find_all('div', class_='card_blk'):
            course = {
                "course_name": card.find('h4').find('a').text.strip(),
                "duration": card.find('div', class_="detail").find_all('div')[2].find('span').text.strip(),
                "fees": card.find_all('div')[3].find('span').text.strip(),
                "seats": card.find_all('div')[4].find('span').text.strip(),
                "accepted_exams": [i.text.strip() for i in card.find_all('div', class_='accepted_exam')]
            }
            output[course['course_name']] = course
    except Exception as e:
        # print(f"Error processing courses for {base_url}: {e}... skipping")
        pass

    # for the admission page
    admission_page = requests.get(base_url + sub_urls[1])
    soup = bs4.BeautifulSoup(admission_page.content, 'html.parser')

    try:
        admission_content = {}
        for i in soup.find_all('div', class_='adm_process common'):
            heading = i.find('h2').text.strip()
            content = [j.text.strip() for j in i.find_all('li')]
            admission_content[heading] = content
    except Exception as e:
        pass

    output['admission_process'] = admission_content
    return output


colleges = []

for i in range(1, 2):
    url = base_url.format(number=i)
    colleges.extend(get_colleges(url))

all_details = {}
for i in colleges:
    try:
        college_details = get_college_details(i['url'])
        all_details[i['name']] = college_details
    except Exception as e:
        print(f"Error processing {i['name']}: {e}... skipping")

with open('colleges.json', 'w') as f:
    json.dump(all_details, f, indent=4)

print("Done")