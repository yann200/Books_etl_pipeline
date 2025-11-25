from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import requests
from bs4 import BeautifulSoup
import pandas as pd

# Base URLs
base_url = 'https://books.toscrape.com/catalogue/page-{}.html'

GBP_TO_EUR = 1.15  # taux de conversion fictif

def convert_rating_to_number(rating_text):
    rating_dict = {
        'One': 1,
        'Two': 2,
        'Three': 3,
        'Four': 4,
        'Five': 5
    }
    return rating_dict.get(rating_text, 0)

def get_books_data(ti):
    books = []
    for page in range(1, 11):
        url = base_url.format(page)
        response = requests.get(url)
        soup = BeautifulSoup(response.content, 'html.parser')

        for book in soup.find_all('article', class_='product_pod'):
            title = book.h3.a['title']
            price_text = book.find('p', class_='price_color').text.replace('£', '').strip()
            availability = book.find('p', class_='instock availability').text.strip()
            rating_text = book.p['class'][1]
            rating = convert_rating_to_number(rating_text)

            try:
                price_gbp = float(price_text)
                price_eur = round(price_gbp * GBP_TO_EUR, 2)
            except ValueError:
                price_eur = None

            books.append({
                'Title': title,
                'Price_EUR': price_eur,
                'Availability': availability,
                'Rating': rating
            })

    df = pd.DataFrame(books)
    df.drop_duplicates(subset="Title", inplace=True)
    ti.xcom_push(key='book_data', value=df.to_dict('records'))

def insert_books_to_postgres(ti):
    book_data = ti.xcom_pull(key='book_data', task_ids='extract_books')
    if not book_data:
        raise ValueError("No book data found")

    postgres_hook = PostgresHook(postgres_conn_id='books_connection')
    insert_query = """
    INSERT INTO books (title, price_eur, availability, rating)
    VALUES (%s, %s, %s, %s)
    """
    for book in book_data:
        postgres_hook.run(insert_query, parameters=(
            book['Title'],
            book['Price_EUR'],
            book['Availability'],
            book['Rating']
        ))

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 6, 20),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'books_to_scrape_etl',
    default_args=default_args,
    description='Scrape books.toscrape.com and store in Postgres with EUR conversion',
    schedule_interval=timedelta(days=1),
)

create_table_task = PostgresOperator(
    task_id='create_books_table',
    postgres_conn_id='books_connection',
    sql="""
   -- Supprimer la table si elle existe déjà
DROP TABLE IF EXISTS books;

-- Recréer la table avec les colonnes attendues par ton DAG
CREATE TABLE books (
    id SERIAL PRIMARY KEY,
    title TEXT NOT NULL,
    price_eur NUMERIC(10,2) NOT NULL,
    availability TEXT,
    rating INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

    """,
    dag=dag,
)

extract_books_task = PythonOperator(
    task_id='extract_books',
    python_callable=get_books_data,
    dag=dag,
)

load_books_task = PythonOperator(
    task_id='load_books',
    python_callable=insert_books_to_postgres,
    dag=dag,
)

extract_books_task >> create_table_task >> load_books_task