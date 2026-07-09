import logging
from datetime import datetime, timedelta
from airflow.decorators import dag, task

# Initialize the Airflow standard logger
logger = logging.getLogger(__name__)

default_args = {
    'owner': 'data_engineer',
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}


@dag(
    dag_id='weather_ingestion_redis_stream',
    default_args=default_args,
    start_date=datetime(2026, 7, 9),
    schedule_interval='@hourly',
    catchup=False,
    tags=['ingestion', 'weather', 'bronze'],
)
def weather_ingestion_pipeline():
    @task()
    def fetch_weather_data() -> dict:
        """
        Fetches current weather telemetry from the Open-Meteo API.
        Validates the network response and the expected JSON schema.
        """
        import requests

        url = "https://api.open-meteo.com/v1/forecast"
        params = {
            "latitude": 48.8534,
            "longitude": 2.3488,
            "current": "temperature_2m,relative_humidity_2m,wind_speed_10m",
            "timezone": "auto"
        }

        logger.info(f"Initiating API request to {url} for coordinates: {params['latitude']}, {params['longitude']}")

        try:
            response = requests.get(url, params=params, timeout=10)
            response.raise_for_status()
            payload = response.json()

            # Data Validation: Ensure expected schema exists
            if 'current' not in payload:
                logger.error(f"Malformed API Response. Missing 'current' key. Payload preview: {str(payload)[:100]}")
                raise ValueError("API response schema validation failed.")

            logger.info("Successfully fetched and validated weather payload.")
            return payload

        except requests.exceptions.RequestException as e:
            logger.error(f"Network error during API extraction: {str(e)}")
            raise  # Re-raise to trigger Airflow's retry mechanism

    @task()
    def push_to_redis(weather_payload: dict):
        """
        Parses the validated weather payload and pushes specific metrics
        to a Redis Stream for real-time downstream consumption.
        """
        import redis

        logger.info("Attempting connection to Redis broker...")

        try:
            # Establish connection
            r = redis.Redis(host='redis', port=6379, db=0, decode_responses=True)
            r.ping()  # Actively test the connection before writing
        except redis.ConnectionError as e:
            logger.error(f"Failed to connect to Redis broker: {str(e)}")
            raise

        current_data = weather_payload.get('current', {})

        stream_payload = {
            'timestamp': str(current_data.get('time', '')),
            'temperature': str(current_data.get('temperature_2m', '')),
            'humidity': str(current_data.get('relative_humidity_2m', '')),
            'wind_speed': str(current_data.get('wind_speed_10m', ''))
        }

        try:
            message_id = r.xadd('weather_stream', stream_payload, id='*')
            logger.info(f"Successfully published event to 'weather_stream'. Message ID: {message_id}")
        except redis.RedisError as e:
            logger.error(f"Failed to publish event to Redis Stream: {str(e)}")
            raise

    # Define the execution flow dependency
    raw_data = fetch_weather_data()
    push_to_redis(raw_data)


# Instantiate the DAG
dag_instance = weather_ingestion_pipeline()