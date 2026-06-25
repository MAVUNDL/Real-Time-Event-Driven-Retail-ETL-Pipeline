import multiprocessing
import time
from pipeline.realtime_pipeline import RealTimeETLPipeline
from pipeline.extract.extraction import KafkaExtractor
from pipeline.load.loading import ClickHouseLoader
from pipeline.transform.transformation import DataTransformer
from backend.simulator import RealTimeDataSimulator

def run_consumer_pipeline():
    """Background target process to run the infinite ETL listener."""
    extractor = KafkaExtractor(
        bootstrap_servers='127.0.0.1:9092',
        group_id='modular_etl_group',
        topics=['Synthetic_data']
    )
    
    transformer = DataTransformer()
    
    loader = ClickHouseLoader(
        host='127.0.0.1',
        port=8123,
        user='admin',
        password='adminpassword',
        table_name='default.synthetic_metrics'
    )
    
    pipeline = RealTimeETLPipeline(
        extractor=extractor,
        transformer=transformer,
        loader=loader,
        batch_size=200,
        max_wait_seconds=3.0
    )
    
    # This runs an infinite while loop waiting for messages
    pipeline.run()


if __name__ == "__main__":
    print("🛸 Launching Real-Time Data Engineering Platform...")

    # 1. Spawn the Consumer Pipeline in a separate, parallel background process
    consumer_process = multiprocessing.Process(target=run_consumer_pipeline, daemon=True)
    consumer_process.start()
    
    # Give the consumer 1 second to spin up, connect, and subscribe to Kafka
    time.sleep(1)

    # 2. Instantiate and run the Simulator on the Main Process
    simulator = RealTimeDataSimulator(
        bootstrap_servers='127.0.0.1:9092',
        config_path='backend/config/config.yaml',
        topic='Synthetic_data'
    )
    
    # Fire off the streaming generator loop!
    # As this runs, the background process will instantly consume the rows!
    simulator.simulate_stream(n_rows=5000, seed=42)

    print("\n✅ All 5,000 messages have been produced.")
    print("The ETL consumer will remain active. Press Ctrl+C to close the platform.")

    # Keep the main process alive so you can watch any trailing flushes arrive
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n🛑 Shutting down platform gracefully...")
        # Since daemon=True, the consumer process will kill itself automatically when main exits
        print("🏁 Done!")