import multiprocessing
import time
from pipeline.realtime_pipeline import RealTimeETLPipeline
from pipeline.extract.extraction import KafkaExtractor
from pipeline.load.loading import ClickHouseSink
from pipeline.transform.transformation import DataTransformer
from backend.simulator import RealTimeDataSimulator


def run_consumer_pipeline():
    extractor = KafkaExtractor(
        bootstrap_servers='127.0.0.1:9092',
        group_id='modular_etl_group',
        topics=['Synthetic_data']
    )

    transformer = DataTransformer()

    loader = ClickHouseSink(
        host='127.0.0.1',
        port=8123,
        user='admin',
        password='adminpassword',
        table_name='default.synthetic_metrics',
        batch_size=200,
        flush_interval_ms=3000
    )

    pipeline = RealTimeETLPipeline(
        extractor=extractor,
        transformer=transformer,
        loader=loader
    )

    pipeline.run()


if __name__ == "__main__":
    print("🛸 Launching Real-Time Data Engineering Platform...")

    consumer_process = multiprocessing.Process(target=run_consumer_pipeline, daemon=True)
    consumer_process.start()

    time.sleep(2)

    simulator = RealTimeDataSimulator(
        bootstrap_servers='127.0.0.1:9092',
        config_path='backend/config/config.yaml',
        topic='Synthetic_data'
    )

    simulator.simulate_stream(n_rows=1000, seed=42)

    print("\n✅ All messages have been produced.")
    print("Consumer pipeline is active. Press Ctrl+C to stop.")

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n🛑 Shutting down...")
        print("🏁 Done!")