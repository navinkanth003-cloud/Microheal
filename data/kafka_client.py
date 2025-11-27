import json
import time
import numpy as np
from datetime import datetime, timezone

class KafkaTelemetryConsumer:
    def __init__(self, topic, bootstrap_servers='localhost:9092', mock=False):
        self.topic = topic
        self.mock = mock
        self.consumer = None
        
        if not self.mock:
            try:
                from kafka import KafkaConsumer
                self.consumer = KafkaConsumer(
                    self.topic,
                    bootstrap_servers=bootstrap_servers,
                    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                    auto_offset_reset='latest'
                )
            except ImportError:
                print("Error: 'kafka-python' library not found. Please install it or use mock=True.")
                raise
            except Exception as e:
                print(f"Error connecting to Kafka: {e}")
                raise

    def consume_messages(self, timeout_ms=1000):
        """
        Consume messages from Kafka (or generate mock ones).
        Returns a list of dicts.
        """
        if self.mock:
            return self._mock_consume()
            
        if not self.consumer:
            return []
            
        messages = []
        # Poll for messages
        # Note: kafka-python poll returns a dict {TopicPartition: [records]}
        raw_msgs = self.consumer.poll(timeout_ms=timeout_ms)
        
        for tp, records in raw_msgs.items():
            for record in records:
                messages.append(record.value)
                
        return messages

    def _mock_consume(self):
        """
        Generate synthetic real-time events.
        """
        # Simulate random arrival of events
        if np.random.random() > 0.3: # 30% chance of no events in this poll
            return []
            
        events = []
        services = ["auth", "payment", "order"]
        endpoints = {"auth": ["/login"], "payment": ["/pay"], "order": ["/checkout"]}
        
        now = datetime.now(timezone.utc).isoformat()
        
        # Generate a batch of events
        for _ in range(np.random.randint(1, 5)):
            svc = np.random.choice(services)
            ep = np.random.choice(endpoints[svc])
            
            # Values
            p95 = 100 + np.random.normal(0, 20)
            # Inject spike
            if np.random.random() < 0.05:
                p95 += 300
                
            event = {
                "timestamp": now,
                "service": svc,
                "endpoint": ep,
                "p95_latency_ms": float(p95),
                "p50_latency_ms": float(p95 * 0.5),
                "error_rate": float(np.random.beta(1, 100)),
                "rps": float(50 + np.random.normal(0, 10)),
                "cpu_percent": float(40 + np.random.normal(0, 5)),
                "heap_mb": float(500 + np.random.normal(0, 50))
            }
            events.append(event)
            
        return events
