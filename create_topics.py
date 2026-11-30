from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from config import BOOTSTRAP_SERVERS, TOPICS, TOPIC_SUFFIX


def main():
    admin_client = KafkaAdminClient(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        client_id=f"topics_{TOPIC_SUFFIX}",
    )
    try:
        for topic in TOPICS:
            try:
                admin_client.create_topics([
                    NewTopic(topic, num_partitions=2, replication_factor=1)
                ])
            except TopicAlreadyExistsError:
                pass

        print("Topics:")
        [print(topic) for topic in sorted(admin_client.list_topics()) if TOPIC_SUFFIX in topic]
    finally:
        admin_client.close()


if __name__ == "__main__":
    main()
