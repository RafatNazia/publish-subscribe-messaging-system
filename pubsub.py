from collections import defaultdict
from dataclasses import dataclass
from queue import Queue
from threading import Thread
from time import sleep


@dataclass
class Message:
    topic: str
    payload: str


class Subscriber:
    def __init__(self, name: str):
        self.name = name
        self.inbox = Queue()
        self.running = True

    def notify(self, message: Message) -> None:
        self.inbox.put(message)

    def listen(self) -> None:
        while self.running:
            message = self.inbox.get()
            if message.payload == "__STOP__":
                break
            print(f"[{self.name}] received on {message.topic}: {message.payload}")

    def stop(self) -> None:
        self.running = False
        self.inbox.put(Message("system", "__STOP__"))


class Broker:
    def __init__(self):
        self.subscribers = defaultdict(list)

    def subscribe(self, topic: str, subscriber: Subscriber) -> None:
        self.subscribers[topic].append(subscriber)
        print(f"{subscriber.name} subscribed to {topic}")

    def publish(self, topic: str, payload: str) -> None:
        message = Message(topic, payload)
        for subscriber in self.subscribers[topic]:
            subscriber.notify(message)


def main():
    broker = Broker()
    analytics = Subscriber("analytics-service")
    notification = Subscriber("notification-service")
    audit = Subscriber("audit-service")

    workers = [Thread(target=s.listen) for s in (analytics, notification, audit)]
    for worker in workers:
        worker.start()

    broker.subscribe("orders", analytics)
    broker.subscribe("orders", notification)
    broker.subscribe("payments", audit)
    broker.subscribe("payments", analytics)

    broker.publish("orders", "Order #1001 created")
    broker.publish("payments", "Payment received for Order #1001")
    broker.publish("orders", "Order #1001 shipped")

    sleep(0.5)
    for subscriber in (analytics, notification, audit):
        subscriber.stop()
    for worker in workers:
        worker.join()


if __name__ == "__main__":
    main()
