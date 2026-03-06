const express = require("express");
const kafka = require("kafka-node");

const app = express();

const Producer = kafka.Producer;
const client = new kafka.KafkaClient({ kafkaHost: "localhost:9092" });
const producer = new Producer(client);

producer.on("ready", () => {
  console.log("Kafka Producer Ready");
});

app.get("/", (req, res) => {
  const log = {
    endpoint: "/",
    timestamp: Date.now(),
    responseTime: Math.floor(Math.random() * 500),
    status: 200,
  };

  const payload = [
    {
      topic: "logs",
      messages: JSON.stringify(log),
    },
  ];

  producer.send(payload, (err) => {
    if (err) console.log(err);
  });

  res.send("Request logged");
});

app.listen(3001, () => {
  console.log("API running");
});
