const { Kafka } = require("kafkajs");
const { Pool } = require("pg");

const pool = new Pool({
  host: "localhost",
  port: 5432,
  user: "ips",
  password: "ips",
  database: "ipsdb",
});

const kafka = new Kafka({
  clientId: "notification-service",
  brokers: ["localhost:9092"],
});

const consumer = kafka.consumer({ groupId: "notification-group" });

(async () => {
  await consumer.connect();

  await consumer.subscribe({ topic: "ips.tx.completed" });
  await consumer.subscribe({ topic: "ips.tx.failed" });
  await consumer.subscribe({ topic: "ips.tx.rejected" });

  console.log("Notification service started");

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      const data = JSON.parse(message.value.toString());
      const { txnId, payerId, payeeId, status } = data;

      const msg = `Transaction ${txnId} ${status}`;

      await pool.query(
        "insert into notifications(txn_id,user_id,message) values($1,$2,$3)",
        [txnId, payerId || payeeId, msg]
      );

      console.log(txnId, "NOTIFIED", topic);
    },
  });
})();
