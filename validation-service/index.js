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
  clientId: "validation-service",
  brokers: ["localhost:9092"],
});

const consumer = kafka.consumer({ groupId: "validation-group" });
const producer = kafka.producer();

(async () => {
  await consumer.connect();
  await producer.connect();

  await consumer.subscribe({ topic: "ips.tx.received", fromBeginning: true });

  console.log("Validation service started");

  await consumer.run({
    eachMessage: async ({ message }) => {
      const data = JSON.parse(message.value.toString());
      const { txnId, payerId, payeeId, amount } = data;

      let status = "VALIDATED";
      let reason = "";

      if (amount <= 0) {
        status = "REJECTED";
        reason = "AMOUNT_INVALID";
      }

      if (payerId === payeeId) {
        status = "REJECTED";
        reason = "SELF_TRANSFER";
      }

      await pool.query("update transactions set status=$1 where txn_id=$2", [
        status,
        txnId,
      ]);

      await pool.query(
        "insert into txn_events(txn_id,event_type,payload) values($1,$2,$3)",
        [txnId, status, data]
      );

      const topic =
        status === "VALIDATED" ? "ips.tx.validated" : "ips.tx.rejected";

      await producer.send({
        topic,
        messages: [
          {
            value: JSON.stringify({ ...data, status, reason }),
          },
        ],
      });

      console.log(txnId, status);
    },
  });
})();
