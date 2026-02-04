const cors = require('cors');

const express = require("express");
const { Kafka } = require("kafkajs");
const { Pool } = require("pg");
const { v4: uuidv4 } = require("uuid");

const app = express();
app.use(express.json());
app.use(cors());
app.use(express.json());

// Postgres
const pool = new Pool({
  host: "localhost",
  port: 5432,
  user: "ips",
  password: "ips",
  database: "ipsdb",
});

// Kafka
const kafka = new Kafka({
  clientId: "intake-service",
  brokers: ["localhost:9092"],
});

const producer = kafka.producer();

(async () => {
  await producer.connect();
  console.log("Kafka connected");
})();

app.post("/api/tx/initiate", async (req, res) => {
  try {
    const { payerId, payeeId, amount } = req.body;

    if (!payerId || !payeeId || !amount) {
      return res.status(400).json({ error: "Missing fields" });
    }

    const txnId = uuidv4();

    await pool.query(
      "insert into transactions(txn_id,payer_id,payee_id,amount,status) values($1,$2,$3,$4,'RECEIVED')",
      [txnId, payerId, payeeId, amount]
    );

    await producer.send({
      topic: "ips.tx.received",
      messages: [
        {
          value: JSON.stringify({
            txnId,
            payerId,
            payeeId,
            amount,
            requestedAt: new Date().toISOString(),
          }),
        },
      ],
    });

    res.json({ txnId, status: "RECEIVED" });
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: "Internal error" });
  }
});

app.listen(3000, () => {
  console.log("Intake service running on port 3000");
});
