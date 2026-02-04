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
  clientId: "ledger-service",
  brokers: ["localhost:9092"],
});

const consumer = kafka.consumer({ groupId: "ledger-group" });
const producer = kafka.producer();

(async () => {
  await consumer.connect();
  await producer.connect();

  await consumer.subscribe({ topic: "ips.tx.validated", fromBeginning: true });

  console.log("Ledger service started");

  await consumer.run({
    eachMessage: async ({ message }) => {
      const data = JSON.parse(message.value.toString());
      const { txnId, payerId, payeeId, amount } = data;

      const client = await pool.connect();

      try {
        await client.query("BEGIN");

        const payer = await client.query(
          "select balance from wallet_accounts where account_id=$1 for update",
          [payerId]
        );

        if (!payer.rows.length || payer.rows[0].balance < amount) {
          await client.query(
            "update transactions set status='FAILED' where txn_id=$1",
            [txnId]
          );

          await producer.send({
            topic: "ips.tx.failed",
            messages: [{ value: JSON.stringify({ ...data, status: "FAILED" }) }],
          });

          await client.query("ROLLBACK");
          console.log(txnId, "FAILED");
          return;
        }

        await client.query(
          "update wallet_accounts set balance=balance-$1 where account_id=$2",
          [amount, payerId]
        );

        await client.query(
          "update wallet_accounts set balance=balance+$1 where account_id=$2",
          [amount, payeeId]
        );

        await client.query(
          "insert into ledger_entries(txn_id,account_id,dr_cr,amount) values($1,$2,'DR',$3)",
          [txnId, payerId, amount]
        );

        await client.query(
          "insert into ledger_entries(txn_id,account_id,dr_cr,amount) values($1,$2,'CR',$3)",
          [txnId, payeeId, amount]
        );

        await client.query(
          "update transactions set status='COMPLETED' where txn_id=$1",
          [txnId]
        );

        await client.query("COMMIT");

        await producer.send({
          topic: "ips.tx.completed",
          messages: [{ value: JSON.stringify({ ...data, status: "COMPLETED" }) }],
        });

        console.log(txnId, "COMPLETED");
      } catch (err) {
        await client.query("ROLLBACK");
        console.error(err);
      } finally {
        client.release();
      }
    },
  });
})();
