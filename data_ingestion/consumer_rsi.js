const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'rsi-test-consumer',
  brokers: ['localhost:19092']
});

const consumer = kafka.consumer({ groupId: 'test-rsi-group' });

const run = async () => {
  await consumer.connect();
  await consumer.subscribe({ topic: 'rsi-data', fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      console.log(`Received message: ${message.value.toString()}`);
    }
  });
};

run().catch(console.error);
