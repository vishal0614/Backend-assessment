require('dotenv').config();
const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: process.env.KAFKA_CLIENT_ID || 'backend-assessment-client',
  brokers: [process.env.KAFKA_BROKERS || 'localhost:9092'],
  retry: {
    initialRetryTime: 100,
    retries: 5
  }
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: process.env.KAFKA_GROUP_ID || 'backend-assessment-group' });

let producerConnected = false;

async function initKafkaProducer() {
  try {
    await producer.connect();
    producerConnected = true;
    console.log('Kafka Producer connected successfully.');
  } catch (error) {
    console.error('Error connecting Kafka Producer:', error);
    producerConnected = false;
  }
}

async function publishEvent(topic, message) {
  if (!producerConnected) {
    // If producer is not connected, we log and perhaps try to reconnect, or just fail based on requirement.
    console.warn('Cannot publish to Kafka, producer not connected. Storing log only.');
    return;
  }
  
  try {
    await producer.send({
      topic,
      messages: [ { value: JSON.stringify(message) } ],
    });
    console.log(`Published event to topic ${topic}:`, message.type || 'UNKNOWN');
  } catch (error) {
    console.error('Error publishing to Kafka:', error);
  }
}

async function initKafkaConsumer(topic, messageHandler) {
  try {
    await consumer.connect();
    console.log('Kafka Consumer connected successfully.');
    
    await consumer.subscribe({ topic, fromBeginning: true });
    
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const value = message.value.toString();
        console.log(`Received message from partition ${partition} on topic ${topic}`);
        try {
          const parsedMessage = JSON.parse(value);
          await messageHandler(parsedMessage);
        } catch (error) {
          console.error('Error handling Kafka message:', error);
        }
      },
    });
  } catch (error) {
    console.error('Error in Kafka Consumer:', error);
    // Exit process on consumer failure to allow container restart mechanism
    process.exit(1);
  }
}

module.exports = {
  initKafkaProducer,
  publishEvent,
  initKafkaConsumer,
};
