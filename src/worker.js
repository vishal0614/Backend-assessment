require('dotenv').config();
const { initKafkaConsumer } = require('./kafka');
const { initRedis, setCache, isConnected: isRedisConnected } = require('./redis');
const { initDB, getAllRecords } = require('./db');

let systemReady = false;

async function initializeWorker() {
  try {
    await initDB();
    await initRedis();
    systemReady = true;
    console.log('Worker connected to Database and Redis. Ready to start consumer.');
  } catch (error) {
    console.error('Worker failed to initialize required core infrastructure:', error);
    process.exit(1);
  }
}

async function handleKafkaMessage(message) {
  console.log(`Worker received event: ${message.type || 'UNKNOWN'}`);
  
  if (!isRedisConnected()) {
    console.warn('Redis is currently disconnected, skipping cache update for this event.');
    // Ideally, throw an error to trigger a retry if the kafka consumer is configured to retry on error
    return;
  }

  try {
    console.log('Fetching fresh data from database...');
    // Simulated delay or actual data heavy lifting here
    const records = await getAllRecords();
    
    console.log(`Database returned ${records.length} records. Updating Redis cache...`);
    await setCache('all_records', records);
    
    console.log('Successfully refreshed Redis cache.');
  } catch (error) {
    console.error('Failed to process event and update cache:', error);
    throw error; // Let kafkajs handle retries by throwing
  }
}

async function start() {
  await initializeWorker();
  
  const topic = process.env.KAFKA_TOPIC || 'CSV_UPLOADED';
  console.log(`Starting Kafka consumer on topic: ${topic}`);
  
  // Start consuming
  await initKafkaConsumer(topic, handleKafkaMessage);
}

start().catch(error => {
  console.error('Fatal error starting worker:', error);
  process.exit(1);
});
