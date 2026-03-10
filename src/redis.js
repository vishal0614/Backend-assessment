const redis = require('redis');

let client;
let isConnected = false;

async function initRedis() {
  client = redis.createClient({
    url: process.env.REDIS_URL,
    socket: {
      reconnectStrategy: (retries) => {
        // Retry every 2 seconds, up to 10 times, then stop to prevent hang
        if (retries > 10) return new Error('Redis max retries reached');
        return 2000;
      }
    }
  });

  client.on('error', (err) => {
    console.error('Redis connection error:', err.message);
    isConnected = false;
  });

  client.on('connect', () => {
    console.log('Redis connected successfully.');
    isConnected = true;
  });

  try {
    await client.connect();
  } catch (err) {
    console.error('Initial Redis connection failed, continuing without cache.', err.message);
    isConnected = false;
  }
  
  return client;
}

async function getCache(key) {
  if (!isConnected) return null;
  try {
    const data = await client.get(key);
    return data ? JSON.parse(data) : null;
  } catch (err) {
    console.error('Error reading from Redis:', err.message);
    return null; // Fallback gracefully if error
  }
}

async function setCache(key, value, expiry = 3600) {
  if (!isConnected) return;
  try {
    await client.setEx(key, expiry, JSON.stringify(value));
  } catch (err) {
    console.error('Error writing to Redis:', err.message);
  }
}

module.exports = {
  initRedis,
  getCache,
  setCache,
  isConnected: () => isConnected
};
