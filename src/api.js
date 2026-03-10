require('dotenv').config();
const express = require('express');
const multer = require('multer');
const { parse } = require('csv-parse/sync');
const { initDB, upsertRecord, getAllRecords } = require('./db');
const { initRedis, getCache, setCache } = require('./redis');
const { initKafkaProducer, publishEvent } = require('./kafka');

const app = express();
const port = process.env.PORT || 3000;

// Set up multer for reasonable size in-memory uploads
const upload = multer({ 
  storage: multer.memoryStorage(),
  limits: { fileSize: 10 * 1024 * 1024 } // 10MB limit
});

let systemReady = false;

// Initialize all infrastructure connections
async function initializeSystem() {
  try {
    await initDB();
    await initRedis();
    await initKafkaProducer();
    systemReady = true;
    console.log('API Server connected to all required infrastructure.');
  } catch (error) {
    console.error('Failed to initialize some infrastructure components:', error);
    // Depending on requirement, we might exit, but here we allow it to stay up and fail gracefully on specific endpoints
    systemReady = true; 
  }
}

app.post('/upload', upload.single('file'), async (req, res) => {
  if (!systemReady) {
    return res.status(503).json({ error: 'System not fully initialized yet.' });
  }

  if (!req.file) {
    return res.status(400).json({ error: 'No CSV file uploaded.' });
  }

  try {
    const fileContent = req.file.buffer.toString('utf-8');
    
    // Parse CSV
    const records = parse(fileContent, {
      columns: true,
      skip_empty_lines: true,
      trim: true
    });

    if (records.length === 0) {
      return res.status(400).json({ error: 'CSV file is empty or improperly formatted.' });
    }

    const processedIds = [];
    const errors = [];

    // Process each record
    for (const [index, record] of records.entries()) {
      const { id, name, email } = record;

      if (!id || !name || !email) {
        errors.push(`Row ${index + 2}: Missing required fields (id, name, email).`);
        continue;
      }

      try {
        await upsertRecord(id, name, email);
        processedIds.push(id);
      } catch (err) {
        errors.push(`Row ${index + 2}: Database error - ${err.message}`);
      }
    }

    // Publish event if we processed at least one valid row
    if (processedIds.length > 0) {
      const eventMessage = {
        type: 'CSV_PROCESSED',
        timestamp: new Date().toISOString(),
        details: {
          insertedCount: processedIds.length,
          batchPreview: processedIds.slice(0, 10)
        }
      };

      await publishEvent(process.env.KAFKA_TOPIC || 'CSV_UPLOADED', eventMessage);
    }

    res.json({
      message: 'Upload processing completed.',
      summary: {
        totalRows: records.length,
        successful: processedIds.length,
        failed: errors.length
      },
      errors: errors.length > 0 ? errors : undefined
    });

  } catch (error) {
    console.error('Upload Error:', error);
    res.status(500).json({ error: 'Failed to process CSV file.', details: error.message });
  }
});

app.get('/records', async (req, res) => {
  if (!systemReady) {
    return res.status(503).json({ error: 'System not fully initialized yet.' });
  }

  const CACHE_KEY = 'all_records';

  try {
    // 1. Try Cache First
    const cachedData = await getCache(CACHE_KEY);
    
    if (cachedData) {
      return res.json({
        source: 'cache',
        count: cachedData.length,
        data: cachedData
      });
    }

    // 2. Cache Miss or Fallback - query DB
    const records = await getAllRecords();

    // 3. Update Cache in background (best effort)
    setCache(CACHE_KEY, records).catch(e => console.error('Background cache update failed', e));

    return res.json({
      source: 'database',
      count: records.length,
      data: records
    });

  } catch (error) {
    console.error('Fetch API Error:', error);
    res.status(500).json({ error: 'Failed to retrieve records.' });
  }
});

initializeSystem().then(() => {
  app.listen(port, () => {
    console.log(`API Server running on port ${port}`);
  });
});

module.exports = app; // Export for testing
