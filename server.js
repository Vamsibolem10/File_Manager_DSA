require('dotenv').config();
const express = require('express');
const mongoose = require('mongoose');
const cors = require('cors');

const app = express();
const PORT = process.env.PORT || 3000;

// Middleware
app.use(cors());
app.use(express.json({ limit: '500mb' })); // Support extreme large base64 file payloads
app.use(express.urlencoded({ limit: '500mb', extended: true }));

// MongoDB Connection
mongoose.connect(process.env.MONGODB_URI || 'mongodb://127.0.0.1:27017/nexusfs')
  .then(() => console.log('✅ Connected to MongoDB (nexusfs database)'))
  .catch(err => console.error('❌ MongoDB Connection Error:', err));

// Core System State (Memory allocations, Queues, System Meta)
const NexusStateSchema = new mongoose.Schema({
    _id: { type: String, default: 'primary_disk' },
    memory: { type: Array, default: [] },
    queue: { type: Object, default: { jobs: [], isProcessing: false } },
    meta: { type: Object, default: {} }
});
const NexusState = mongoose.model('NexusState', NexusStateSchema, 'SystemConfig');

// Decentralized File Nodes (Hassle-free Compass viewing)
const FileSchema = new mongoose.Schema({
    id: String, 
    name: String, 
    isFolder: Boolean, 
    parentId: String, 
    size: Number, 
    date: String, 
    targetId: String, 
    content: String
});
const FileNodeModel = mongoose.model('FileNode', FileSchema, 'VisualFileSystem');

// Intelligent Sharding for Gigantic Files
const ChunkSchema = new mongoose.Schema({ fileId: String, index: Number, data: String });
const ChunkModel = mongoose.model('FileChunk', ChunkSchema, 'LargeFileSectors');

app.post('/api/init', async (req, res) => {
    try {
        // Atomic Upsert: If the disk doesn't exist, create it with default values immediately
        const state = await NexusState.findOneAndUpdate(
            { _id: 'primary_disk' },
            { $setOnInsert: { memory: [], queue: { jobs: [], isProcessing: false }, meta: {} } },
            { upsert: true, returnDocument: 'after', setDefaultsOnInsert: true }
        );
        
        // Assembly of decentralized File Shards
        const filesDb = await FileNodeModel.find();
        const files = [];
        for (let f of filesDb) {
            let fileObj = f.toObject();
            if (fileObj.content === 'CHUNKS_ARCHIVED') {
                const chunks = await ChunkModel.find({ fileId: f.id }).sort({ index: 1 });
                fileObj.content = chunks.map(c => c.data).join('');
            }
            files.push(fileObj);
        }

        res.json({ success: true, data: { ...state.toObject(), files } });
    } catch (e) {
        console.error("Init Error: ", e);
        res.status(500).json({ success: false, error: e.message });
    }
});

// Update Disk State
app.post('/api/save', async (req, res) => {
    try {
        const { files, memory, queue, meta } = req.body;
        
        // 1. Core State Layer sync
        await NexusState.findByIdAndUpdate('primary_disk', { memory, queue, meta }, { upsert: true });

        if (files) {
            const CHUNK_SIZE = 10000000; // ~10MB String Partitions
            const incomingIds = files.map(f => f.id);
            
            // Cleanup deleted orphan files & chunks instantly
            await FileNodeModel.deleteMany({ id: { $nin: incomingIds } });
            await ChunkModel.deleteMany({ fileId: { $nin: incomingIds } });

            // High-Performance Bulk Upsert Algorithm
            const bulkOps = [];
            for (const f of files) {
                // If the file breaches standard size logic, shard its payload recursively
                if (f.content && f.content.length > CHUNK_SIZE) {
                    const rawStr = f.content;
                    f.content = 'CHUNKS_ARCHIVED'; // Replace actual string with macro-token
                    
                    await ChunkModel.deleteMany({ fileId: f.id }); // Clear previous
                    const chunksToInsert = [];
                    for (let i = 0; i < rawStr.length; i += CHUNK_SIZE) {
                        chunksToInsert.push({ fileId: f.id, index: i, data: rawStr.substring(i, Math.min(i + CHUNK_SIZE, rawStr.length)) });
                    }
                    if (chunksToInsert.length > 0) await ChunkModel.insertMany(chunksToInsert);
                } else {
                    // Small local file, standard save, clear orphan chunks if it was previously huge
                    await ChunkModel.deleteMany({ fileId: f.id });
                }

                bulkOps.push({
                    updateOne: { filter: { id: f.id }, update: { $set: f }, upsert: true }
                });
            }
            if (bulkOps.length > 0) await FileNodeModel.bulkWrite(bulkOps);
        }

        res.json({ success: true });
    } catch (e) {
        console.error("Save Error: ", e);
        res.status(500).json({ success: false, error: e.message });
    }
});

// Format Disk (Wipe Deep Sector Data)
app.post('/api/format', async (req, res) => {
    try {
        await FileNodeModel.deleteMany({});
        await ChunkModel.deleteMany({});
        await NexusState.findByIdAndUpdate('primary_disk', {
            memory: [], queue: { jobs: [], isProcessing: false }, meta: {}
        });
        res.json({ success: true });
    } catch (e) {
        res.status(500).json({ success: false, error: e.message });
    }
});

const { exec } = require('child_process');

// Serve the frontend automatically
app.use(express.static(__dirname));

app.listen(PORT, () => {
    console.log(`🚀 NexusFS Backend Server running at http://localhost:${PORT}`);
    console.log(`✨ Automatically opening browser...`);
    
    // Auto-launch the app natively based on the OS (Optimized for Windows)
    const url = `http://localhost:${PORT}`;
    const command = process.platform === 'win32' ? `start ${url}` : process.platform === 'darwin' ? `open ${url}` : `xdg-open ${url}`;
    
    exec(command, (err) => {
        if (err) console.error("Failed to auto-open browser. Please manually navigate to: " + url);
    });
});
