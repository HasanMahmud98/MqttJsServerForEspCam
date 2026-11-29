
const express = require("express");
const mqtt = require("mqtt");
const http = require("http");
const { Server } = require("socket.io");
const fs = require("fs");
const path = require("path");
const sharp = require("sharp");
const Tesseract = require("tesseract.js");
const { log } = require("console");

// =====================================
// 1. SERVER CONFIGURATION
// =====================================

const PORT = 3000;

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const IMAGE_DIR = path.join(__dirname, "images");

if (!fs.existsSync(IMAGE_DIR)) {
    fs.mkdirSync(IMAGE_DIR, { recursive: true });
}

app.use(express.static(path.join(__dirname, "public")));
app.use("/images", express.static(IMAGE_DIR));

// =====================================
// 2. MQTT CONFIGURATION
// =====================================

// Example: Local Mosquitto broker
const MQTT_URL = "mqtt://myems.bdcom.com:1883";

const MQTT_OPTIONS = {
    clientId: "NodeJS_Camera_Server",
    username: "bdcom9",
    password: "9512",
    clean: true,
    reconnectPeriod: 3000
};

const TOPIC_META = "bdcom/camera/meta";
const TOPIC_IMAGE = "bdcom/camera/chunk";

// =====================================
// 3. GLOBAL VARIABLES
// =====================================

let brokerConnected = false;

let totalImages = 0;
let lastImageTime = null;

const devices = {};

// Image assembly storage
const pendingImages = new Map();

const MAX_IMAGE_SIZE = 5 * 1024 * 1024; // 5 MB
const MAX_PENDING_IMAGES = 20;
const IMAGE_TIMEOUT = 30000;

// =====================================
// 4. MQTT CONNECTION
// =====================================

const mqttClient = mqtt.connect(
    MQTT_URL,
    MQTT_OPTIONS
);

mqttClient.on("connect", () => {

    console.log("MQTT Broker Connected");

    brokerConnected = true;

    mqttClient.subscribe(
        [TOPIC_META, TOPIC_IMAGE],
        { qos: 0 },
        (err) => {

            if (err) {
                console.error("MQTT Subscribe Error:", err);
                return;
            }

            console.log("Subscribed to camera topics");
        }
    );

    emitStatus();
});

mqttClient.on("reconnect", () => {

    console.log("MQTT Reconnecting...");
});

mqttClient.on("offline", () => {

    brokerConnected = false;

    console.log("MQTT Broker Offline");

    emitStatus();
});

mqttClient.on("error", (err) => {

    console.error("MQTT Error:", err.message);
});

// =====================================
// 5. DASHBOARD STATUS
// =====================================

function emitStatus() {

    io.emit("systemStatus", {

        brokerConnected,

        totalImages,

        lastImageTime,

        devices: Object.values(devices)

    });
}

// =====================================
// 6. RECEIVE MQTT MESSAGES
// =====================================

mqttClient.on("message", async (topic, message) => {

    try {

        if (topic === TOPIC_META) {

            receiveMetadata(message);

        } else if (topic === TOPIC_IMAGE) {

           await receiveImageChunk(message);
        }

    } catch (err) {

        console.error("Message processing error:", err.message);
    }
});

// =====================================
// 7. RECEIVE IMAGE METADATA
// =====================================

function receiveMetadata(message) {

    const meta = JSON.parse(message.toString());

    const device = String(meta.device || "");

    const imageID = Number(meta.image_id);

    const totalChunks = Number(meta.chunks);

    const imageSize = Number(meta.size);

    const width = Number(meta.width);

    const height = Number(meta.height);

    if (
        !/^[a-zA-Z0-9_-]{1,64}$/.test(device) ||
        !Number.isInteger(imageID) ||
        imageID < 0 ||
        imageID > 0xFFFFFFFF ||
        !Number.isInteger(totalChunks) ||
        totalChunks < 1 ||
        totalChunks > 6000 ||
        !Number.isInteger(imageSize) ||
        imageSize < 1 ||
        imageSize > MAX_IMAGE_SIZE ||
        !Number.isInteger(width) ||
        width < 1 ||
        !Number.isInteger(height) ||
        height < 1 ||
        meta.format !== "JPEG"
    ) {

        console.log("Invalid image metadata");

        return;
    }

    const key = `${device}_${imageID}`;

    if (pendingImages.has(key)) {

        console.log("Duplicate image metadata:", key);

        return;
    }

    if (pendingImages.size >= MAX_PENDING_IMAGES) {

        console.log("Too many pending images");

        return;
    }

    const capture = {

        device,

        imageID,

        totalChunks,

        imageSize,

        width,

        height,

        chunks: new Map(),

        receivedBytes: 0,

        receivedAt: Date.now()

    };

    pendingImages.set(key, capture);

    devices[device] = {

        device,

        status: "Online",

        lastSeen: new Date().toISOString()

    };

    console.log(
        `Metadata received: ${key}, ${imageSize} bytes, ${totalChunks} chunks`
    );

    tryCompleteImage(key);

    emitStatus();
}

// =====================================
// 8. RECEIVE IMAGE CHUNKS
// =====================================

async function receiveImageChunk(message) {

    if (message.length < 9) {

        console.log("Invalid image chunk");

        return;
    }

    // Extract image ID
    const imageID = message.readUInt32BE(0);

    // Extract chunk index
    const chunkIndex = message.readUInt16BE(4);

    // Extract total chunks
    const totalChunks = message.readUInt16BE(6);

    // Extract JPEG data
    const imageData = message.subarray(8);

    if (
        totalChunks < 1 ||
        chunkIndex >= totalChunks ||
        imageData.length < 1 ||
        imageData.length > 1024
    ) {

        console.log("Invalid chunk information");

        return;
    }

    // Current ESP32 example uses one device.
    // For multiple devices, add device ID to chunk headers.
    const candidates = Array.from(pendingImages.entries())
        .filter(([key, item]) =>
            item.imageID === imageID &&
            item.totalChunks === totalChunks
        );

    if (candidates.length !== 1) {

        console.log(
            "Chunk cannot be matched to one pending image:",
            imageID
        );

        return;
    }

    const [key, capture] = candidates[0];

    // Ignore duplicate chunks
    if (capture.chunks.has(chunkIndex)) {

        return;
    }

    // Prevent oversized images
    if (
        capture.receivedBytes + imageData.length >
        capture.imageSize
    ) {

        console.log("Image size limit exceeded");

        pendingImages.delete(key);

        return;
    }

    // Store chunk
    capture.chunks.set(
        chunkIndex,
        Buffer.from(imageData)
    );

    capture.receivedBytes += imageData.length;

    console.log(
        `Image ${imageID}: chunk ${chunkIndex + 1}/${totalChunks}`
    );

    await tryCompleteImage(key);
}

// =====================================
// 9. RECONSTRUCT JPEG IMAGE
// =====================================

async function  tryCompleteImage(key) {

    const capture = pendingImages.get(key);

    if (!capture) return;

    if (capture.chunks.size !== capture.totalChunks) {

        return;
    }

    if (capture.receivedBytes !== capture.imageSize) {

        console.log("Image size mismatch:", key);

        pendingImages.delete(key);

        return;
    }

    const orderedChunks = [];

    for (
        let i = 0;
        i < capture.totalChunks;
        i++
    ) {

        const chunk = capture.chunks.get(i);

        if (!chunk) return;

        orderedChunks.push(chunk);
    }

    const jpeg = Buffer.concat(orderedChunks);

    // Validate JPEG start and end markers
    if (
        jpeg.length < 4 ||
        jpeg[0] !== 0xFF ||
        jpeg[1] !== 0xD8 ||
        jpeg[jpeg.length - 2] !== 0xFF ||
        jpeg[jpeg.length - 1] !== 0xD9
    ) {

        console.log("Invalid JPEG image:", key);

        pendingImages.delete(key);

        return;
    }

    await saveImage(capture, jpeg);

    pendingImages.delete(key);
}




async function readMeterValues(jpeg) {

    // Crop coordinates for the original 240x320 image
const regions = [
    { left: 50, top: 84, width: 155, height: 48 },
    { left: 50, top: 125, width: 155, height: 48 },
    { left: 50, top: 166, width: 155, height: 48 }
];

    const worker = await Tesseract.createWorker("eng");

    await worker.setParameters({
        tessedit_pageseg_mode: "7",
        tessedit_char_whitelist: "0123456789."
    });

    const voltage = [];

    for (let i = 0; i < regions.length; i++) {

        const cropped = await sharp(jpeg)
            .extract(regions[i])
            .resize({ width: 900 })
            .grayscale()
            .normalize()
            .sharpen()
            .png()
            .toBuffer();

        // Save cropped images for inspection
        await sharp(cropped)
            .toFile(
                path.join(IMAGE_DIR, `ocr_debug_${i + 1}.png`)
            );

        // OCR recognition
        const result = await worker.recognize(cropped);

        const text = result.data.text.trim();

        console.log(`Reading ${i + 1} Raw OCR:`, text);

        // Extract decimal value
        const match = text.match(/\d{2,3}\.\d/);

        const value = match ? Number(match[0]) : null;

        voltage.push(value);

        console.log(`Reading ${i + 1} Value:`, value);
    }

    await worker.terminate();

    console.log("Final OCR Values:", voltage);

    return voltage;
}


// =====================================
// 10. SAVE IMAGE
// =====================================

// function saveImage(capture, jpeg) {

//     const timestamp = new Date();

//     const dateText = timestamp
//         .toISOString()
//         .replace(/[:.]/g, "-");

//     const filename =
//         `${capture.device}_${capture.imageID}_${dateText}.jpg`;

//     const filePath = path.join(IMAGE_DIR, filename);
    
//     sharp(jpeg)
//     .rotate(90)  // 90 degrees RIGHT (clockwise)
//     .jpeg({ quality: 95 })
//     .toFile(filePath)
//     .then(async () => {

//         totalImages++;

//         lastImageTime = timestamp.toISOString();

//         devices[capture.device] = {
//             device: capture.device,
//             status: "Online",
//             lastSeen: lastImageTime
//         };

//         const imageInfo = {
//             device: capture.device,
//             imageID: capture.imageID,
//             filename,
//             url: `/images/${filename}`,
//             width: capture.height,
//             height: capture.width,
//             size: fs.statSync(filePath).size,
//             receivedAt: lastImageTime
//         };

//         const imageBuffer = await fs.promises.readFile(filePath);
//         console.log("Image Saved:", imageBuffer);
//         // Run OCR on original image
//         const voltage = await readMeterValues(imageBuffer);

//         console.log("OCR Voltage Values:", voltage);

//         // Update dashboard
//         io.emit("newImage", imageInfo);

//         emitStatus();

//     })
//     .catch(err => {
//         console.error("Image Rotation/Save Failed:", err);
//     });

// }
async function saveImage(capture, jpeg) {

    const timestamp = new Date();

    const dateText = timestamp
        .toISOString()
        .replace(/[:.]/g, "-");

    const filename =
        `${capture.device}_${capture.imageID}_${dateText}.jpg`;

    const filePath = path.join(IMAGE_DIR, filename);

    try {

        // 1. Rotate and process image
        const processedBuffer = await sharp(jpeg)
            .rotate(90)
            .jpeg({ quality: 95 })
            .toBuffer();

        // 2. Save processed image
        await fs.promises.writeFile(filePath, processedBuffer);

        // 3. Run OCR on processed image
        const voltage = await readMeterValues(processedBuffer);

        console.log("OCR Voltage Values:", voltage);

        // 4. Update image information
        totalImages++;

        lastImageTime = timestamp.toISOString();

        devices[capture.device] = {
            device: capture.device,
            status: "Online",
            lastSeen: lastImageTime
        };

        const imageInfo = {
            device: capture.device,
            imageID: capture.imageID,
            filename,
            url: `/images/${filename}`,
            width: capture.height,
            height: capture.width,
            size: processedBuffer.length,
            receivedAt: lastImageTime
        };

        // console.log()

        io.emit("newImage", imageInfo);

        emitStatus();

    } catch (err) {
        console.error("Image Processing/OCR Failed:", err);
    }
}

// =====================================
// 11. IMAGE HISTORY API
// =====================================

app.get("/api/images", async (req, res) => {
    try {
        const files = await fs.promises.readdir(IMAGE_DIR);

        const imageFiles = files.filter(file => /\.jpg$/i.test(file));

        const imagesWithTime = await Promise.all(
            imageFiles.map(async filename => {
                const filePath = path.join(IMAGE_DIR, filename);
                const stats = await fs.promises.stat(filePath);

                return {
                    filename,
                    modifiedTime: stats.mtimeMs,
                    url: `/images/${encodeURIComponent(filename)}`
                };
            })
        );

        // Newest images first
        imagesWithTime.sort(
            (a, b) => b.modifiedTime - a.modifiedTime
        );

        // Return latest 1000 images
        res.json(imagesWithTime.slice(0, 1000));

    } catch (err) {
        console.error("Image History Error:", err);

        res.status(500).json({
            error: "Unable to read images"
        });
    }
});


// =====================================
// 12. DASHBOARD INITIAL STATUS API
// =====================================

app.get("/api/status", (req, res) => {

    res.json({

        brokerConnected,

        totalImages,

        lastImageTime,

        devices: Object.values(devices)

    });
});

// =====================================
// 13. DEVICE OFFLINE DETECTION
// =====================================

setInterval(() => {

    const now = Date.now();

    Object.values(devices).forEach(device => {

        const lastSeen = new Date(device.lastSeen).getTime();

        if (now - lastSeen > 30000) {

            device.status = "Offline";
        }
    });

    emitStatus();

}, 5000);

// =====================================
// 14. CLEANUP INCOMPLETE IMAGES
// =====================================

setInterval(() => {

    const now = Date.now();

    for (const [key, capture] of pendingImages) {

        if (now - capture.receivedAt > IMAGE_TIMEOUT) {

            console.log("Incomplete image removed:", key);

            pendingImages.delete(key);
        }
    }

}, 5000);

// =====================================
// 15. SOCKET.IO CONNECTION
// =====================================

io.on("connection", (socket) => {

    console.log("Dashboard Connected:", socket.id);

    socket.emit("systemStatus", {

        brokerConnected,

        totalImages,

        lastImageTime,

        devices: Object.values(devices)

    });

});

// =====================================
// 16. START SERVER
// =====================================

server.listen(PORT, () => {

    console.log("--------------------------------");

    console.log("ESP32-CAM MQTT IMAGE SERVER");

    console.log("--------------------------------");

    console.log(`Dashboard: http://localhost:${PORT}`);

});
