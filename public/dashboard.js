
const socket = io();

const latestImage = document.getElementById("latestImage");

// =====================================
// MQTT STATUS
// =====================================

function updateStatus(data) {

    const status = data.brokerConnected;

    document.getElementById("mqttStatus").textContent =
        status ? "Connected" : "Offline";

    document.getElementById("brokerStatus").textContent =
        status ? "Broker Connected" : "Broker Disconnected";

    document.getElementById("brokerLed").className =
        status ? "led online" : "led offline";

    document.getElementById("totalImages").textContent =
        data.totalImages;

    document.getElementById("lastReceived").textContent =
        data.lastImageTime
            ? new Date(data.lastImageTime).toLocaleTimeString()
            : "--";

    const onlineDevices = (data.devices || [])
        .filter(device => device.status === "Online");

    document.getElementById("deviceCount").textContent =
        onlineDevices.length;

    const deviceList = document.getElementById("deviceList");

    if (!data.devices || data.devices.length === 0) {

        deviceList.textContent = "No camera connected.";

        return;
    }

    deviceList.innerHTML = data.devices.map(device => `

        <div class="device-row">

            <div>
                <strong>${escapeHTML(device.device)}</strong>
                <br>
                <small>Last seen:
                    ${new Date(device.lastSeen).toLocaleString()}
                </small>
            </div>

            <strong style="color:${
                device.status === "Online" ? "green" : "red"
            }">
                ${escapeHTML(device.status)}
            </strong>

        </div>

    `).join("");
}

// =====================================
// RECEIVE LATEST IMAGE
// =====================================

function displayImage(data) {

    latestImage.src =
        data.url + "?t=" + Date.now();

    latestImage.style.display = "block";

    document.getElementById("emptyMessage").style.display =
        "none";

    document.getElementById("imageDevice").textContent =
        data.device;

    document.getElementById("imageResolution").textContent =
        `${data.width} × ${data.height}`;

    document.getElementById("imageSize").textContent =
        `${(data.size / 1024).toFixed(2)} KB`;

    document.getElementById("imageTime").textContent =
        new Date(data.receivedAt).toLocaleString();

    loadHistory();
}

// =====================================
// SOCKET.IO EVENTS
// =====================================

socket.on("systemStatus", data => {

    updateStatus(data);

});

socket.on("newImage", data => {

    console.log("New image received:", data);

    displayImage(data);

});

// =====================================
// LOAD IMAGE HISTORY
// =====================================

async function loadHistory() {

    try {

        const response = await fetch("/api/images");

        const images = await response.json();

        const gallery =
            document.getElementById("imageHistory");

        gallery.innerHTML = images.map(image => `

            <div class="gallery-item">

                <a href="${image.url}" target="_blank">
                    <img src="${image.url}" loading="lazy">
                </a>

                <p>${escapeHTML(image.filename)}</p>

            </div>

        `).join("");

    } catch (error) {

        console.error("History loading error:", error);
    }
}

// =====================================
// HTML ESCAPE
// =====================================

function escapeHTML(value) {

    return String(value).replace(/[&<>"']/g, char => ({

        "&": "&amp;",
        "<": "&lt;",
        ">": "&gt;",
        '"': "&quot;",
        "'": "&#39;"

    })[char]);
}

// =====================================
// INITIAL DATA
// =====================================

async function initializeDashboard() {

    try {

        const response = await fetch("/api/status");

        const data = await response.json();

        updateStatus(data);

        await loadHistory();

    } catch (error) {

        console.error("Dashboard initialization failed:", error);
    }
}

initializeDashboard();
