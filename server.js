const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');
const cron = require('node-cron');

const app = express();
const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: ['http://localhost:5173', 'http://localhost:3000'],
    methods: ['GET', 'POST'],
    credentials: true,
  },
});

app.use(cors({ origin: ['http://localhost:5173', 'http://localhost:3000'], credentials: true }));
app.use(express.json());

// ─── In-memory alert store ────────────────────────────────────────────────────
const alertHistory = [];
const districtSubscriptions = {}; // socketId → Set<districtName>

// ─── Simulated district thresholds ────────────────────────────────────────────
// In production this would query the dataset CSV
const DROUGHT_THRESHOLD = -1.5;  // SPI below this → severe drought
const FLOOD_THRESHOLD = 2.5;     // SPI above this → flood risk

// Simulated district data (district → latest SPI)
const districtLatestSPI = {};

function generateSimulatedSPI() {
  const districts = [
    'Barmer', 'Jaisalmer', 'Bikaner', 'Jodhpur', 'Jalore',
    'Kutch', 'Surendranagar', 'Pali', 'Nagaur', 'Sikar',
    'Latur', 'Osmanabad', 'Beed', 'Solapur', 'Ahmednagar',
    'Vidisha', 'Shivpuri', 'Guna', 'Rajgarh', 'Sehore',
    'Hardwar', 'Dehradun', 'Nainital', 'Udham Singh Nagar',
    'Muzaffarpur', 'Darbhanga', 'Sitamarhi', 'Sheohar',
    'Morigaon', 'Nagaon', 'Kamrup', 'Goalpara',
  ];

  districts.forEach(d => {
    // Random walk SPI
    const prev = districtLatestSPI[d] ?? (Math.random() * 3 - 1.5);
    const delta = (Math.random() - 0.5) * 0.4;
    districtLatestSPI[d] = Math.max(-3, Math.min(3, prev + delta));
  });
}

// ─── Daily cron: check thresholds & broadcast ─────────────────────────────────
cron.schedule('*/30 * * * * *', () => {
  generateSimulatedSPI();

  const triggered = [];

  Object.entries(districtLatestSPI).forEach(([district, spi]) => {
    if (spi <= DROUGHT_THRESHOLD) {
      const alert = {
        id: `${district}-${Date.now()}`,
        district,
        type: 'drought',
        severity: spi <= -2.0 ? 'extreme' : 'severe',
        spi: parseFloat(spi.toFixed(2)),
        timestamp: new Date().toISOString(),
        message: `${district} has entered ${spi <= -2.0 ? 'extreme' : 'severe'} drought (SPI: ${spi.toFixed(2)})`,
      };
      triggered.push(alert);
      alertHistory.unshift(alert);
    } else if (spi >= FLOOD_THRESHOLD) {
      const alert = {
        id: `${district}-${Date.now()}`,
        district,
        type: 'flood',
        severity: spi >= 2.8 ? 'extreme' : 'severe',
        spi: parseFloat(spi.toFixed(2)),
        timestamp: new Date().toISOString(),
        message: `${district} has entered ${spi >= 2.8 ? 'extreme' : 'severe'} flood risk (SPI: ${spi.toFixed(2)})`,
      };
      triggered.push(alert);
      alertHistory.unshift(alert);
    }
  });

  // Keep only last 100 alerts
  if (alertHistory.length > 100) alertHistory.splice(100);

  if (triggered.length > 0) {
    io.emit('alert:triggered', { alerts: triggered, allSPI: districtLatestSPI });
    console.log(`[CRON] Broadcast ${triggered.length} alert(s)`);
  }

  // Always emit current SPI state
  io.emit('spi:update', districtLatestSPI);
});

// ─── REST endpoints ───────────────────────────────────────────────────────────
app.get('/api/health', (req, res) => {
  res.json({ status: 'ok', timestamp: new Date().toISOString() });
});

app.get('/api/alerts', (req, res) => {
  res.json({ alerts: alertHistory.slice(0, 50) });
});

app.get('/api/spi/current', (req, res) => {
  res.json(districtLatestSPI);
});

// Field log — receives submissions from mobile app
app.post('/api/field-log', (req, res) => {
  const log = { ...req.body, receivedAt: new Date().toISOString() };
  console.log(`[FIELD LOG] ${log.district} — "${(log.note ?? '').slice(0, 60)}"`);
  // In production: persist to MongoDB
  res.json({ success: true, id: log.id });
});

// ─── Socket.io events ─────────────────────────────────────────────────────────
io.on('connection', (socket) => {
  console.log(`[WS] Client connected: ${socket.id}`);
  districtSubscriptions[socket.id] = new Set();

  // Send current state immediately
  socket.emit('spi:update', districtLatestSPI);
  socket.emit('alert:history', alertHistory.slice(0, 20));

  socket.on('subscribe:district', (districtName) => {
    districtSubscriptions[socket.id].add(districtName);
    socket.emit('subscribed', { district: districtName, spi: districtLatestSPI[districtName] });
  });

  socket.on('unsubscribe:district', (districtName) => {
    if (districtSubscriptions[socket.id]) {
      districtSubscriptions[socket.id].delete(districtName);
    }
  });

  socket.on('disconnect', () => {
    console.log(`[WS] Client disconnected: ${socket.id}`);
    delete districtSubscriptions[socket.id];
  });
});

const PORT = process.env.PORT || 4000;
server.listen(PORT, () => {
  console.log(`\n🌊 HydroAlert Backend running on http://localhost:${PORT}`);
  console.log(`📡 Socket.io ready — cron fires every 30s`);
  generateSimulatedSPI(); // initial state
});
